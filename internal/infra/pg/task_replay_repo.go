package pg

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/awu123-create/ferry/internal/domain"
)

// deadLetterLockRow 是死信批量重放锁定扫描的窄列投影，只取 tasks.id，不读取大列。
type deadLetterLockRow struct {
	ID uuid.UUID `gorm:"column:id"`
}

// skippedDisabledRow 汇总因目标 Endpoint 禁用而被批量重放跳过的死信统计。
type skippedDisabledRow struct {
	EndpointID   uuid.UUID `gorm:"column:endpoint_id"`
	Name         string    `gorm:"column:name"`
	SkippedCount int       `gorm:"column:skipped_count"`
}

// ReplayTask 在单个 PostgreSQL 事务内以 FOR UPDATE 行锁锁定并重放单条 DEAD_LETTER 任务：
// 领域校验通过后重置生命周期字段，并同事务登记立即到期的 Outbox 调度意图
// （见 docs/adr/0005-state-machine-dlq-replay-and-observability-boundary.md）。
func (s *Store) ReplayTask(ctx context.Context, taskID uuid.UUID, defaultWindow time.Duration, now time.Time) (domain.Task, error) {
	if defaultWindow <= 0 {
		return domain.Task{}, domain.NewValidationError("default_window", "must be > 0")
	}

	var task domain.Task
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var po taskPO
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", taskID).First(&po).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.ErrTaskNotFound
		}
		if err != nil {
			return fmt.Errorf("lock task for replay: %w", err)
		}

		loaded, err := toDomainTask(po)
		if err != nil {
			return fmt.Errorf("decode task row: %w", err)
		}
		if loaded.Status != domain.TaskStatusDeadLetter {
			return domain.ErrTaskNotReplayable
		}

		var epPO endpointPO
		err = tx.Where("id = ?", loaded.EndpointID).First(&epPO).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return domain.ErrEndpointNotFound
		}
		if err != nil {
			return fmt.Errorf("select endpoint for replay: %w", err)
		}

		if err := loaded.Replay(toDomainEndpoint(epPO), defaultWindow, now); err != nil {
			return err
		}

		res := tx.Model(&taskPO{}).Where("id = ?", taskID).Updates(map[string]any{
			"status":       string(loaded.Status),
			"attempt":      loaded.Attempt,
			"replay_count": loaded.ReplayCount,
			"next_run_at":  loaded.NextRunAt,
			"deadline_at":  loaded.DeadlineAt,
			"last_error":   loaded.LastError,
			"completed_at": loaded.CompletedAt,
			"updated_at":   loaded.UpdatedAt,
		})
		if res.Error != nil {
			return fmt.Errorf("update replayed task: %w", res.Error)
		}

		outbox := outboxPO{TaskID: loaded.ID, DeliverAt: loaded.NextRunAt, CreatedAt: loaded.UpdatedAt}
		if err := tx.Create(&outbox).Error; err != nil {
			return fmt.Errorf("insert outbox: %w", err)
		}

		task = loaded
		return nil
	})
	if err != nil {
		return domain.Task{}, err
	}
	return task, nil
}

// ReplayDeadLetters 在单个 PostgreSQL 事务内按条件或勾选 ID 批量重放 DEAD_LETTER 任务。
//
// 锁定扫描使用 FOR UPDATE OF tasks SKIP LOCKED：并发批次互不阻塞、只跳过已被他方锁住的行；
// 状态过滤必须硬编码 'DEAD_LETTER' 字面量（参数化会在 PrepareStmt 通用计划下丢弃
// tasks_dlq_* 部分索引，同 ListReconcileCandidates 的字面量约束）。
// 本批 500 行在 UPDATE 迁移为 PENDING 后即被当前事务快照排除，截断探测无需加锁。
func (s *Store) ReplayDeadLetters(ctx context.Context, filter domain.DeadLetterReplayFilter, defaultWindow time.Duration, now time.Time) (domain.DeadLetterReplayResult, error) {
	if defaultWindow <= 0 {
		return domain.DeadLetterReplayResult{}, domain.NewValidationError("default_window", "must be > 0")
	}
	if filter.TaskIDs != nil && (len(filter.TaskIDs) == 0 || len(filter.TaskIDs) > domain.MaxDeadLetterReplayBatch) {
		return domain.DeadLetterReplayResult{}, domain.NewValidationError("task_ids", fmt.Sprintf("must contain between 1 and %d task ids", domain.MaxDeadLetterReplayBatch))
	}

	ts := now.UTC()
	result := domain.DeadLetterReplayResult{
		TaskIDs:                  []uuid.UUID{},
		SkippedDisabledEndpoints: []domain.SkippedDisabledEndpoint{},
	}

	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if filter.EndpointID != nil {
			if err := ensureEndpointReplayable(tx, *filter.EndpointID); err != nil {
				return err
			}
		}

		applyFilter := func(q *gorm.DB) *gorm.DB {
			q = q.Where("tasks.status = 'DEAD_LETTER'")
			if filter.TaskIDs != nil {
				return q.Where("tasks.id IN ?", filter.TaskIDs)
			}
			if filter.EndpointID != nil {
				q = q.Where("tasks.endpoint_id = ?", *filter.EndpointID)
			}
			if filter.From != nil {
				q = q.Where("tasks.completed_at >= ?", filter.From.UTC())
			}
			if filter.To != nil {
				q = q.Where("tasks.completed_at <= ?", filter.To.UTC())
			}
			return q
		}
		lockedQuery := func() *gorm.DB {
			return applyFilter(tx.Model(&taskPO{}).
				Select("tasks.id").
				Joins("JOIN endpoints ON endpoints.id = tasks.endpoint_id").
				Where("endpoints.enabled = TRUE"))
		}

		var lockedRows []deadLetterLockRow
		if err := lockedQuery().
			Clauses(clause.Locking{Strength: "UPDATE", Table: clause.Table{Name: "tasks"}, Options: "SKIP LOCKED"}).
			Order("tasks.completed_at ASC, tasks.id ASC").
			Limit(domain.MaxDeadLetterReplayBatch).
			Scan(&lockedRows).Error; err != nil {
			return fmt.Errorf("lock dead letter rows: %w", err)
		}

		if len(lockedRows) == 0 {
			// 锁定扫描为空且指定了 Endpoint：复查一次 enabled，消除前置校验与扫描之间
			// 并发禁用端点的窗口，避免对刚禁用的端点误报空重放成功；
			// 未指定 Endpoint 时继续向下执行禁用端点汇总，不得提前返回。
			if filter.EndpointID != nil {
				if err := ensureEndpointReplayable(tx, *filter.EndpointID); err != nil {
					return err
				}
			}
		} else {
			lockedIDs := make([]uuid.UUID, 0, len(lockedRows))
			for _, row := range lockedRows {
				lockedIDs = append(lockedIDs, row.ID)
			}

			res := tx.Model(&taskPO{}).
				Where("id IN ? AND status = 'DEAD_LETTER'", lockedIDs).
				Updates(map[string]any{
					"status":       string(domain.TaskStatusPending),
					"attempt":      0,
					"replay_count": gorm.Expr("replay_count + 1"),
					"next_run_at":  ts,
					"deadline_at":  ts.Add(defaultWindow),
					"last_error":   "",
					"completed_at": nil,
					"updated_at":   ts,
				})
			if res.Error != nil {
				return fmt.Errorf("replay dead letter batch: %w", res.Error)
			}

			outboxes := make([]outboxPO, 0, len(lockedIDs))
			for _, id := range lockedIDs {
				outboxes = append(outboxes, outboxPO{TaskID: id, DeliverAt: ts, CreatedAt: ts})
			}
			if err := tx.Create(&outboxes).Error; err != nil {
				return fmt.Errorf("insert replay outbox batch: %w", err)
			}
			result.TaskIDs = lockedIDs

			if filter.TaskIDs == nil && len(lockedIDs) == domain.MaxDeadLetterReplayBatch {
				// 条件模式整批锁满：无锁 LIMIT 1 探测是否仍有剩余可重放死信
				// （本批已改为 PENDING 的行在当前事务快照中已自动排除）。
				var remain []deadLetterLockRow
				if err := lockedQuery().Limit(1).Scan(&remain).Error; err != nil {
					return fmt.Errorf("check remaining dead letters: %w", err)
				}
				result.Truncated = len(remain) > 0
			}
		}

		// 无论本批是否锁到可重放行，全局筛选与勾选模式下都按过滤条件汇总禁用端点死信
		// （truncated 时按契约跳过，避免整库扫描）。
		if filter.EndpointID == nil && !result.Truncated {
			var skippedRows []skippedDisabledRow
			if err := applyFilter(tx.Model(&taskPO{}).
				Select("endpoints.id AS endpoint_id, endpoints.name AS name, COUNT(*) AS skipped_count").
				Joins("JOIN endpoints ON endpoints.id = tasks.endpoint_id").
				Where("endpoints.enabled = FALSE")).
				Group("endpoints.id, endpoints.name").
				Order("endpoints.id ASC").
				Scan(&skippedRows).Error; err != nil {
				return fmt.Errorf("summarize skipped disabled endpoints: %w", err)
			}
			for _, row := range skippedRows {
				result.SkippedDisabledEndpoints = append(result.SkippedDisabledEndpoints, domain.SkippedDisabledEndpoint{
					EndpointID:   row.EndpointID,
					Name:         row.Name,
					SkippedCount: row.SkippedCount,
				})
			}
		}
		return nil
	})
	if err != nil {
		return domain.DeadLetterReplayResult{}, err
	}
	return result, nil
}

// ensureEndpointReplayable 校验指定 Endpoint 存在且仍处于启用态，否则返回对应领域 sentinel。
func ensureEndpointReplayable(tx *gorm.DB, endpointID uuid.UUID) error {
	var epPO endpointPO
	err := tx.Model(&endpointPO{}).Select("id", "enabled").Where("id = ?", endpointID).First(&epPO).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.ErrEndpointNotFound
	}
	if err != nil {
		return fmt.Errorf("select endpoint for replay: %w", err)
	}
	if !epPO.Enabled {
		return domain.ErrEndpointDisabled
	}
	return nil
}
