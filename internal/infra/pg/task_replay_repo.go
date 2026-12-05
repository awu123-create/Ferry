package pg

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/awu123-create/ferry/internal/domain"
)

// deadLetterLockRow 是死信批量重放锁定扫描的窄列投影，只取 tasks.id 与 endpoint_id，不读取大列。
type deadLetterLockRow struct {
	ID         uuid.UUID `gorm:"column:id"`
	EndpointID uuid.UUID `gorm:"column:endpoint_id"`
}

// skippedDisabledRow 汇总因目标 Endpoint 禁用而被批量重放跳过的死信统计。
type skippedDisabledRow struct {
	EndpointID   uuid.UUID `gorm:"column:endpoint_id"`
	Name         string    `gorm:"column:name"`
	SkippedCount int       `gorm:"column:skipped_count"`
}

// ReplayTask 在单个 PostgreSQL 事务内以 FOR UPDATE 行锁锁定并重放单条 DEAD_LETTER 任务：
// 领域校验通过后重置生命周期字段，并同事务登记立即到期的 Outbox 调度意图。
func (s *Store) ReplayTask(ctx context.Context, taskID uuid.UUID, defaultWindow time.Duration, now time.Time) (domain.Task, error) {
	if _, err := domain.NewTaskReplayReset(defaultWindow, now); err != nil {
		return domain.Task{}, err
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
		err = tx.Clauses(clause.Locking{Strength: "SHARE"}).Where("id = ?", loaded.EndpointID).First(&epPO).Error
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
// 锁定候选 tasks 后再对去重排序的 endpoints 加 FOR SHARE 共享行锁并复查 enabled，
// 持锁期间并发 UpdateEndpoint 禁用被阻塞串行化，仅对仍启用端点的任务执行 UPDATE 与发件箱写入；
// 指定 Endpoint 时由 ensureEndpointReplayable 的 FOR SHARE 同样全程护住，无需二次复查补丁。
// 状态过滤必须硬编码 'DEAD_LETTER' 字面量（参数化会在 PrepareStmt 通用计划下丢弃
// tasks_dlq_* 部分索引，同 ListReconcileCandidates 的字面量约束）。
// 本批 500 行在 UPDATE 迁移为 PENDING 后即被当前事务快照排除，截断探测无需加锁。
// 勾选条数与 from/to 区间校验由入站 HTTP 边界统一执行（DeadLetterReplayFilter.Validate）。
func (s *Store) ReplayDeadLetters(ctx context.Context, filter domain.DeadLetterReplayFilter, defaultWindow time.Duration, now time.Time) (domain.DeadLetterReplayResult, error) {
	// 生命周期重置计划与单条重放共享同一份领域规则，仓储层不手写状态字面量。
	reset, err := domain.NewTaskReplayReset(defaultWindow, now)
	if err != nil {
		return domain.DeadLetterReplayResult{}, err
	}

	result := domain.DeadLetterReplayResult{
		TaskIDs:                  []uuid.UUID{},
		SkippedDisabledEndpoints: []domain.SkippedDisabledEndpoint{},
	}

	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if filter.EndpointID != nil {
			if err := ensureEndpointReplayable(tx, *filter.EndpointID); err != nil {
				return err
			}
		}

		applyFilter := func(q *gorm.DB) *gorm.DB {
			// 状态字面量必须硬编码 'DEAD_LETTER'（与 task_reconcile_repo.go 的字面量约束一致）：
			// 参数化会在 PrepareStmt 通用计划下因无法证明谓词成立而丢弃 tasks_dlq_* 部分索引。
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
				Select("tasks.id, tasks.endpoint_id").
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

		if len(lockedRows) > 0 {
			// 锁定候选 tasks 后再对去重排序的 endpoints 加 FOR SHARE 共享行锁并复查 enabled：
			// FOR SHARE 阻塞并发 UpdateEndpoint 禁用提交直至本事务结束，复查消除锁定扫描与
			// 共享锁之间并发禁用落库的窗口；仅对仍启用端点的任务执行 UPDATE 与发件箱写入。
			epIDSet := make(map[uuid.UUID]struct{}, len(lockedRows))
			epIDs := make([]uuid.UUID, 0, len(lockedRows))
			for _, row := range lockedRows {
				if _, ok := epIDSet[row.EndpointID]; !ok {
					epIDSet[row.EndpointID] = struct{}{}
					epIDs = append(epIDs, row.EndpointID)
				}
			}
			sort.Slice(epIDs, func(i, j int) bool { return epIDs[i].String() < epIDs[j].String() })

			var enabledRows []deadLetterLockRow
			if err := tx.Model(&endpointPO{}).
				Select("id").
				Where("id IN ? AND enabled = TRUE", epIDs).
				Clauses(clause.Locking{Strength: "SHARE"}).
				Order("id ASC").
				Scan(&enabledRows).Error; err != nil {
				return fmt.Errorf("lock enabled endpoints for replay: %w", err)
			}
			for _, row := range enabledRows {
				delete(epIDSet, row.ID)
			}

			lockedIDs := make([]uuid.UUID, 0, len(lockedRows))
			for _, row := range lockedRows {
				if _, disabled := epIDSet[row.EndpointID]; !disabled {
					lockedIDs = append(lockedIDs, row.ID)
				}
			}
			if len(lockedIDs) > 0 {
				res := tx.Model(&taskPO{}).
					Where("id IN ? AND status = 'DEAD_LETTER'", lockedIDs).
					Updates(map[string]any{
						"status":       string(reset.Status),
						"attempt":      reset.Attempt,
						"replay_count": gorm.Expr("replay_count + 1"),
						"next_run_at":  reset.NextRunAt,
						"deadline_at":  reset.DeadlineAt,
						"last_error":   reset.LastError,
						"completed_at": reset.CompletedAt,
						"updated_at":   reset.UpdatedAt,
					})
				if res.Error != nil {
					return fmt.Errorf("replay dead letter batch: %w", res.Error)
				}

				outboxes := make([]outboxPO, 0, len(lockedIDs))
				for _, id := range lockedIDs {
					outboxes = append(outboxes, outboxPO{TaskID: id, DeliverAt: reset.NextRunAt, CreatedAt: reset.UpdatedAt})
				}
				if err := tx.Create(&outboxes).Error; err != nil {
					return fmt.Errorf("insert replay outbox batch: %w", err)
				}
				result.TaskIDs = lockedIDs
			}

			if filter.TaskIDs == nil && len(lockedRows) == domain.MaxDeadLetterReplayBatch {
				// 条件模式整批锁满：无论本批候选是否被并发禁用全部剔除，都必须执行无锁 LIMIT 1 探测，
				// 确保排在本批之后的其它启用端点死信不会因本批全量过滤而漏报 Truncated
				// （本批已改为 PENDING 的行在当前事务快照中已自动排除，
				// 被并发禁用端点排除的任务不满足 enabled 联接，同样不会误报截断）。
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
	err := tx.Clauses(clause.Locking{Strength: "SHARE"}).Model(&endpointPO{}).Select("id", "enabled").Where("id = ?", endpointID).First(&epPO).Error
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
