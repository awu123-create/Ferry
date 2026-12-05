package pg

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/awu123-create/ferry/internal/domain"
)

// reconcileCandidateRow 是对账扫描的窄列投影，不读取 payload / headers 大列。
type reconcileCandidateRow struct {
	ID         uuid.UUID `gorm:"column:id"`
	NextRunAt  time.Time `gorm:"column:next_run_at"`
	DeadlineAt time.Time `gorm:"column:deadline_at"`
}

// ListReconcileCandidates 按 (next_run_at ASC, id ASC) 键集分页扫描超过 cutoff 的在途 Task。
//
// 状态过滤必须硬编码 `status IN ('PENDING', 'RETRYING')` 字面量：一旦参数化，
// PrepareStmt: true 下第 6 次执行切入通用计划时会因无法证明部分索引谓词成立而丢弃 tasks_reconcile_idx。
// 不加行锁：对账只做探活比对与条件对齐，并发变迁由 AlignReconciledNextRunAt 的乐观条件更新兜底。
func (s *Store) ListReconcileCandidates(
	ctx context.Context,
	cutoff time.Time,
	cursor *domain.ReconcileCursor,
	limit int,
) ([]domain.ReconcileCandidate, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("list reconcile candidates: limit must be > 0")
	}

	query := s.db.WithContext(ctx).
		Model(&taskPO{}).
		Select("id, next_run_at, deadline_at").
		Where("status IN ('PENDING', 'RETRYING')").
		Where("next_run_at <= ?", cutoff.UTC())
	if cursor != nil {
		query = query.Where("(next_run_at, id) > (?, ?)", cursor.NextRunAt.UTC(), cursor.ID)
	}

	var rows []reconcileCandidateRow
	if err := query.Order("next_run_at ASC, id ASC").Limit(limit).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("list reconcile candidates: %w", err)
	}

	candidates := make([]domain.ReconcileCandidate, len(rows))
	for i, row := range rows {
		candidates[i] = domain.ReconcileCandidate{
			ID:         row.ID,
			NextRunAt:  row.NextRunAt.UTC(),
			DeadlineAt: row.DeadlineAt.UTC(),
		}
	}
	return candidates, nil
}

// AlignReconciledNextRunAt 在单个事务内逐条执行乐观条件更新，把仍在途任务的
// next_run_at 向后对齐到延迟池中的正式排期时间。RowsAffected == 0 说明并发期间
// 状态或排期已变迁，正常跳过不报错（见 docs/adr/0003-redis-zset-lease-and-pg-reconciler.md）。
func (s *Store) AlignReconciledNextRunAt(
	ctx context.Context,
	alignments []domain.TaskNextRunAlignment,
	now time.Time,
) (int, error) {
	if len(alignments) == 0 {
		return 0, nil
	}

	ts := now.UTC().Truncate(time.Microsecond)
	var applied int
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, item := range alignments {
			res := tx.Model(&taskPO{}).
				Where("id = ? AND status IN ('PENDING', 'RETRYING') AND next_run_at = ? AND next_run_at < ?",
					item.ID, item.ExpectedNextRunAt.UTC(), item.NewNextRunAt.UTC()).
				Updates(map[string]any{
					"next_run_at": item.NewNextRunAt.UTC(),
					"updated_at":  ts,
				})
			if res.Error != nil {
				return fmt.Errorf("align reconcile next_run_at for task %s: %w", item.ID, res.Error)
			}
			applied += int(res.RowsAffected)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return applied, nil
}
