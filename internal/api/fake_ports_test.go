package api_test

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/logger"
)

type endpointResp struct {
	ID               uuid.UUID `json:"id"`
	Name             string    `json:"name"`
	HasSigningSecret bool      `json:"has_signing_secret"`
}

type taskResp struct {
	ID            uuid.UUID `json:"id"`
	PayloadSHA256 string    `json:"payload_sha256"`
	MaxAttempts   int       `json:"max_attempts"`
	DeadlineAt    time.Time `json:"deadline_at"`
}

type errorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type fakeEndpointStore struct {
	items              map[uuid.UUID]domain.Endpoint
	onBeforeUpdate     func(id uuid.UUID)
	getErr             error
	lastGetDeadline    time.Time
	lastGetHasDeadline bool
}

func (s *fakeEndpointStore) CreateEndpoint(_ context.Context, ep domain.Endpoint) error {
	s.items[ep.ID] = ep
	return nil
}

func (s *fakeEndpointStore) GetEndpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error) {
	s.lastGetDeadline, s.lastGetHasDeadline = ctx.Deadline()
	if s.getErr != nil {
		return domain.Endpoint{}, s.getErr
	}
	ep, ok := s.items[id]
	if !ok {
		return domain.Endpoint{}, domain.ErrEndpointNotFound
	}
	return ep, nil
}

func (s *fakeEndpointStore) ListEndpoints(_ context.Context) ([]domain.Endpoint, error) {
	out := make([]domain.Endpoint, 0, len(s.items))
	for _, ep := range s.items {
		out = append(out, ep)
	}
	return out, nil
}

func (s *fakeEndpointStore) UpdateEndpoint(_ context.Context, ep domain.Endpoint, expectedUpdatedAt time.Time) error {
	if s.onBeforeUpdate != nil {
		s.onBeforeUpdate(ep.ID)
	}
	existing, ok := s.items[ep.ID]
	if !ok {
		return domain.ErrEndpointNotFound
	}
	if !existing.UpdatedAt.Equal(expectedUpdatedAt) {
		return domain.ErrEndpointConflict
	}
	s.items[ep.ID] = ep
	return nil
}

type taskKey struct {
	endpointID uuid.UUID
	idemKey    string
}

type fakeTaskStore struct {
	byID              map[uuid.UUID]domain.Task
	byKey             map[taskKey]uuid.UUID
	outbox            []uuid.UUID
	attempts          map[uuid.UUID][]domain.DeliveryAttempt
	cancelErr         error
	onCancel          func(ctx context.Context) error
	cancelDeadline    time.Time
	cancelHasDeadline bool
	lastCtxTaskID     uuid.UUID
	lastCtxHasTask    bool
}

func newFakeTaskStore() *fakeTaskStore {
	return &fakeTaskStore{
		byID:     make(map[uuid.UUID]domain.Task),
		byKey:    make(map[taskKey]uuid.UUID),
		attempts: make(map[uuid.UUID][]domain.DeliveryAttempt),
	}
}

func (s *fakeTaskStore) recordCtxTaskID(ctx context.Context) {
	s.lastCtxTaskID, s.lastCtxHasTask = logger.TaskIDFromContext(ctx)
}

func (s *fakeTaskStore) CreateTaskIdempotent(_ context.Context, task domain.Task) (domain.CreateTaskResult, error) {
	key := taskKey{endpointID: task.EndpointID, idemKey: task.IdempotencyKey}
	if existingID, exists := s.byKey[key]; exists {
		existing := s.byID[existingID]
		if err := existing.VerifyIdempotentReplay(task.EndpointID, task.IdempotencyKey, task.PayloadSHA256, task.Headers); err != nil {
			return domain.CreateTaskResult{}, err
		}
		return domain.CreateTaskResult{Task: existing, Created: false}, nil
	}
	s.byID[task.ID] = task
	s.byKey[key] = task.ID
	s.outbox = append(s.outbox, task.ID)
	return domain.CreateTaskResult{Task: task, Created: true}, nil
}

func (s *fakeTaskStore) GetTask(ctx context.Context, id uuid.UUID) (domain.Task, error) {
	s.recordCtxTaskID(ctx)
	task, ok := s.byID[id]
	if !ok {
		return domain.Task{}, domain.ErrTaskNotFound
	}
	return task, nil
}

func (s *fakeTaskStore) ListDeliveryAttempts(ctx context.Context, taskID uuid.UUID) ([]domain.DeliveryAttempt, error) {
	s.recordCtxTaskID(ctx)
	if _, ok := s.byID[taskID]; !ok {
		return nil, domain.ErrTaskNotFound
	}
	return s.attempts[taskID], nil
}

func (s *fakeTaskStore) CancelTask(ctx context.Context, taskID uuid.UUID, now time.Time) (domain.Task, error) {
	s.recordCtxTaskID(ctx)
	s.cancelDeadline, s.cancelHasDeadline = ctx.Deadline()
	if s.onCancel != nil {
		if err := s.onCancel(ctx); err != nil {
			return domain.Task{}, err
		}
	}
	if s.cancelErr != nil {
		return domain.Task{}, s.cancelErr
	}
	task, ok := s.byID[taskID]
	if !ok {
		return domain.Task{}, domain.ErrTaskNotFound
	}
	if err := task.Cancel(now); err != nil {
		return domain.Task{}, err
	}
	s.byID[taskID] = task
	return task, nil
}

type fakeLocker struct {
	held               map[uuid.UUID]string
	releaseCount       int
	acquireDeadline    time.Time
	acquireHasDeadline bool
	releaseDeadline    time.Time
	releaseHasDeadline bool
	releaseCtxErr      error
}

func newFakeLocker() *fakeLocker {
	return &fakeLocker{held: make(map[uuid.UUID]string)}
}

func (l *fakeLocker) AcquireExecutionLock(ctx context.Context, taskID uuid.UUID, _ time.Duration) (string, bool, error) {
	l.acquireDeadline, l.acquireHasDeadline = ctx.Deadline()
	if _, exists := l.held[taskID]; exists {
		return "", false, nil
	}
	token := uuid.NewString()
	l.held[taskID] = token
	return token, true, nil
}

func (l *fakeLocker) ReleaseExecutionLock(ctx context.Context, taskID uuid.UUID, token string) error {
	l.releaseDeadline, l.releaseHasDeadline = ctx.Deadline()
	l.releaseCtxErr = ctx.Err()
	if current, ok := l.held[taskID]; ok && current == token {
		delete(l.held, taskID)
		l.releaseCount++
	}
	return nil
}

func (l *fakeLocker) isHeld(taskID uuid.UUID) bool {
	_, ok := l.held[taskID]
	return ok
}

type cancelledDelayedCall struct {
	taskID          uuid.UUID
	cancelMarkerTTL time.Duration
}

type fakeDelayedCanceller struct {
	cancelled         []cancelledDelayedCall
	cancelErr         error
	lockHeldOnCall    bool
	checkLockHeld     func(uuid.UUID) bool
	cancelDeadline    time.Time
	cancelHasDeadline bool
	cancelCtxErr      error
}

func (c *fakeDelayedCanceller) CancelDelayed(ctx context.Context, taskID uuid.UUID, cancelMarkerTTL time.Duration) error {
	c.cancelDeadline, c.cancelHasDeadline = ctx.Deadline()
	c.cancelCtxErr = ctx.Err()
	if c.checkLockHeld != nil {
		c.lockHeldOnCall = c.checkLockHeld(taskID)
	}
	c.cancelled = append(c.cancelled, cancelledDelayedCall{
		taskID:          taskID,
		cancelMarkerTTL: cancelMarkerTTL,
	})
	return c.cancelErr
}

type fakeProbe struct {
	err             error
	pingDeadline    time.Time
	pingHasDeadline bool
}

func (p *fakeProbe) Ping(ctx context.Context) error {
	p.pingDeadline, p.pingHasDeadline = ctx.Deadline()
	return p.err
}
