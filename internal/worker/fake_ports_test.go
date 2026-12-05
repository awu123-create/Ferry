package worker_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/awu123-create/ferry/internal/domain"
)

type fakeReadyStream struct {
	mu          sync.Mutex
	pollCh      chan []domain.ReadyDelivery
	acked       []uuid.UUID
	onAck       func(taskID uuid.UUID)
	commitCount atomic.Int32
}

func newFakeReadyStream() *fakeReadyStream {
	return &fakeReadyStream{
		pollCh: make(chan []domain.ReadyDelivery, 8),
	}
}

func (s *fakeReadyStream) newDelivery(taskID uuid.UUID) domain.ReadyDelivery {
	return domain.ReadyDelivery{
		TaskID: taskID,
		Ack: func() {
			s.mu.Lock()
			s.acked = append(s.acked, taskID)
			cb := s.onAck
			s.mu.Unlock()
			if cb != nil {
				cb(taskID)
			}
		},
	}
}

func (s *fakeReadyStream) PollReady(ctx context.Context, _ int) ([]domain.ReadyDelivery, error) {
	select {
	case deliveries := <-s.pollCh:
		return deliveries, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *fakeReadyStream) CommitCompleted(_ context.Context) error {
	s.commitCount.Add(1)
	return nil
}

type fakeTaskStore struct {
	mu                     sync.Mutex
	tasks                  map[uuid.UUID]domain.Task
	attempts               []domain.DeliveryAttempt
	preDLQReasons          map[uuid.UUID]string
	getErr                 error
	onSaveOutcome          func(ctx context.Context) error
	lockHeldAtSave         bool
	checkLockHeldFn        func(uuid.UUID) bool
	getDeadline            time.Time
	getHasDeadline         bool
	saveOutcomeDeadline    time.Time
	saveOutcomeHasDeadline bool
}

func newFakeTaskStore() *fakeTaskStore {
	return &fakeTaskStore{
		tasks:         make(map[uuid.UUID]domain.Task),
		preDLQReasons: make(map[uuid.UUID]string),
	}
}

func (s *fakeTaskStore) GetTask(ctx context.Context, id uuid.UUID) (domain.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getDeadline, s.getHasDeadline = ctx.Deadline()
	if s.getErr != nil {
		return domain.Task{}, s.getErr
	}
	task, ok := s.tasks[id]
	if !ok {
		return domain.Task{}, domain.ErrTaskNotFound
	}
	return task, nil
}

func (s *fakeTaskStore) SavePreDeliveryDeadLetter(
	_ context.Context,
	taskID uuid.UUID,
	expectedReplayCount, expectedAttempt int,
	reason string,
	now time.Time,
) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok || task.ReplayCount != expectedReplayCount || task.Attempt != expectedAttempt || !task.Status.IsActive() {
		return false, nil
	}
	ts := now.UTC()
	task.Status = domain.TaskStatusDeadLetter
	task.LastError = reason
	task.CompletedAt = &ts
	task.UpdatedAt = ts
	s.tasks[taskID] = task
	s.preDLQReasons[taskID] = reason
	return true, nil
}

func (s *fakeTaskStore) SaveDeliveryOutcome(
	ctx context.Context,
	expectedReplayCount, expectedAttempt int,
	updated domain.Task,
	attempt domain.DeliveryAttempt,
) (bool, error) {
	s.mu.Lock()
	s.saveOutcomeDeadline, s.saveOutcomeHasDeadline = ctx.Deadline()
	hook := s.onSaveOutcome
	s.mu.Unlock()
	if hook != nil {
		if err := hook(ctx); err != nil {
			return false, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.checkLockHeldFn != nil {
		s.lockHeldAtSave = s.checkLockHeldFn(updated.ID)
	}
	s.attempts = append(s.attempts, attempt)
	current, ok := s.tasks[updated.ID]
	applied := ok && current.ReplayCount == expectedReplayCount && current.Attempt == expectedAttempt && current.Status.IsActive()
	if applied {
		s.tasks[updated.ID] = updated
	}
	return applied, nil
}

type fakeEndpointReader struct {
	mu             sync.Mutex
	endpoints      map[uuid.UUID]domain.Endpoint
	getDeadline    time.Time
	getHasDeadline bool
}

func (r *fakeEndpointReader) GetEndpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.getDeadline, r.getHasDeadline = ctx.Deadline()
	ep, ok := r.endpoints[id]
	if !ok {
		return domain.Endpoint{}, domain.ErrEndpointNotFound
	}
	return ep, nil
}

type fakeLocker struct {
	mu                 sync.Mutex
	held               map[uuid.UUID]string
	acquireTTL         time.Duration
	extendTTL          time.Duration
	extendCount        int
	releaseCount       int
	releaseAttempts    int
	releaseErr         error
	acquireDeadline    time.Time
	acquireHasDeadline bool
	extendDeadline     time.Time
	extendHasDeadline  bool
	releaseDeadline    time.Time
	releaseHasDeadline bool
	releaseCtxErr      error
	onExtend           func(ctx context.Context) (bool, error)
}

func newFakeLocker() *fakeLocker {
	return &fakeLocker{held: make(map[uuid.UUID]string)}
}

func (l *fakeLocker) AcquireExecutionLock(ctx context.Context, taskID uuid.UUID, ttl time.Duration) (string, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.acquireDeadline, l.acquireHasDeadline = ctx.Deadline()
	l.acquireTTL = ttl
	if _, exists := l.held[taskID]; exists {
		return "", false, nil
	}
	token := uuid.NewString()
	l.held[taskID] = token
	return token, true, nil
}

func (l *fakeLocker) ExtendExecutionLock(ctx context.Context, taskID uuid.UUID, token string, ttl time.Duration) (bool, error) {
	l.mu.Lock()
	l.extendDeadline, l.extendHasDeadline = ctx.Deadline()
	hook := l.onExtend
	l.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	current, ok := l.held[taskID]
	if !ok || current != token {
		return false, nil
	}
	l.extendTTL = ttl
	l.extendCount++
	return true, nil
}

func (l *fakeLocker) ReleaseExecutionLock(ctx context.Context, taskID uuid.UUID, token string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.releaseDeadline, l.releaseHasDeadline = ctx.Deadline()
	l.releaseCtxErr = ctx.Err()
	l.releaseAttempts++
	if l.releaseErr != nil {
		return l.releaseErr
	}
	if current, ok := l.held[taskID]; ok && current == token {
		delete(l.held, taskID)
		l.releaseCount++
	}
	return nil
}

func (l *fakeLocker) isHeld(taskID uuid.UUID) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.held[taskID]
	return ok
}

type scheduledEntry struct {
	taskID   uuid.UUID
	runAt    time.Time
	minDelay time.Duration
}

type contendedEntry struct {
	taskID        uuid.UUID
	fallbackDelay time.Duration
}

type fakeDelayedScheduler struct {
	mu                  sync.Mutex
	scheduled           []scheduledEntry
	contended           []contendedEntry
	scheduleErr         error
	deferErr            error
	lockHeldOnSchedule  bool
	checkLockHeldFn     func(uuid.UUID) bool
	scheduleDeadline    time.Time
	scheduleHasDeadline bool
	deferDeadline       time.Time
	deferHasDeadline    bool
}

func (d *fakeDelayedScheduler) ScheduleDelayed(ctx context.Context, taskID uuid.UUID, runAt time.Time, minDelay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.scheduleDeadline, d.scheduleHasDeadline = ctx.Deadline()
	if d.checkLockHeldFn != nil {
		d.lockHeldOnSchedule = d.checkLockHeldFn(taskID)
	}
	if d.scheduleErr != nil {
		return d.scheduleErr
	}
	d.scheduled = append(d.scheduled, scheduledEntry{taskID: taskID, runAt: runAt, minDelay: minDelay})
	return nil
}

func (d *fakeDelayedScheduler) DeferContendedTask(ctx context.Context, taskID uuid.UUID, fallbackDelay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.deferDeadline, d.deferHasDeadline = ctx.Deadline()
	if d.deferErr != nil {
		return d.deferErr
	}
	d.contended = append(d.contended, contendedEntry{taskID: taskID, fallbackDelay: fallbackDelay})
	return nil
}

type fakeSender struct {
	sendFn func(ctx context.Context, req domain.DeliveryRequest) domain.DeliveryResult
	calls  atomic.Int32
}

func (s *fakeSender) Send(ctx context.Context, req domain.DeliveryRequest) domain.DeliveryResult {
	s.calls.Add(1)
	if s.sendFn != nil {
		return s.sendFn(ctx, req)
	}
	return domain.DeliveryResult{HTTPStatus: 200, DurationMs: 5, ErrorKind: domain.AttemptErrorNone}
}

func mustNewTaskFixture(t *testing.T, enabled bool) (domain.Endpoint, domain.Task) {
	t.Helper()
	now := time.Now().UTC()
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:          "orders",
		TargetURL:     "http://localhost:8081/webhook",
		SigningSecret: "whsec_test",
	}, now)
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	task, err := domain.NewTask(domain.NewTaskParams{
		Endpoint:       ep,
		IdempotencyKey: uuid.NewString(),
		RawPayload:     []byte(`{"z": 1,  "a": "ok"}`),
		MaxAttempts:    1,
		DefaultWindow:  time.Hour,
		Now:            now,
	})
	if err != nil {
		t.Fatalf("NewTask failed: %v", err)
	}
	ep.Enabled = enabled
	return ep, task
}
