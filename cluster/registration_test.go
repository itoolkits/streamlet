package cluster

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// recordingCoordinator counts what a Registration actually calls, so the tests can
// assert on the lifecycle rather than on wall-clock timing.
type recordingCoordinator struct {
	mu           sync.Mutex
	registers    int
	heartbeats   int
	unregisters  int
	present      bool
	heartbeatErr error
	registerErr  error
	lastWritten  ServiceInstance
	beat         chan struct{}
}

func newRecordingCoordinator() *recordingCoordinator {
	return &recordingCoordinator{beat: make(chan struct{}, 64)}
}

func (c *recordingCoordinator) Register(_ context.Context, instance ServiceInstance) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.registers++
	c.lastWritten = instance
	if c.registerErr != nil {
		return c.registerErr
	}
	c.present = true
	return nil
}

// lastRegister reports the instance the most recent Register call was handed.
func (c *recordingCoordinator) lastRegister() (ServiceInstance, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastWritten, c.registers > 0
}

func (c *recordingCoordinator) Heartbeat(context.Context, string) error {
	c.mu.Lock()
	c.heartbeats++
	err := c.heartbeatErr
	present := c.present
	c.mu.Unlock()
	select {
	case c.beat <- struct{}{}:
	default:
	}
	if err != nil {
		return err
	}
	if !present {
		return ErrNotRegistered
	}
	return nil
}

func (c *recordingCoordinator) Unregister(context.Context, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unregisters++
	c.present = false
	return nil
}

func (c *recordingCoordinator) Instances(context.Context, string) ([]ServiceInstance, error) {
	return nil, nil
}

func (c *recordingCoordinator) counts() (int, int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.registers, c.heartbeats, c.unregisters
}

func (c *recordingCoordinator) awaitBeats(t *testing.T, want int) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for range want {
		select {
		case <-c.beat:
		case <-deadline:
			_, beats, _ := c.counts()
			t.Fatalf("only saw %d heartbeats, want %d", beats, want)
		}
	}
}

func TestRegistrationKeepsHeartbeating(t *testing.T) {
	coordinator := newRecordingCoordinator()
	reg, err := Register(context.Background(), coordinator, ServiceInstance{ID: "a", Service: "agg"}, WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()

	coordinator.awaitBeats(t, 3)
	registers, beats, _ := coordinator.counts()
	if registers != 1 {
		t.Fatalf("registers = %d, want 1 initial registration", registers)
	}
	if beats < 3 {
		t.Fatalf("heartbeats = %d, want at least 3", beats)
	}
}

func TestRegistrationReRegistersWhenEntryExpired(t *testing.T) {
	coordinator := newRecordingCoordinator()
	reg, err := Register(context.Background(), coordinator, ServiceInstance{ID: "a", Service: "agg"}, WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()

	// Simulate the backend collecting the registration behind our back: the next
	// heartbeat reports ErrNotRegistered and the loop must write it back.
	coordinator.mu.Lock()
	coordinator.present = false
	coordinator.mu.Unlock()

	deadline := time.After(2 * time.Second)
	for {
		registers, _, _ := coordinator.counts()
		if registers >= 2 {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("registers = %d, want a re-registration after the entry expired", registers)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestRegistrationSurvivesTransientHeartbeatFailure(t *testing.T) {
	coordinator := newRecordingCoordinator()
	coordinator.heartbeatErr = errors.New("registry unreachable")
	reg, err := Register(context.Background(), coordinator, ServiceInstance{ID: "a"}, WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()

	coordinator.awaitBeats(t, 3)
	if reg.Err() == nil {
		t.Fatal("Err() = nil, want the recorded heartbeat failure")
	}

	// The loop has to keep going: one failed request must not make the instance
	// permanently invisible.
	coordinator.mu.Lock()
	coordinator.heartbeatErr = nil
	coordinator.mu.Unlock()
	coordinator.awaitBeats(t, 3)

	deadline := time.After(2 * time.Second)
	for reg.Err() != nil {
		select {
		case <-deadline:
			t.Fatalf("Err() = %v, want nil once heartbeats recover", reg.Err())
		case <-time.After(time.Millisecond):
		}
	}
}

func TestRegistrationReportsErrorsToHandler(t *testing.T) {
	coordinator := newRecordingCoordinator()
	coordinator.heartbeatErr = errors.New("boom")
	seen := make(chan error, 8)
	reg, err := Register(context.Background(), coordinator, ServiceInstance{ID: "a"},
		WithHeartbeatInterval(time.Millisecond),
		WithHeartbeatErrorHandler(func(err error) {
			select {
			case seen <- err:
			default:
			}
		}))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()

	select {
	case err := <-seen:
		if err == nil {
			t.Fatal("handler got nil error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat error never reached the handler")
	}
}

func TestRegistrationCloseUnregistersAndStopsLoop(t *testing.T) {
	coordinator := newRecordingCoordinator()
	reg, err := Register(context.Background(), coordinator, ServiceInstance{ID: "a"}, WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	coordinator.awaitBeats(t, 2)
	if err := reg.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	_, beatsAtClose, unregisters := coordinator.counts()
	if unregisters != 1 {
		t.Fatalf("unregisters = %d, want 1", unregisters)
	}
	// Close must join the loop, not just signal it: a heartbeat landing after
	// Unregister would resurrect the entry we just removed.
	time.Sleep(20 * time.Millisecond)
	_, beatsAfter, _ := coordinator.counts()
	if beatsAfter != beatsAtClose {
		t.Fatalf("heartbeats went %d -> %d after Close, want no further beats", beatsAtClose, beatsAfter)
	}
	if err := reg.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

func TestRegistrationSurvivesCallerContextCancellation(t *testing.T) {
	coordinator := newRecordingCoordinator()
	ctx, cancel := context.WithCancel(context.Background())
	reg, err := Register(ctx, coordinator, ServiceInstance{ID: "a"}, WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()
	// The registration outlives the request that created it; cancelling that
	// request must not stop renewals.
	cancel()
	coordinator.awaitBeats(t, 3)
}

func TestRegisterFailsWhenInitialWriteFails(t *testing.T) {
	coordinator := newRecordingCoordinator()
	coordinator.registerErr = errors.New("no registry")
	if _, err := Register(context.Background(), coordinator, ServiceInstance{ID: "a"}); err == nil {
		t.Fatal("Register() = nil error, want the backend failure surfaced synchronously")
	}
}

func TestRegisterRejectsMissingIDAndCoordinator(t *testing.T) {
	if _, err := Register(context.Background(), nil, ServiceInstance{ID: "a"}); err == nil {
		t.Fatal("want an error for a nil coordinator")
	}
	if _, err := Register(context.Background(), newRecordingCoordinator(), ServiceInstance{}); err == nil {
		t.Fatal("want an error for an empty instance id")
	}
}

// fastCoordinator implements InstanceHeartbeater and InstanceUnregistrar, the
// paths that avoid scanning the whole registry to renew or remove one instance.
type fastCoordinator struct {
	*recordingCoordinator
	mu           sync.Mutex
	fastBeat     int
	seen         ServiceInstance
	fastUnreg    int
	unregistered ServiceInstance
}

func (c *fastCoordinator) HeartbeatInstance(_ context.Context, instance ServiceInstance) error {
	c.mu.Lock()
	c.fastBeat++
	c.seen = instance
	c.mu.Unlock()
	select {
	case c.beat <- struct{}{}:
	default:
	}
	return nil
}

func (c *fastCoordinator) UnregisterInstance(_ context.Context, instance ServiceInstance) error {
	c.mu.Lock()
	c.fastUnreg++
	c.unregistered = instance
	c.mu.Unlock()
	return nil
}

func (c *fastCoordinator) counts2() (int, ServiceInstance) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fastBeat, c.seen
}

func (c *fastCoordinator) unregisterCounts() (int, ServiceInstance) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fastUnreg, c.unregistered
}

func TestRegistrationPrefersInstanceHeartbeat(t *testing.T) {
	coordinator := &fastCoordinator{recordingCoordinator: newRecordingCoordinator()}
	instance := ServiceInstance{ID: "a", Service: "agg", RPCAddr: "127.0.0.1:9001"}
	reg, err := Register(context.Background(), coordinator, instance, WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()

	coordinator.awaitBeats(t, 3)
	fast, seen := coordinator.counts2()
	if fast < 3 {
		t.Fatalf("HeartbeatInstance calls = %d, want at least 3", fast)
	}
	if _, idBeats, _ := coordinator.counts(); idBeats != 0 {
		t.Fatalf("id-only Heartbeat calls = %d, want 0 when the fast path exists", idBeats)
	}
	if seen.RPCAddr != instance.RPCAddr {
		t.Fatalf("HeartbeatInstance got %#v, want the registered instance", seen)
	}
}

func TestDefaultIntervalTracksBackendTTL(t *testing.T) {
	if got := defaultInterval(NewMemoryCoordinator(30 * time.Second)); got != 10*time.Second {
		t.Fatalf("interval = %v, want a third of the 30s TTL", got)
	}
	// A backend that reports nothing falls back to the documented default.
	if got := defaultInterval(newRecordingCoordinator()); got != DefaultHeartbeatTTL/3 {
		t.Fatalf("interval = %v, want %v", got, DefaultHeartbeatTTL/3)
	}
	// The floor keeps a tiny TTL from turning into a busy loop.
	if got := defaultInterval(NewMemoryCoordinator(time.Millisecond)); got != 100*time.Millisecond {
		t.Fatalf("interval = %v, want the 100ms floor", got)
	}
}

// TestRegistrationStampsAFreshTimeOnReRegistration pins K-5: every backend only
// fills in UpdatedAt when it is zero, so re-registering the construction-time
// value after an expiry writes a registration that is already older than the TTL
// and gets filtered out of routing again at once.
func TestRegistrationStampsAFreshTimeOnReRegistration(t *testing.T) {
	coordinator := newRecordingCoordinator()
	registered := time.Now().Add(-time.Hour)
	reg, err := Register(context.Background(), coordinator, ServiceInstance{ID: "a", Service: "agg", UpdatedAt: registered},
		WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()

	// The backend collected the entry behind our back, so the next beat re-registers.
	coordinator.mu.Lock()
	coordinator.present = false
	coordinator.mu.Unlock()

	deadline := time.After(2 * time.Second)
	for {
		if instance, ok := coordinator.lastRegister(); ok && instance.UpdatedAt.After(registered) {
			if reg.Instance().UpdatedAt.IsZero() {
				t.Fatal("Instance() reports a zero timestamp")
			}
			return
		}
		select {
		case <-deadline:
			instance, _ := coordinator.lastRegister()
			t.Fatalf("re-registered instance = %#v, want a timestamp newer than the construction-time %v", instance, registered)
		case <-time.After(time.Millisecond):
		}
	}
}

// TestRegistrationStampsAFreshTimeOnTheFastHeartbeat covers the same guarantee on
// the InstanceHeartbeater path, which is the one every real backend implements.
func TestRegistrationStampsAFreshTimeOnTheFastHeartbeat(t *testing.T) {
	coordinator := &fastCoordinator{recordingCoordinator: newRecordingCoordinator()}
	registered := time.Now().Add(-time.Hour)
	reg, err := Register(context.Background(), coordinator, ServiceInstance{ID: "a", Service: "agg", UpdatedAt: registered},
		WithHeartbeatInterval(time.Millisecond))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	defer reg.Close()

	deadline := time.After(2 * time.Second)
	for {
		if fast, seen := coordinator.counts2(); fast > 0 && seen.UpdatedAt.After(registered) {
			return
		}
		select {
		case <-deadline:
			_, seen := coordinator.counts2()
			t.Fatalf("HeartbeatInstance got %#v, want a timestamp newer than the construction-time %v", seen, registered)
		case <-time.After(time.Millisecond):
		}
	}
}

// TestRegistrationCloseUsesTheInstanceUnregisterFastPath pins the perf item: a
// key-value backend otherwise reads and decodes the whole registry to find the one
// key it already knows.
func TestRegistrationCloseUsesTheInstanceUnregisterFastPath(t *testing.T) {
	coordinator := &fastCoordinator{recordingCoordinator: newRecordingCoordinator()}
	instance := ServiceInstance{ID: "a", Service: "agg"}
	reg, err := Register(context.Background(), coordinator, instance)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := reg.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	fast, seen := coordinator.unregisterCounts()
	if fast != 1 {
		t.Fatalf("UnregisterInstance calls = %d, want 1", fast)
	}
	if seen.ID != instance.ID || seen.Service != instance.Service {
		t.Fatalf("UnregisterInstance got %#v, want the registered instance", seen)
	}
	if _, _, idOnly := coordinator.counts(); idOnly != 0 {
		t.Fatalf("id-only Unregister calls = %d, want 0 when the fast path exists", idOnly)
	}
}

func TestMemoryHeartbeatReportsMissingInstance(t *testing.T) {
	coordinator := NewMemoryCoordinator(time.Minute)
	if err := coordinator.Heartbeat(context.Background(), "ghost"); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("Heartbeat() = %v, want ErrNotRegistered", err)
	}
}

func TestFilterExpiredDropsStaleAndKeepsUntimestamped(t *testing.T) {
	now := time.Unix(1000, 0)
	instances := []ServiceInstance{
		{ID: "fresh", UpdatedAt: now.Add(-time.Second)},
		{ID: "stale", UpdatedAt: now.Add(-time.Minute)},
		{ID: "untracked"},
	}
	got := FilterExpired(instances, 10*time.Second, now)
	if len(got) != 2 || got[0].ID != "fresh" || got[1].ID != "untracked" {
		t.Fatalf("FilterExpired() = %#v, want fresh and untracked", got)
	}
	if got := FilterExpired(instances, 0, now); len(got) != 3 {
		t.Fatalf("a zero ttl must disable filtering, got %#v", got)
	}
}
