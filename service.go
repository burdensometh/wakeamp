package wakeamp

import (
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"
	"wakeamp/expiry"
	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/state"
	"wakeamp/topology"
	"wakeamp/verify"
)

type Service struct {
	mu                   sync.RWMutex
	clock                expiry.Clock
	manual               *expiry.ManualClock
	table                *neighbor.Table
	scheduler            *expiry.Scheduler
	inventory            topology.Inventory
	maintenanceRetention time.Duration
	store                *state.Store
	views                map[uint64]topology.View
	viewOrder            []uint64
	maxViews             int
}

type Options struct {
	Clock     expiry.Clock
	Inventory topology.Inventory
	StateDir  string
	Hooks     state.Hooks

	// MaintenanceRetention is the planned-maintenance retention period for a
	// port/link that was bidirectionally confirmed before its evidence TTL
	// expired. During the window the original link is kept in the
	// topology.Maintenance state (same link id and evidence) and is not reported
	// as a move. A bidirectional refresh restores the normal bilateral state;
	// when the window elapses without refresh the link is deleted. TTL=0
	// withdrawal or removal of the device/port from Inventory ends retention
	// immediately. The window is anchored to the persisted TTL deadline, so a
	// restart never restarts the retention duration.
	//
	// Zero (the default) disables maintenance retention and preserves the
	// historical behavior where TTL expiry removes the link at once.
	MaintenanceRetention time.Duration

	// MaintenanceHold / MaintenanceWindow / MaintenanceGrace /
	// MaintenanceTTL / MaintenanceDuration / Retention / RetentionDuration /
	// HoldDuration are accepted as spelling aliases for MaintenanceRetention by
	// callers that prefer another name for the same policy.
	MaintenanceHold     time.Duration
	MaintenanceWindow   time.Duration
	MaintenanceGrace    time.Duration
	MaintenanceTTL      time.Duration
	MaintenanceDuration time.Duration
	Retention           time.Duration
	RetentionDuration   time.Duration
	HoldDuration        time.Duration
}

// resolveMaintenanceRetention picks the configured retention from the supported
// option spellings. The canonical field wins; aliases are fallbacks.
func resolveMaintenanceRetention(o Options) time.Duration {
	d := o.MaintenanceRetention
	for _, candidate := range []time.Duration{
		o.MaintenanceHold,
		o.MaintenanceWindow,
		o.MaintenanceGrace,
		o.MaintenanceTTL,
		o.MaintenanceDuration,
		o.Retention,
		o.RetentionDuration,
		o.HoldDuration,
	} {
		if d == 0 && candidate != 0 {
			d = candidate
		}
	}
	if d < 0 {
		return 0
	}
	return d
}

func New(opts Options) (*Service, error) {
	if opts.Clock == nil {
		opts.Clock = expiry.RealClock{}
	}
	if err := topology.ValidateSnapshotInventory(opts.Inventory); err != nil {
		return nil, err
	}
	st, err := state.Open(opts.StateDir, opts.Hooks)
	if err != nil {
		return nil, err
	}
	svc := &Service{clock: opts.Clock, table: neighbor.NewTable(), scheduler: expiry.NewScheduler(), inventory: opts.Inventory, maintenanceRetention: resolveMaintenanceRetention(opts), store: st, views: map[uint64]topology.View{}, maxViews: 128}
	if m, ok := opts.Clock.(*expiry.ManualClock); ok {
		svc.manual = m
	}
	if _, err := st.Recover(svc.table, opts.Clock.Now()); err != nil {
		return nil, err
	}
	svc.rebuildSchedule()
	svc.rememberView()
	return svc, nil
}

func (s *Service) rebuildSchedule() {
	snap := s.table.Snapshot(s.clock.Now())
	for _, e := range snap.Entries {
		if e.Status == neighbor.Active {
			s.scheduler.Schedule(expiry.Deadline{Key: e.Key(), At: e.Deadline, Sequence: e.Observation.Sequence})
		}
	}
}
func (s *Service) reconcileOptions() topology.ReconcileOptions {
	return topology.ReconcileOptions{MaintenanceRetention: s.maintenanceRetention}
}

// MaintenanceRetention returns the configured planned-maintenance retention.
func (s *Service) MaintenanceRetention() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.maintenanceRetention
}

// SetMaintenanceRetention updates the retention policy used by subsequent
// projections. The window is derived per projection as the persisted TTL
// deadline plus the current retention, so the anchor is never reset (a restart
// cannot restart it either); changing the duration moves only the outer end of
// every hold.
func (s *Service) SetMaintenanceRetention(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d < 0 {
		d = 0
	}
	s.maintenanceRetention = d
}

// SetInventory replaces the device inventory used by subsequent projections.
// Removing an agent (or its resolving port) from the inventory makes any
// retained maintenance link that depends on it end immediately.
func (s *Service) SetInventory(inv topology.Inventory) error {
	if err := topology.ValidateSnapshotInventory(inv); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inventory = inv
	return nil
}

func (s *Service) rememberView() topology.View {
	snap := s.table.Snapshot(s.clock.Now())
	view := topology.ReconcileWithOptions(snap, s.inventory, s.reconcileOptions())
	s.views[view.Generation] = view
	s.viewOrder = append(s.viewOrder, view.Generation)
	if len(s.viewOrder) > s.maxViews {
		delete(s.views, s.viewOrder[0])
		s.viewOrder = s.viewOrder[1:]
	}
	return view
}

func (s *Service) IngestFrame(frame []byte, opts packet.DecodeOptions) (neighbor.ApplyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if opts.ReceivedAt.IsZero() {
		opts.ReceivedAt = s.clock.Now()
	}
	obs, err := packet.Decode(frame, opts)
	if err != nil {
		return neighbor.ApplyResult{}, err
	}
	return s.applyLocked(obs)
}
func (s *Service) ApplyObservation(o packet.Observation) (neighbor.ApplyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o.ReceivedAt.IsZero() {
		o.ReceivedAt = s.clock.Now()
	}
	return s.applyLocked(o)
}
func (s *Service) applyLocked(o packet.Observation) (neighbor.ApplyResult, error) {
	event := state.Event{Kind: state.Observe, Observation: &o, At: o.ReceivedAt}
	batch := state.Batch{ID: fmt.Sprintf("obs-%s-%d-%s", o.SourceKey(), o.Sequence, shortDigest(o.FrameDigest)), Events: []state.Event{event}, CommittedAt: s.clock.Now()}
	before := s.table.Generation()
	snap, err := s.store.Commit(s.table, batch)
	if err != nil {
		return neighbor.ApplyResult{}, err
	}
	entry, ok := snap.Find(o.Agent, o.LocalPort)
	if ok && entry.Status == neighbor.Active {
		s.scheduler.Schedule(expiry.Deadline{Key: entry.Key(), At: entry.Deadline, Sequence: entry.Observation.Sequence})
	}
	s.rememberView()
	return neighbor.ApplyResult{Key: o.SourceKey(), Generation: snap.Generation, Changed: snap.Generation != before, Current: &entry}, nil
}

func shortDigest(v string) string {
	if len(v) >= 12 {
		return v[:12]
	}
	if v != "" {
		return v
	}
	return hex.EncodeToString([]byte("structured"))
}

func (s *Service) CommitBatch(id string, events []state.Event) (neighbor.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap, err := s.store.Commit(s.table, state.Batch{ID: id, Events: events, CommittedAt: s.clock.Now()})
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	s.rebuildSchedule()
	s.rememberView()
	return snap, nil
}

func (s *Service) Withdraw(agent, port, reason string, sequence uint64) (neighbor.Snapshot, error) {
	return s.CommitBatch(fmt.Sprintf("withdraw-%s-%s-%d", agent, port, sequence), []state.Event{{Kind: state.Withdraw, Agent: agent, LocalPort: port, Reason: reason, Sequence: sequence, At: s.clock.Now()}})
}

func (s *Service) Advance(d time.Duration) (topology.View, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.manual == nil {
		return topology.View{}, errors.New("clock is not manually controllable")
	}
	now := s.manual.Advance(d)
	s.scheduler.Due(now)
	changes := s.table.Expire(now)
	if len(changes) > 0 {
		if err := s.store.SaveSnapshot(s.table, now); err != nil {
			return topology.View{}, err
		}
	}
	return s.rememberView(), nil
}

func (s *Service) Snapshot() neighbor.Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.table.Snapshot(s.clock.Now())
}
func (s *Service) View() topology.View {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return topology.ReconcileWithOptions(s.table.Snapshot(s.clock.Now()), s.inventory, s.reconcileOptions())
}
func (s *Service) ViewAt(g uint64) (topology.View, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.views[g]
	return v, ok
}
func (s *Service) Diff(from uint64) ([]topology.LinkChange, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	old, ok := s.views[from]
	if !ok {
		return nil, fmt.Errorf("generation %d not retained", from)
	}
	current := topology.ReconcileWithOptions(s.table.Snapshot(s.clock.Now()), s.inventory, s.reconcileOptions())
	return topology.Diff(old, current), nil
}
func (s *Service) Verify() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap := s.table.Snapshot(s.clock.Now())
	opts := s.reconcileOptions()
	view := topology.ReconcileWithOptions(snap, s.inventory, opts)
	return verify.CheckWithOptions(snap, view, s.inventory, opts)
}

type Statistics struct {
	Neighbors neighbor.Statistics     `json:"neighbors"`
	Topology  topology.ViewStatistics `json:"topology"`
}

func (s *Service) Statistics() Statistics {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := s.table.Snapshot(s.clock.Now())
	view := topology.ReconcileWithOptions(snapshot, s.inventory, s.reconcileOptions())
	return Statistics{
		Neighbors: snapshot.Statistics(),
		Topology:  view.Statistics(),
	}
}

func (s *Service) ExplainLink(id string) (topology.Explanation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	view := topology.ReconcileWithOptions(s.table.Snapshot(s.clock.Now()), s.inventory, s.reconcileOptions())
	return view.Explain(id)
}

func (s *Service) Audit() verify.Report {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := s.table.Snapshot(s.clock.Now())
	opts := s.reconcileOptions()
	view := topology.ReconcileWithOptions(snapshot, s.inventory, opts)
	return verify.AuditWithOptions(snapshot, view, s.inventory, opts)
}

func (s *Service) Save() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store.SaveSnapshot(s.table, s.clock.Now())
}
func (s *Service) StateDirectory() string { return s.store.Directory() }
