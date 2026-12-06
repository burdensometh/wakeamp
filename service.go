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
	mu        sync.RWMutex
	clock     expiry.Clock
	manual    *expiry.ManualClock
	table     *neighbor.Table
	scheduler *expiry.Scheduler
	// inventory is the static configured baseline (agents plus any config-declared
	// rotations). The registry holds the live rotation set including journaled
	// declarations and revocations; currentInventory merges the two.
	inventory topology.Inventory
	registry  *topology.ChassisRegistry
	store     *state.Store
	views     map[uint64]topology.View
	viewOrder []uint64
	maxViews  int
}

type Options struct {
	Clock     expiry.Clock
	Inventory topology.Inventory
	StateDir  string
	Hooks     state.Hooks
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
	registry := topology.NewChassisRegistry(opts.Inventory.ChassisRotations)
	// Attach the registry before recovery so rotation events replayed from the
	// journal land in the same place as freshly committed ones.
	st.SetRotationApplier(registry)
	svc := &Service{clock: opts.Clock, table: neighbor.NewTable(), scheduler: expiry.NewScheduler(), inventory: opts.Inventory, registry: registry, store: st, views: map[uint64]topology.View{}, maxViews: 128}
	if m, ok := opts.Clock.(*expiry.ManualClock); ok {
		svc.manual = m
	}
	if _, err := st.Recover(svc.table, opts.Clock.Now()); err != nil {
		return nil, err
	}
	if err := registry.Validate(opts.Inventory.Agents); err != nil {
		return nil, err
	}
	svc.rebuildSchedule()
	svc.rememberView()
	return svc, nil
}

// currentInventory pairs the static agents with the live rotation declarations.
// Callers must hold s.mu (or be in a constructor before the service is shared).
func (s *Service) currentInventory() topology.Inventory {
	return s.registry.Inventory(s.inventory.Agents)
}

func (s *Service) rebuildSchedule() {
	snap := s.table.Snapshot(s.clock.Now())
	for _, e := range snap.Entries {
		if e.Status == neighbor.Active {
			s.scheduler.Schedule(expiry.Deadline{Key: e.Key(), At: e.Deadline, Sequence: e.Observation.Sequence})
		}
	}
}
func (s *Service) rememberView() topology.View {
	snap := s.table.Snapshot(s.clock.Now())
	view := topology.Reconcile(snap, s.currentInventory())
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
	return s.commitBatchLocked(id, events)
}

func (s *Service) commitBatchLocked(id string, events []state.Event) (neighbor.Snapshot, error) {
	snap, err := s.store.Commit(s.table, state.Batch{ID: id, Events: events, CommittedAt: s.clock.Now()})
	if err != nil {
		return neighbor.Snapshot{}, err
	}
	s.rebuildSchedule()
	s.rememberView()
	return snap, nil
}

// DeclareChassisRotation journals a generation-gated chassis alias rotation and
// applies it to the live registry. A zero effectiveGeneration takes effect at
// the current neighbor generation. The combined declaration set is validated
// before anything is journaled, so an invalid rotation never becomes durable.
func (s *Service) DeclareChassisRotation(rot topology.ChassisRotation) (neighbor.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rot.EffectiveGeneration == 0 {
		rot.EffectiveGeneration = s.table.Generation()
	}
	candidate := s.currentInventory()
	candidate.ChassisRotations = append(append([]topology.ChassisRotation(nil), candidate.ChassisRotations...), rot)
	if err := topology.ValidateSnapshotInventory(candidate); err != nil {
		return neighbor.Snapshot{}, err
	}
	event := state.Event{
		Kind:                state.ChassisRotation,
		From:                rot.From,
		To:                  rot.To,
		EffectiveGeneration: rot.EffectiveGeneration,
		Reason:              rot.Reason,
		At:                  s.clock.Now(),
	}
	return s.commitBatchLocked(fmt.Sprintf("rotation-%s-%s-%d", rot.From.Canonical(), rot.To.Canonical(), rot.EffectiveGeneration), []state.Event{event})
}

// RevokeChassisRotation journals the revocation of an existing from->to alias
// mapping. Revocation only stops future application of the mapping; historical
// evidence and pre-revocation views are left untouched.
func (s *Service) RevokeChassisRotation(from, to packet.Identity, reason string) (neighbor.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pair := from.Canonical() + "->" + to.Canonical()
	active := false
	for _, rot := range s.registry.Rotations() {
		if rot.From.Canonical() == from.Canonical() && rot.To.Canonical() == to.Canonical() && rot.RevokedAtGeneration == 0 {
			active = true
			break
		}
	}
	if !active {
		return neighbor.Snapshot{}, fmt.Errorf("no active chassis rotation for %s", pair)
	}
	atGeneration := s.table.Generation()
	event := state.Event{
		Kind:                state.ChassisRotationRevoke,
		From:                from,
		To:                  to,
		EffectiveGeneration: atGeneration,
		Reason:              reason,
		At:                  s.clock.Now(),
	}
	return s.commitBatchLocked(fmt.Sprintf("rotation-revoke-%s-%d", pair, atGeneration), []state.Event{event})
}

// ChassisRotations returns the live chassis alias rotation declarations.
func (s *Service) ChassisRotations() []topology.ChassisRotation {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.registry.Rotations()
}

// ChassisRotationsInventory returns the full generation-agnostic inventory
// (agents plus live rotation declarations) so callers can build their own
// generation-bound resolver for historical analysis.
func (s *Service) ChassisRotationsInventory() topology.Inventory {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentInventory()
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
	return topology.Reconcile(s.table.Snapshot(s.clock.Now()), s.currentInventory())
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
	current := topology.Reconcile(s.table.Snapshot(s.clock.Now()), s.currentInventory())
	return topology.Diff(old, current), nil
}
func (s *Service) Verify() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap := s.table.Snapshot(s.clock.Now())
	inv := s.currentInventory()
	return verify.Check(snap, topology.Reconcile(snap, inv), inv)
}

type Statistics struct {
	Neighbors neighbor.Statistics     `json:"neighbors"`
	Topology  topology.ViewStatistics `json:"topology"`
}

func (s *Service) Statistics() Statistics {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := s.table.Snapshot(s.clock.Now())
	view := topology.Reconcile(snapshot, s.currentInventory())
	return Statistics{
		Neighbors: snapshot.Statistics(),
		Topology:  view.Statistics(),
	}
}

func (s *Service) ExplainLink(id string) (topology.Explanation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	view := topology.Reconcile(s.table.Snapshot(s.clock.Now()), s.currentInventory())
	return view.Explain(id)
}

func (s *Service) Audit() verify.Report {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := s.table.Snapshot(s.clock.Now())
	inv := s.currentInventory()
	view := topology.Reconcile(snapshot, inv)
	return verify.Audit(snapshot, view, inv)
}

func (s *Service) Save() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store.SaveSnapshot(s.table, s.clock.Now())
}
func (s *Service) StateDirectory() string { return s.store.Directory() }
