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
	inventory topology.Inventory
	store     *state.Store
	tracker   *topology.MoveTracker
	views     map[uint64]topology.View
	viewOrder []uint64
	maxViews  int
	moves     []topology.Move
	movesAt   uint64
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
	svc := &Service{clock: opts.Clock, table: neighbor.NewTable(), scheduler: expiry.NewScheduler(), inventory: opts.Inventory, store: st, tracker: topology.NewMoveTracker(), views: map[uint64]topology.View{}, maxViews: 128}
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
func (s *Service) reconcileLocked(snap neighbor.Snapshot) topology.View {
	return s.tracker.ReconcileSnapshot(snap, s.inventory)
}

func (s *Service) rememberView() topology.View {
	snap := s.table.Snapshot(s.clock.Now())
	view := s.reconcileLocked(snap)
	s.views[view.Generation] = view
	s.viewOrder = append(s.viewOrder, view.Generation)
	if len(s.viewOrder) > s.maxViews {
		delete(s.views, s.viewOrder[0])
		s.viewOrder = s.viewOrder[1:]
	}
	ends := topology.TerminalEnds(snap)
	if moves := s.tracker.Observe(view, ends); len(moves) > 0 {
		s.moves = moves
		s.movesAt = view.Generation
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
	return s.tracker.ReconcileSnapshot(s.table.Snapshot(s.clock.Now()), s.inventory)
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
	current := s.tracker.ReconcileSnapshot(s.table.Snapshot(s.clock.Now()), s.inventory)
	return topology.Diff(old, current), nil
}
func (s *Service) Verify() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap := s.table.Snapshot(s.clock.Now())
	view := s.tracker.ReconcileSnapshot(snap, s.inventory)
	return verify.CheckWith(snap, view, s.inventory, s.tracker.StaleFunc())
}

type Statistics struct {
	Neighbors neighbor.Statistics     `json:"neighbors"`
	Topology  topology.ViewStatistics `json:"topology"`
}

func (s *Service) Statistics() Statistics {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := s.table.Snapshot(s.clock.Now())
	view := s.tracker.ReconcileSnapshot(snapshot, s.inventory)
	return Statistics{
		Neighbors: snapshot.Statistics(),
		Topology:  view.Statistics(),
	}
}

func (s *Service) ExplainLink(id string) (topology.Explanation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	view := s.tracker.ReconcileSnapshot(s.table.Snapshot(s.clock.Now()), s.inventory)
	return view.Explain(id)
}

func (s *Service) Audit() verify.Report {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snapshot := s.table.Snapshot(s.clock.Now())
	view := s.tracker.ReconcileSnapshot(snapshot, s.inventory)
	return verify.AuditWith(snapshot, view, s.inventory, s.tracker.StaleFunc())
}

// Moves returns the most recent move transitions observed, bound to the
// generation at which they were detected.
func (s *Service) Moves() (uint64, []topology.Move) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]topology.Move, len(s.moves))
	copy(out, s.moves)
	return s.movesAt, out
}

func (s *Service) Save() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store.SaveSnapshot(s.table, s.clock.Now())
}
func (s *Service) StateDirectory() string { return s.store.Directory() }
