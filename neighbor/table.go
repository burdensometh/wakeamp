package neighbor

import (
	"errors"
	"sort"
	"sync"
	"time"
	"wakeamp/packet"
)

var (
	ErrStaleSequence     = errors.New("stale observation sequence")
	ErrAuthorityMismatch = errors.New("source authority changed for an existing source")
)

type Change struct {
	Generation uint64 `json:"generation"`
	Kind       string `json:"kind"`
	Key        string `json:"key"`
	Before     *Entry `json:"before,omitempty"`
	After      *Entry `json:"after,omitempty"`
}

type Table struct {
	mu         sync.RWMutex
	entries    map[string]Entry
	generation uint64
	changes    []Change
	maxChanges int
}

func NewTable() *Table { return &Table{entries: map[string]Entry{}, maxChanges: 4096} }

func cloneEntry(e Entry) *Entry {
	c := e
	c.Observation.Aliases = append([]string(nil), e.Observation.Aliases...)
	return &c
}

func (t *Table) appendChange(c Change) {
	t.changes = append(t.changes, c)
	if len(t.changes) > t.maxChanges {
		t.changes = append([]Change(nil), t.changes[len(t.changes)-t.maxChanges:]...)
	}
}

func observationsEqual(a, b packet.Observation) bool {
	return a.SourceKey() == b.SourceKey() && a.RemoteKey() == b.RemoteKey() && a.TTL == b.TTL && a.Sequence == b.Sequence && a.Authority.Normalized() == b.Authority.Normalized() && a.AggregationID == b.AggregationID && a.SystemName == b.SystemName && a.PortDescription == b.PortDescription
}

func (t *Table) Apply(o packet.Observation) (ApplyResult, error) {
	if err := o.Validate(); err != nil {
		return ApplyResult{}, err
	}
	if o.ReceivedAt.IsZero() {
		o.ReceivedAt = time.Now().UTC()
	}
	key := o.SourceKey()
	t.mu.Lock()
	defer t.mu.Unlock()
	prev, exists := t.entries[key]
	// A source's authority is a property of how it was declared, not of the
	// frame that arrived last. Re-labelling it mid-stream would let a mirror
	// claim primary weight (or silently demote a healthy primary), so the
	// durable class wins and the conflicting frame is refused.
	if exists && o.Authority.Normalized() != prev.AuthorityClass() {
		return ApplyResult{Key: key, Generation: t.generation, Ignored: true, Reason: "authority-mismatch", Previous: cloneEntry(prev), Current: cloneEntry(prev)}, ErrAuthorityMismatch
	}
	if exists && o.Sequence < prev.Observation.Sequence {
		return ApplyResult{Key: key, Generation: t.generation, Ignored: true, Reason: "stale-sequence", Previous: cloneEntry(prev), Current: cloneEntry(prev)}, ErrStaleSequence
	}
	if exists && o.Sequence == prev.Observation.Sequence {
		if observationsEqual(o, prev.Observation) && !o.ReceivedAt.After(prev.UpdatedAt) {
			return ApplyResult{Key: key, Generation: t.generation, Ignored: true, Reason: "duplicate", Previous: cloneEntry(prev), Current: cloneEntry(prev)}, nil
		}
		if o.ReceivedAt.Before(prev.UpdatedAt) {
			return ApplyResult{Key: key, Generation: t.generation, Ignored: true, Reason: "older-receive-time", Previous: cloneEntry(prev), Current: cloneEntry(prev)}, ErrStaleSequence
		}
	}
	t.generation++
	entry := Entry{Observation: o, Status: Active, Deadline: o.ReceivedAt.Add(o.TTL), UpdatedAt: o.ReceivedAt, Generation: t.generation}
	if o.TTL == 0 {
		entry.Status = Withdrawn
		entry.Deadline = o.ReceivedAt
		entry.WithdrawalReason = "ttl-zero"
	}
	t.entries[key] = entry
	var before *Entry
	if exists {
		before = cloneEntry(prev)
	}
	t.appendChange(Change{Generation: t.generation, Kind: "apply", Key: key, Before: before, After: cloneEntry(entry)})
	return ApplyResult{Key: key, Generation: t.generation, Changed: true, Previous: before, Current: cloneEntry(entry)}, nil
}

func (t *Table) Withdraw(agent, port, reason string, sequence uint64, at time.Time) (ApplyResult, error) {
	key := packet.Observation{Agent: agent, LocalPort: port}.SourceKey()
	t.mu.Lock()
	defer t.mu.Unlock()
	prev, ok := t.entries[key]
	if !ok {
		return ApplyResult{Key: key, Generation: t.generation, Ignored: true, Reason: "not-found"}, nil
	}
	if sequence < prev.Observation.Sequence {
		return ApplyResult{Key: key, Generation: t.generation, Ignored: true, Reason: "stale-sequence", Current: cloneEntry(prev)}, ErrStaleSequence
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	t.generation++
	next := prev
	next.Status = Withdrawn
	next.Deadline = at
	next.UpdatedAt = at
	next.Generation = t.generation
	next.WithdrawalReason = reason
	next.Observation.Sequence = sequence
	t.entries[key] = next
	t.appendChange(Change{Generation: t.generation, Kind: "withdraw", Key: key, Before: cloneEntry(prev), After: cloneEntry(next)})
	return ApplyResult{Key: key, Generation: t.generation, Changed: true, Previous: cloneEntry(prev), Current: cloneEntry(next)}, nil
}

func (t *Table) Expire(now time.Time) []Change {
	t.mu.Lock()
	defer t.mu.Unlock()
	keys := make([]string, 0)
	for key, e := range t.entries {
		if e.Status == Active && !now.Before(e.Deadline) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	out := make([]Change, 0, len(keys))
	for _, key := range keys {
		prev := t.entries[key]
		t.generation++
		next := prev
		next.Status = Expired
		next.UpdatedAt = now
		next.Generation = t.generation
		next.WithdrawalReason = "ttl-expired"
		t.entries[key] = next
		c := Change{Generation: t.generation, Kind: "expire", Key: key, Before: cloneEntry(prev), After: cloneEntry(next)}
		t.appendChange(c)
		out = append(out, c)
	}
	return out
}

func (t *Table) Snapshot(at time.Time) Snapshot {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := Snapshot{Generation: t.generation, At: at, Entries: make([]Entry, 0, len(t.entries))}
	for _, e := range t.entries {
		out.Entries = append(out.Entries, *cloneEntry(e))
	}
	sort.Slice(out.Entries, func(i, j int) bool { return out.Entries[i].Key() < out.Entries[j].Key() })
	return out
}

func (t *Table) Restore(s Snapshot) error {
	if err := ValidateSnapshot(s); err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.entries = map[string]Entry{}
	for _, e := range s.Entries {
		t.entries[e.Key()] = e
	}
	t.generation = s.Generation
	t.changes = nil
	return nil
}

func (t *Table) ChangesAfter(generation uint64) []Change {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := []Change{}
	for _, c := range t.changes {
		if c.Generation > generation {
			out = append(out, c)
		}
	}
	return out
}
func (t *Table) Generation() uint64 { t.mu.RLock(); defer t.mu.RUnlock(); return t.generation }
