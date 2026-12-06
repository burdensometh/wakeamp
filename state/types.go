package state

import (
	"time"
	"wakeamp/packet"
	"wakeamp/topology"
)

type EventKind string

const (
	Observe    EventKind = "observe"
	Withdraw   EventKind = "withdraw"
	Adjudicate EventKind = "adjudicate"
)

type Event struct {
	Kind        EventKind           `json:"kind"`
	Observation *packet.Observation `json:"observation,omitempty"`
	Agent       string              `json:"agent,omitempty"`
	LocalPort   string              `json:"local_port,omitempty"`
	Sequence    uint64              `json:"sequence,omitempty"`
	Reason      string              `json:"reason,omitempty"`
	// Adjudication carries a recorded human conflict ruling. It never mutates
	// the neighbor table; it is replayed to rebuild the adjudication registry.
	Adjudication *AdjudicationRecord `json:"adjudication,omitempty"`
	At           time.Time           `json:"at"`
}

// AdjudicationRecord is the durable journal shape of a ruling. The canonical
// definition lives in the topology package so replay and projection share it.
type AdjudicationRecord = topology.StoredAdjudication

type Batch struct {
	ID                 string    `json:"id"`
	Events             []Event   `json:"events"`
	CommittedAt        time.Time `json:"committed_at"`
	PreviousGeneration uint64    `json:"previous_generation"`
	ResultGeneration   uint64    `json:"result_generation"`
}
type envelope struct {
	Version  int    `json:"version"`
	Checksum string `json:"checksum"`
	Batch    Batch  `json:"batch"`
}

type Recovery struct {
	SnapshotLoaded     bool                 `json:"snapshot_loaded"`
	SnapshotGeneration uint64               `json:"snapshot_generation"`
	BatchesApplied     int                  `json:"batches_applied"`
	EventsApplied      int                  `json:"events_applied"`
	IgnoredTailBytes   int64                `json:"ignored_tail_bytes"`
	Generation         uint64               `json:"generation"`
	Adjudications      []AdjudicationRecord `json:"adjudications,omitempty"`
}

type Hooks interface {
	BeforeJournalAppend(Batch) error
	AfterJournalSync(Batch) error
	BeforeSnapshotReplace() error
}
type NopHooks struct{}

func (NopHooks) BeforeJournalAppend(Batch) error { return nil }
func (NopHooks) AfterJournalSync(Batch) error    { return nil }
func (NopHooks) BeforeSnapshotReplace() error    { return nil }
