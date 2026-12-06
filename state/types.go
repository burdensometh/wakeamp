package state

import (
	"time"
	"wakeamp/packet"
)

type EventKind string

const (
	Observe               EventKind = "observe"
	Withdraw              EventKind = "withdraw"
	ChassisRotation       EventKind = "chassis-rotation"
	ChassisRotationRevoke EventKind = "chassis-rotation-revoke"
)

type Event struct {
	Kind EventKind `json:"kind"`
	// Observe payload.
	Observation *packet.Observation `json:"observation,omitempty"`
	// Withdraw payload.
	Agent     string `json:"agent,omitempty"`
	LocalPort string `json:"local_port,omitempty"`
	Sequence  uint64 `json:"sequence,omitempty"`
	// ChassisRotation / ChassisRotationRevoke payload. From is the old label, To
	// is the stable physical chassis. EffectiveGeneration is stamped by the store
	// when the caller leaves it zero, so a journaled event always carries the
	// concrete generation at which it takes effect.
	From                packet.Identity `json:"from,omitempty"`
	To                  packet.Identity `json:"to,omitempty"`
	EffectiveGeneration uint64          `json:"effective_generation,omitempty"`
	Reason              string          `json:"reason,omitempty"`
	At                  time.Time       `json:"at"`
}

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
	SnapshotLoaded     bool   `json:"snapshot_loaded"`
	SnapshotGeneration uint64 `json:"snapshot_generation"`
	BatchesApplied     int    `json:"batches_applied"`
	EventsApplied      int    `json:"events_applied"`
	IgnoredTailBytes   int64  `json:"ignored_tail_bytes"`
	Generation         uint64 `json:"generation"`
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
