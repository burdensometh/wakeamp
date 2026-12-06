package state

import (
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

type EventKind string

const (
	Observe  EventKind = "observe"
	Withdraw EventKind = "withdraw"
)

type Event struct {
	Kind        EventKind           `json:"kind"`
	Observation *packet.Observation `json:"observation,omitempty"`
	Agent       string              `json:"agent,omitempty"`
	LocalPort   string              `json:"local_port,omitempty"`
	Sequence    uint64              `json:"sequence,omitempty"`
	Reason      string              `json:"reason,omitempty"`
	At          time.Time           `json:"at"`
}

type Batch struct {
	ID                 string    `json:"id"`
	Events             []Event   `json:"events"`
	CommittedAt        time.Time `json:"committed_at"`
	PreviousGeneration uint64    `json:"previous_generation"`
	ResultGeneration   uint64    `json:"result_generation"`
}

// Record kinds written at journal version 3.
const (
	recordBatch   = "batch"
	recordConfirm = "confirm"
)

// record is the on-disk union of the v2 envelope and the v3 two-phase
// records. A v2 row carries version 2 with a batch and no kind and is
// treated as already committed; its checksum covers the whole batch. A v3
// batch becomes visible only once a confirm record carrying the same batch
// id and checksum is durable, so a crash that leaves only the body (or only
// the marker) exposes nothing. The v3 checksum is the content digest of the
// batch id and events, so identical retries are recognized regardless of
// when they are stamped.
type record struct {
	Version  int    `json:"version"`
	Kind     string `json:"kind,omitempty"`
	Checksum string `json:"checksum,omitempty"`
	Batch    *Batch `json:"batch,omitempty"`
	BatchID  string `json:"batch_id,omitempty"`
}

// Ledger sources identify which journal generation committed a batch.
const (
	SourceLegacyV2 = "v2"
	SourceV3       = "v3"
)

// CommittedBatch is the durable ledger entry proving a batch committed. The
// ledger is rebuilt from the journals on recovery and is carried inside v3
// snapshots so commit status survives journal compaction.
type CommittedBatch struct {
	ID string `json:"id"`
	// Checksum is the checksum exactly as the journal row carried it: the
	// full-batch checksum for v2 rows, the content digest for v3 rows. It is
	// kept so old rows stay traceable.
	Checksum string `json:"checksum"`
	// Content is the idempotency identity: a digest of the batch id and its
	// events only, so server-assigned timestamps and generations never turn
	// an identical retry into a conflict.
	Content          string    `json:"content"`
	CommittedAt      time.Time `json:"committed_at"`
	ResultGeneration uint64    `json:"result_generation"`
	Source           string    `json:"source"`
}

// BatchStatus answers whether a batch identifier has been committed. It is
// answered from the ledger, so it stays correct after restart and after the
// journal has been compacted away.
type BatchStatus struct {
	ID               string    `json:"id"`
	Committed        bool      `json:"committed"`
	Checksum         string    `json:"checksum,omitempty"`
	Content          string    `json:"content,omitempty"`
	CommittedAt      time.Time `json:"committed_at,omitempty"`
	ResultGeneration uint64    `json:"result_generation,omitempty"`
	Source           string    `json:"source,omitempty"`
}

type Recovery struct {
	SnapshotLoaded     bool   `json:"snapshot_loaded"`
	SnapshotGeneration uint64 `json:"snapshot_generation"`
	BatchesApplied     int    `json:"batches_applied"`
	EventsApplied      int    `json:"events_applied"`
	IgnoredTailBytes   int64  `json:"ignored_tail_bytes"`
	Generation         uint64 `json:"generation"`
	// UnconfirmedBatches counts v3 bodies discarded because no confirm
	// record survived; their events never reached the table.
	UnconfirmedBatches int `json:"unconfirmed_batches,omitempty"`
	// OrphanConfirms counts confirm records with no matching batch body.
	OrphanConfirms int `json:"orphan_confirms,omitempty"`
	// LedgerBatches is the number of committed batches known after recovery.
	LedgerBatches int `json:"ledger_batches,omitempty"`
}

// snapshotFile is the v3 snapshot document: neighbor state plus the
// committed-batch ledger, so commit status and idempotency survive journal
// compaction.
type snapshotFile struct {
	Version  int               `json:"version"`
	Snapshot neighbor.Snapshot `json:"snapshot"`
	Batches  []CommittedBatch  `json:"batches"`
	SavedAt  time.Time         `json:"saved_at"`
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
