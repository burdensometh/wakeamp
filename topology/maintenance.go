package topology

import (
	"time"
	"wakeamp/neighbor"
)

// ReconcileOptions controls optional projection behavior. The zero value keeps
// the historical reconciliation semantics (TTL expiry removes evidence from
// the derived view immediately).
type ReconcileOptions struct {
	// MaintenanceRetention is the planned-maintenance retention period granted
	// to a link that was bidirectionally confirmed before its evidence TTL
	// expired. A positive value keeps the original link in the Maintenance state
	// for retention after the persisted TTL deadline. Zero disables retention.
	MaintenanceRetention time.Duration `json:"maintenance_retention,omitempty"`
}

// ReconcileOption is a functional option accepted by Reconcile.
type ReconcileOption func(*ReconcileOptions)

// WithMaintenanceRetention configures the planned-maintenance retention window.
func WithMaintenanceRetention(retention time.Duration) ReconcileOption {
	return func(o *ReconcileOptions) {
		o.MaintenanceRetention = retention
	}
}

type evidenceClass int

const (
	// evidenceLive: entry is Active and its TTL deadline is still in the future.
	evidenceLive evidenceClass = iota
	// evidenceHeld: TTL has expired but the entry is inside the maintenance
	// retention window anchored to its persisted TTL deadline.
	evidenceHeld
	// evidenceGone: explicitly withdrawn (including TTL=0), retention elapsed,
	// or retention disabled. Such evidence never justifies a projected link.
	evidenceGone
)

// EvidenceClass is the exported classification of a neighbor entry for the
// maintenance-aware projection. The numeric values are stable API.
type EvidenceClass int

const (
	EvidenceGone EvidenceClass = iota
	EvidenceLive
	EvidenceHeld
)

// ClassifyEvidence classifies one neighbor entry at now under the given
// maintenance retention window. It is exported so the independent cold
// reconciliation can mirror the online projection without calling it.
func ClassifyEvidence(e neighbor.Entry, now time.Time, retention time.Duration) EvidenceClass {
	switch classifyEvidence(e, now, retention) {
	case evidenceLive:
		return EvidenceLive
	case evidenceHeld:
		return EvidenceHeld
	default:
		return EvidenceGone
	}
}

// classifyEvidence decides how one neighbor entry participates in a
// maintenance-aware projection at now.
//
// The retention window is anchored to Entry.Deadline, which is the original TTL
// deadline and is persisted in the snapshot/journal. Recovery after a restart
// therefore evaluates the same absolute window and can never restart the
// retention duration from the reopen time.
func classifyEvidence(e neighbor.Entry, now time.Time, retention time.Duration) evidenceClass {
	// An explicit withdrawal — operator withdraw or an observation carrying
	// TTL=0 — terminates any retention immediately. It is never held.
	if e.Status == neighbor.Withdrawn {
		return evidenceGone
	}
	if e.Status == neighbor.Active && now.Before(e.Deadline) {
		return evidenceLive
	}
	// The TTL deadline has passed (the table may already have flipped the entry
	// to Expired, or the projection time simply passed the deadline before
	// Expire ran).
	if retention <= 0 {
		return evidenceGone
	}
	if now.Before(e.Deadline.Add(retention)) {
		return evidenceHeld
	}
	return evidenceGone
}

// WithinMaintenanceHold reports whether an entry whose TTL has expired is
// still inside its maintenance retention window at now. It is used by the
// independent audit invariants to accept preserved maintenance evidence.
func WithinMaintenanceHold(e neighbor.Entry, now time.Time, retention time.Duration) bool {
	return classifyEvidence(e, now, retention) == evidenceHeld
}

func normalizeRetention(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}
