package verify

import (
	"fmt"
	"sort"
	"strings"
	"wakeamp/neighbor"
	"wakeamp/topology"
)

type Violation struct {
	Code     string `json:"code"`
	Object   string `json:"object"`
	Message  string `json:"message"`
	Severity string `json:"severity"`
}

type Report struct {
	Generation uint64      `json:"generation"`
	Violations []Violation `json:"violations"`
	Checks     int         `json:"checks"`
}

func (r *Report) add(code, object, message, severity string) {
	r.Violations = append(r.Violations, Violation{
		Code:     code,
		Object:   object,
		Message:  message,
		Severity: severity,
	})
}

func Audit(snapshot neighbor.Snapshot, view topology.View, inventory topology.Inventory) Report {
	return AuditWithOptions(snapshot, view, inventory, topology.ReconcileOptions{})
}

// AuditWithOptions runs the field-level invariant audit with projection
// options. When maintenance retention is configured, preserved TTL-expired
// evidence inside the retention window is allowed to justify Maintenance
// links instead of being flagged as evidence-not-active.
func AuditWithOptions(snapshot neighbor.Snapshot, view topology.View, inventory topology.Inventory, opts topology.ReconcileOptions) Report {
	retention := opts.MaintenanceRetention
	if retention < 0 {
		retention = 0
	}
	report := Report{Generation: snapshot.Generation}
	report.Checks++
	if snapshot.Generation != view.Generation {
		report.add("generation-mismatch", "view",
			fmt.Sprintf("neighbor generation %d, link generation %d", snapshot.Generation, view.Generation),
			"error",
		)
	}
	report.Checks++
	if err := neighbor.ValidateSnapshot(snapshot); err != nil {
		report.add("neighbor-snapshot-invalid", "neighbors", err.Error(), "error")
	}
	report.Checks++
	if err := topology.ValidateSnapshotInventory(inventory); err != nil {
		report.add("inventory-invalid", "inventory", err.Error(), "error")
	}
	report.Checks++
	if err := view.Validate(); err != nil {
		report.add("link-view-invalid", "links", err.Error(), "error")
	}

	entries := map[string]neighbor.Entry{}
	for _, entry := range snapshot.Entries {
		entries[entry.Key()] = entry
	}
	for _, link := range view.Links {
		report.Checks++
		if link.Generation != view.Generation {
			report.add("link-generation-mismatch", link.ID,
				fmt.Sprintf("link generation %d, view generation %d", link.Generation, view.Generation),
				"error",
			)
		}
		directions := map[string]struct{}{}
		for _, evidence := range link.Evidence {
			report.Checks++
			entry, ok := entries[evidence.Source]
			if !ok {
				report.add("evidence-source-missing", link.ID, evidence.Source, "error")
				continue
			}
			if !entry.ActiveAt(snapshot.At) && !topology.WithinMaintenanceHold(entry, snapshot.At, retention) {
				report.add("evidence-not-active", link.ID, evidence.Source, "error")
			}
			if evidence.Sequence != entry.Observation.Sequence {
				report.add("evidence-sequence-mismatch", link.ID, evidence.Source, "error")
			}
			directions[evidence.Local.Key()+"->"+evidence.Remote.Key()] = struct{}{}
		}
		if link.State == topology.Bilateral {
			forward := link.A.Key() + "->" + link.B.Key()
			reverse := link.B.Key() + "->" + link.A.Key()
			if _, ok := directions[forward]; !ok {
				report.add("bilateral-missing-forward", link.ID, forward, "error")
			}
			if _, ok := directions[reverse]; !ok {
				report.add("bilateral-missing-reverse", link.ID, reverse, "error")
			}
		}
	}

	reference := ColdReconcileWithOptions(snapshot, inventory, opts)
	for _, mismatch := range Compare(view, reference) {
		report.Checks++
		report.add("oracle-mismatch", mismatch.LinkID,
			fmt.Sprintf("field %s online=%v reference=%v", mismatch.Field, mismatch.Online, mismatch.Reference),
			"error",
		)
	}
	sort.Slice(report.Violations, func(i, j int) bool {
		left := report.Violations[i]
		right := report.Violations[j]
		if left.Code != right.Code {
			return left.Code < right.Code
		}
		return left.Object < right.Object
	})
	return report
}

func (r Report) Error() error {
	if len(r.Violations) == 0 {
		return nil
	}
	parts := make([]string, 0, len(r.Violations))
	for _, violation := range r.Violations {
		if violation.Severity == "error" {
			parts = append(parts, violation.Code+":"+violation.Object)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	return fmt.Errorf("topology audit failed: %s", strings.Join(parts, ", "))
}
