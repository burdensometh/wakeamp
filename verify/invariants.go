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

func Audit(snapshot neighbor.Snapshot, view topology.View, inventory topology.Inventory, adjudications []topology.Adjudication) Report {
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
			if !entry.ActiveAt(snapshot.At) {
				report.add("evidence-not-active", link.ID, evidence.Source, "error")
			}
			if evidence.Sequence != entry.Observation.Sequence {
				report.add("evidence-sequence-mismatch", link.ID, evidence.Source, "error")
			}
			// Suppressed evidence is retained, never deleted: it must still
			// name a live entry, and only a recorded adjudication may mark it.
			if evidence.Suppressed {
				if link.Adjudication == nil {
					report.add("suppressed-without-adjudication", link.ID, evidence.Source, "error")
				}
				if link.State != topology.Suppressed {
					report.add("suppressed-evidence-on-non-suppressed-link", link.ID, evidence.Source, "error")
				}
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
		if link.State == topology.Suppressed {
			report.Checks++
			if link.Adjudication == nil {
				report.add("suppressed-link-unadjudicated", link.ID, "state=suppressed but no adjudication", "error")
			}
		}
	}

	// Every recorded ruling must appear in the view's derived statuses, and an
	// active ruling must resolve to exactly one winner and one suppressed link.
	statuses := topology.EvaluateAdjudicationsForAudit(adjudications, snapshot, inventory)
	reported := map[string]topology.AdjudicationStatus{}
	for _, status := range view.Adjudications {
		reported[status.Adjudication.ID] = status
	}
	for _, ruling := range adjudications {
		report.Checks++
		status, ok := reported[ruling.ID]
		if !ok {
			report.add("adjudication-not-projected", ruling.ID, ruling.Remote.Key(), "error")
			continue
		}
		expected := statuses[ruling.ID]
		if status.State != expected.State {
			report.add("adjudication-state-mismatch", ruling.ID,
				fmt.Sprintf("view=%s derived=%s", status.State, expected.State), "error")
		}
		if status.State == topology.AdjudicationActive {
			winnerLinks, suppressedLinks := 0, 0
			for _, link := range view.Links {
				if link.Adjudication == nil || link.Adjudication.ID != ruling.ID {
					continue
				}
				if link.State == topology.Suppressed {
					suppressedLinks++
				} else {
					winnerLinks++
				}
			}
			if winnerLinks != 1 {
				report.add("adjudication-winner-count", ruling.ID, fmt.Sprintf("winner links=%d", winnerLinks), "error")
			}
			if suppressedLinks != 1 {
				report.add("adjudication-suppressed-count", ruling.ID, fmt.Sprintf("suppressed links=%d", suppressedLinks), "error")
			}
		}
	}

	reference := ColdReconcile(snapshot, inventory, adjudications)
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
