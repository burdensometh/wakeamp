package neighbor

import (
	"fmt"
	"sort"
	"time"
)

type TimelineItem struct {
	Generation uint64    `json:"generation"`
	Kind       string    `json:"kind"`
	Status     Status    `json:"status"`
	Sequence   uint64    `json:"sequence"`
	Remote     string    `json:"remote"`
	At         time.Time `json:"at"`
	Deadline   time.Time `json:"deadline"`
	Reason     string    `json:"reason,omitempty"`
}

func itemFromChange(change Change) (TimelineItem, bool) {
	var entry *Entry
	if change.After != nil {
		entry = change.After
	} else if change.Before != nil {
		entry = change.Before
	}
	if entry == nil {
		return TimelineItem{}, false
	}
	return TimelineItem{
		Generation: change.Generation,
		Kind:       change.Kind,
		Status:     entry.Status,
		Sequence:   entry.Observation.Sequence,
		Remote:     entry.Observation.RemoteKey(),
		At:         entry.UpdatedAt,
		Deadline:   entry.Deadline,
		Reason:     entry.WithdrawalReason,
	}, true
}

func (t *Table) Timeline(key string, after uint64) []TimelineItem {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var out []TimelineItem
	for _, change := range t.changes {
		if change.Key != key || change.Generation <= after {
			continue
		}
		if item, ok := itemFromChange(change); ok {
			out = append(out, item)
		}
	}
	return out
}

type TransitionViolation struct {
	Generation uint64 `json:"generation"`
	Key        string `json:"key"`
	Message    string `json:"message"`
}

func AuditChanges(changes []Change) []TransitionViolation {
	ordered := append([]Change(nil), changes...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].Generation < ordered[j].Generation
	})
	latest := map[string]Entry{}
	var violations []TransitionViolation
	var previousGeneration uint64
	for _, change := range ordered {
		if change.Generation <= previousGeneration {
			violations = append(violations, TransitionViolation{
				Generation: change.Generation,
				Key:        change.Key,
				Message:    "generation did not increase",
			})
		}
		previousGeneration = change.Generation
		if old, ok := latest[change.Key]; ok && change.After != nil {
			if change.After.Observation.Sequence < old.Observation.Sequence {
				violations = append(violations, TransitionViolation{
					Generation: change.Generation,
					Key:        change.Key,
					Message:    "sequence moved backwards",
				})
			}
			if old.Status == Withdrawn &&
				change.After.Status == Active &&
				change.After.Observation.Sequence == old.Observation.Sequence {
				violations = append(violations, TransitionViolation{
					Generation: change.Generation,
					Key:        change.Key,
					Message:    "same sequence revived an explicit withdrawal",
				})
			}
		}
		if change.Before != nil {
			if old, ok := latest[change.Key]; ok && old.Generation != change.Before.Generation {
				violations = append(violations, TransitionViolation{
					Generation: change.Generation,
					Key:        change.Key,
					Message: fmt.Sprintf("before generation %d does not match prior %d",
						change.Before.Generation, old.Generation),
				})
			}
		}
		if change.After != nil {
			latest[change.Key] = *change.After
		} else {
			delete(latest, change.Key)
		}
	}
	return violations
}
