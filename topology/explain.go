package topology

import (
	"fmt"
	"sort"
)

type Explanation struct {
	LinkID         string            `json:"link_id"`
	State          LinkState         `json:"state"`
	Pending        bool              `json:"pending,omitempty"`
	Superseded     bool              `json:"superseded,omitempty"`
	Summary        string            `json:"summary"`
	Facts          []string          `json:"facts"`
	Missing        []string          `json:"missing,omitempty"`
	Contradictions []string          `json:"contradictions,omitempty"`
	Sources        map[string]uint64 `json:"sources"`
}

func Explain(link Link) Explanation {
	explanation := Explanation{
		LinkID:     link.ID,
		State:      link.State,
		Pending:    link.Pending,
		Superseded: link.Superseded,
		Sources:    map[string]uint64{},
	}
	if link.Superseded {
		explanation.Missing = append(explanation.Missing, "reverse observation that would promote this claim to authority")
	}
	if link.Pending {
		explanation.Missing = append(explanation.Missing, "reverse observation from the port disputing this link")
	}
	for _, evidence := range link.Evidence {
		explanation.Sources[evidence.Source] = evidence.Sequence
		explanation.Facts = append(explanation.Facts,
			fmt.Sprintf("%s observed %s -> %s until %s",
				evidence.Source,
				evidence.Local.Key(),
				evidence.Remote.Key(),
				evidence.Deadline.UTC().Format("2006-01-02T15:04:05.000000000Z"),
			),
		)
	}
	if link.Superseded {
		explanation.Summary = "a bilateral claim owns this remote endpoint; this single-sided claim is retained but is not authoritative"
		explanation.Contradictions = append(explanation.Contradictions, link.Reasons...)
		sort.Strings(explanation.Facts)
		sort.Strings(explanation.Missing)
		sort.Strings(explanation.Contradictions)
		return explanation
	}
	hasForward := false
	hasReverse := false
	for _, evidence := range link.Evidence {
		if evidence.Local.Key() == link.A.Key() && evidence.Remote.Key() == link.B.Key() {
			hasForward = true
		}
		if evidence.Local.Key() == link.B.Key() && evidence.Remote.Key() == link.A.Key() {
			hasReverse = true
		}
	}
	if !hasForward {
		explanation.Missing = append(explanation.Missing, "observation from endpoint A to B")
	}
	if !hasReverse {
		explanation.Missing = append(explanation.Missing, "observation from endpoint B to A")
	}
	for _, reason := range link.Reasons {
		explanation.Contradictions = append(explanation.Contradictions, reason)
	}
	sort.Strings(explanation.Facts)
	sort.Strings(explanation.Missing)
	sort.Strings(explanation.Contradictions)
	switch link.State {
	case Bilateral:
		if link.Pending {
			explanation.Summary = "both physical endpoints report each other, but another local port claims the same remote endpoint; move pending reverse evidence"
		} else {
			explanation.Summary = "both physical endpoints independently report each other"
		}
	case SingleSided:
		explanation.Summary = "only one direction currently has live evidence"
	case Conflicted:
		explanation.Summary = "live evidence cannot be reduced to one unambiguous physical link"
	default:
		explanation.Summary = "unknown link state"
	}
	return explanation
}

func (v View) Explain(id string) (Explanation, bool) {
	link, ok := v.Link(id)
	if !ok {
		return Explanation{}, false
	}
	return Explain(link), true
}
