package topology

import (
	"fmt"
	"sort"
)

type Explanation struct {
	LinkID         string            `json:"link_id"`
	State          LinkState         `json:"state"`
	Summary        string            `json:"summary"`
	Facts          []string          `json:"facts"`
	Missing        []string          `json:"missing,omitempty"`
	Contradictions []string          `json:"contradictions,omitempty"`
	Sources        map[string]uint64 `json:"sources"`
}

func Explain(link Link) Explanation {
	explanation := Explanation{
		LinkID:  link.ID,
		State:   link.State,
		Sources: map[string]uint64{},
	}
	forward := false
	reverse := false
	for _, evidence := range link.Evidence {
		explanation.Sources[evidence.Source] = evidence.Sequence
		fact := fmt.Sprintf("%s observed %s -> %s until %s",
			evidence.Source,
			evidence.Local.Key(),
			evidence.Remote.Key(),
			evidence.Deadline.UTC().Format("2006-01-02T15:04:05.000000000Z"),
		)
		// Suppressed evidence is still explained; it is marked, not removed.
		if evidence.Suppressed {
			fact += " [suppressed by adjudication]"
		}
		explanation.Facts = append(explanation.Facts, fact)
		if evidence.Local.Key() == link.A.Key() && evidence.Remote.Key() == link.B.Key() {
			forward = true
		}
		if evidence.Local.Key() == link.B.Key() && evidence.Remote.Key() == link.A.Key() {
			reverse = true
		}
	}
	if !forward {
		explanation.Missing = append(explanation.Missing, "observation from endpoint A to B")
	}
	if !reverse {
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
		explanation.Summary = "both physical endpoints independently report each other"
	case SingleSided:
		explanation.Summary = "only one direction currently has live evidence"
	case Conflicted:
		explanation.Summary = "live evidence cannot be reduced to one unambiguous physical link"
	case Suppressed:
		explanation.Summary = "evidence retained but suppressed by a recorded human adjudication"
	default:
		explanation.Summary = "unknown link state"
	}
	if link.Adjudication != nil {
		explanation.Contradictions = append(explanation.Contradictions,
			fmt.Sprintf("adjudication %s by %s chose %s over %s",
				link.Adjudication.ID, link.Adjudication.Operator,
				link.Adjudication.WinnerSource, link.Adjudication.LoserSource))
		sort.Strings(explanation.Contradictions)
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
