package topology

import (
	"fmt"
	"sort"
)

type Explanation struct {
	LinkID         string               `json:"link_id"`
	State          LinkState            `json:"state"`
	Basis          EvidenceBasis        `json:"basis"`
	Summary        string               `json:"summary"`
	Facts          []string             `json:"facts"`
	Missing        []string             `json:"missing,omitempty"`
	Contradictions []string             `json:"contradictions,omitempty"`
	Suppressed     []SuppressedEvidence `json:"suppressed_evidence,omitempty"`
	Sources        map[string]uint64    `json:"sources"`
}

func Explain(link Link, suppressed []SuppressedEvidence) Explanation {
	explanation := Explanation{
		LinkID:  link.ID,
		State:   link.State,
		Basis:   link.Basis,
		Sources: map[string]uint64{},
	}
	forward := false
	reverse := false
	primaryForward := false
	primaryReverse := false
	for _, evidence := range link.Evidence {
		explanation.Sources[evidence.Source] = evidence.Sequence
		explanation.Facts = append(explanation.Facts,
			fmt.Sprintf("%s (%s) observed %s -> %s until %s",
				evidence.Source,
				authorityLabel(evidence.Authority),
				evidence.Local.Key(),
				evidence.Remote.Key(),
				evidence.Deadline.UTC().Format("2006-01-02T15:04:05.000000000Z"),
			),
		)
		if evidence.Local.Key() == link.A.Key() && evidence.Remote.Key() == link.B.Key() {
			forward = true
			if evidence.Authority == AuthorityPrimary {
				primaryForward = true
			}
		}
		if evidence.Local.Key() == link.B.Key() && evidence.Remote.Key() == link.A.Key() {
			reverse = true
			if evidence.Authority == AuthorityPrimary {
				primaryReverse = true
			}
		}
	}
	if !forward {
		explanation.Missing = append(explanation.Missing, "observation from endpoint A to B")
	}
	if !reverse {
		explanation.Missing = append(explanation.Missing, "observation from endpoint B to A")
	}
	if link.Basis == BasisMirror && !primaryForward && !primaryReverse {
		explanation.Missing = append(explanation.Missing, "primary source for either direction")
	} else if link.Basis == BasisMixed && !(primaryForward && primaryReverse) {
		explanation.Missing = append(explanation.Missing, "primary source for one direction")
	}
	for _, evidence := range suppressed {
		explanation.Suppressed = append(explanation.Suppressed, evidence)
		explanation.Contradictions = append(explanation.Contradictions,
			fmt.Sprintf("%s mirror claim %s -> %s suppressed in favor of %s",
				evidence.Evidence.Source,
				evidence.Evidence.Local.Key(),
				evidence.Evidence.Remote.Key(),
				evidence.OverriddenBy,
			),
		)
	}
	for _, reason := range link.Reasons {
		explanation.Contradictions = append(explanation.Contradictions, reason)
	}
	sort.Strings(explanation.Facts)
	sort.Strings(explanation.Missing)
	sort.Strings(explanation.Contradictions)
	switch link.State {
	case Bilateral:
		explanation.Summary = "both physical endpoints independently report each other via primary sources"
	case PendingConfirmation:
		explanation.Summary = "evidence survives only from a read-only mirror; primary confirmation is pending"
	case SingleSided:
		explanation.Summary = "only one direction currently has live evidence"
	case Conflicted:
		explanation.Summary = "live evidence cannot be reduced to one unambiguous physical link"
	default:
		explanation.Summary = "unknown link state"
	}
	return explanation
}

func authorityLabel(a Authority) string {
	if a == AuthorityMirror {
		return "mirror"
	}
	return "primary"
}

func (v View) Explain(id string) (Explanation, bool) {
	link, ok := v.Link(id)
	if !ok {
		return Explanation{}, false
	}
	return Explain(link, v.SuppressedFor(link)), true
}

// SuppressedFor returns mirror evidence that concerns either endpoint of link.
func (v View) SuppressedFor(link Link) []SuppressedEvidence {
	var out []SuppressedEvidence
	for _, s := range v.Suppressed {
		if s.Evidence.Local.Key() == link.A.Key() ||
			s.Evidence.Local.Key() == link.B.Key() ||
			s.Evidence.Remote.Key() == link.A.Key() ||
			s.Evidence.Remote.Key() == link.B.Key() {
			out = append(out, s)
		}
	}
	return out
}
