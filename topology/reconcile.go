package topology

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

type direction struct {
	local     Endpoint
	remote    Endpoint
	entry     neighbor.Entry
	authority Authority
}

type suppression struct {
	entry      neighbor.Entry
	local      Endpoint
	remote     Endpoint
	overridden string
}

func endpointPairID(a, b Endpoint) string {
	left, right := a.Key(), b.Key()
	if left > right {
		left, right = right, left
	}
	d := sha256.Sum256([]byte(left + "\x00" + right))
	return "lnk-" + hex.EncodeToString(d[:8])
}

func canonicalPair(a, b Endpoint) (Endpoint, Endpoint) {
	if a.Key() <= b.Key() {
		return a, b
	}
	return b, a
}

func evidenceOf(d direction) Evidence {
	return Evidence{
		Source:        d.entry.Key(),
		Authority:     d.authority,
		Local:         d.local,
		Remote:        d.remote,
		Sequence:      d.entry.Observation.Sequence,
		ObservedAt:    d.entry.Observation.ReceivedAt,
		Deadline:      d.entry.Deadline,
		AggregationID: d.entry.Observation.AggregationID,
		FrameDigest:   d.entry.Observation.FrameDigest,
	}
}

func basisFor(primary, mirror bool) EvidenceBasis {
	switch {
	case primary && mirror:
		return BasisMixed
	case primary:
		return BasisPrimary
	default:
		return BasisMirror
	}
}

// disagreed reports whether a mirror claim conflicts with a live primary set.
// A mirror is suppressed only when the primary set exists and does not contain
// the claim; an empty set leaves the mirror free to add evidence.
func disagreed(primarySet map[string]string, claim string) (string, bool) {
	if len(primarySet) == 0 {
		return "", false
	}
	if _, ok := primarySet[claim]; ok {
		return "", false
	}
	winner := ""
	for _, source := range primarySet {
		if winner == "" || source < winner {
			winner = source
		}
	}
	return winner, true
}

// resolveDirections walks live observations and resolves each source to a
// physical local endpoint. Primary claims are collected first so mirror claims
// that contradict a live primary port assignment can be suppressed instead of
// silently competing with it.
func resolveDirections(snapshot neighbor.Snapshot, inventory Inventory) ([]direction, []suppression, []string) {
	unknown := map[string]struct{}{}
	type resolved struct {
		entry     neighbor.Entry
		local     Endpoint
		remote    Endpoint
		authority Authority
	}
	var rows []resolved
	primaryRemotes := map[string]map[string]string{} // local endpoint -> remote key -> winning source
	primaryLocals := map[string]map[string]string{}  // remote key -> local endpoint -> winning source
	for _, entry := range snapshot.ActiveEntries() {
		o := entry.Observation
		agent, ok := inventory.Agent(o.Agent)
		if !ok {
			unknown[o.Agent] = struct{}{}
			continue
		}
		local := Endpoint{Chassis: agent.Chassis.Canonical(), Port: agent.CanonicalLocalPort(o.LocalPort), Agent: o.Agent}
		remote := Endpoint{Chassis: o.Chassis.Canonical(), Port: packetPort(o.Port.Value)}
		authority := agent.SourceAuthority()
		// The inventory is the declaration of record. An observation may carry
		// an authority tag too; use it only when the inventory does not declare
		// one explicitly.
		if agent.Authority == "" && o.Authority.Normalized() == packet.AuthorityMirror {
			authority = AuthorityMirror
		}
		rows = append(rows, resolved{entry: entry, local: local, remote: remote, authority: authority})
		if authority == AuthorityPrimary {
			if primaryRemotes[local.Key()] == nil {
				primaryRemotes[local.Key()] = map[string]string{}
			}
			if existing, ok := primaryRemotes[local.Key()][remote.Key()]; !ok || entry.Key() < existing {
				primaryRemotes[local.Key()][remote.Key()] = entry.Key()
			}
			if primaryLocals[remote.Key()] == nil {
				primaryLocals[remote.Key()] = map[string]string{}
			}
			if existing, ok := primaryLocals[remote.Key()][local.Key()]; !ok || entry.Key() < existing {
				primaryLocals[remote.Key()][local.Key()] = entry.Key()
			}
		}
	}
	kept := make([]direction, 0, len(rows))
	var suppressed []suppression
	for _, row := range rows {
		if row.authority == AuthorityMirror {
			if winner, ok := disagreed(primaryRemotes[row.local.Key()], row.remote.Key()); ok {
				suppressed = append(suppressed, suppression{entry: row.entry, local: row.local, remote: row.remote, overridden: winner})
				continue
			}
			// A mirror also may not re-home a remote endpoint that a primary
			// source already attributes to a different local port.
			if winner, ok := disagreed(primaryLocals[row.remote.Key()], row.local.Key()); ok {
				suppressed = append(suppressed, suppression{entry: row.entry, local: row.local, remote: row.remote, overridden: winner})
				continue
			}
		}
		kept = append(kept, direction{local: row.local, remote: row.remote, entry: row.entry, authority: row.authority})
	}
	agents := make([]string, 0, len(unknown))
	for a := range unknown {
		agents = append(agents, a)
	}
	sort.Strings(agents)
	return kept, suppressed, agents
}

// Reconcile is the online projection. It never mutates neighbor state, so a
// caller can bind the result to exactly one table generation.
func Reconcile(snapshot neighbor.Snapshot, inventory Inventory) View {
	view := View{Generation: snapshot.Generation, At: snapshot.At}
	directions, suppressed, unknownAgents := resolveDirections(snapshot, inventory)
	view.UnknownAgents = unknownAgents
	for _, s := range suppressed {
		view.Suppressed = append(view.Suppressed, SuppressedEvidence{
			Evidence: Evidence{
				Source:        s.entry.Key(),
				Authority:     AuthorityMirror,
				Local:         s.local,
				Remote:        s.remote,
				Sequence:      s.entry.Observation.Sequence,
				ObservedAt:    s.entry.Observation.ReceivedAt,
				Deadline:      s.entry.Deadline,
				AggregationID: s.entry.Observation.AggregationID,
				FrameDigest:   s.entry.Observation.FrameDigest,
			},
			Reason:       "mirror-cannot-override-primary-port-attribution",
			OverriddenBy: s.overridden,
		})
	}
	sort.Slice(view.Suppressed, func(i, j int) bool {
		return view.Suppressed[i].Evidence.Source < view.Suppressed[j].Evidence.Source
	})

	byPair := map[string][]direction{}
	incoming := map[string]map[string]struct{}{}
	for _, d := range directions {
		id := endpointPairID(d.local, d.remote)
		byPair[id] = append(byPair[id], d)
		if incoming[d.remote.Key()] == nil {
			incoming[d.remote.Key()] = map[string]struct{}{}
		}
		incoming[d.remote.Key()][d.local.Key()] = struct{}{}
	}
	for id, rows := range byPair {
		a, b := canonicalPair(rows[0].local, rows[0].remote)
		link := Link{ID: id, A: a, B: b, State: SingleSided, Confidence: 45, Generation: snapshot.Generation}
		reciprocal := false
		aggs := map[string]struct{}{}
		reasons := map[string]struct{}{}
		primaryForward := false
		primaryReverse := false
		mirrorUsed := false
		primaryUsed := false
		for _, row := range rows {
			link.Evidence = append(link.Evidence, evidenceOf(row))
			if row.authority == AuthorityMirror {
				mirrorUsed = true
			} else {
				primaryUsed = true
			}
			if row.aggregationID() != "" {
				aggs[row.entry.Observation.AggregationID] = struct{}{}
			}
			if row.local.Key() == a.Key() && row.remote.Key() == b.Key() {
				if row.authority == AuthorityPrimary {
					primaryForward = true
				}
			}
			if row.local.Key() == b.Key() && row.remote.Key() == a.Key() {
				if row.authority == AuthorityPrimary {
					primaryReverse = true
				}
			}
			for _, other := range rows {
				if row.local.Key() == other.remote.Key() && row.remote.Key() == other.local.Key() {
					reciprocal = true
				}
			}
		}
		link.Basis = basisFor(primaryUsed, mirrorUsed)
		switch {
		case reciprocal && primaryForward && primaryReverse:
			link.State = Bilateral
			link.Confidence = 100
		case reciprocal:
			link.State = PendingConfirmation
			link.Confidence = 60
			reasons["awaiting-primary-confirmation"] = struct{}{}
		case !primaryUsed:
			link.State = PendingConfirmation
			link.Confidence = 35
			reasons["mirror-only-evidence"] = struct{}{}
		default:
			reasons["missing-reverse-observation"] = struct{}{}
		}
		if len(incoming[a.Key()]) > 1 || len(incoming[b.Key()]) > 1 {
			link.State = Conflicted
			link.Confidence = 20
			reasons["endpoint-observed-from-multiple-ports"] = struct{}{}
		}
		if len(aggs) == 1 {
			for ag := range aggs {
				link.AggregationID = ag
			}
		} else if len(aggs) > 1 {
			link.State = Conflicted
			link.Confidence = 15
			reasons["aggregation-id-mismatch"] = struct{}{}
		}
		for r := range reasons {
			link.Reasons = append(link.Reasons, r)
		}
		sort.Strings(link.Reasons)
		sort.Slice(link.Evidence, func(i, j int) bool { return link.Evidence[i].Source < link.Evidence[j].Source })
		view.Links = append(view.Links, link)
	}
	SortLinks(view.Links)
	return view
}

func (d direction) aggregationID() string { return d.entry.Observation.AggregationID }

func packetPort(value string) string { return strings.ToLower(strings.TrimSpace(value)) }

func (v View) Link(id string) (Link, bool) {
	i := sort.Search(len(v.Links), func(i int) bool { return v.Links[i].ID >= id })
	if i < len(v.Links) && v.Links[i].ID == id {
		return v.Links[i], true
	}
	return Link{}, false
}

func (v View) Validate() error {
	seen := map[string]struct{}{}
	for _, l := range v.Links {
		if l.ID == "" || l.A.Key() == l.B.Key() {
			return fmt.Errorf("invalid link endpoints")
		}
		if _, ok := seen[l.ID]; ok {
			return fmt.Errorf("duplicate link %s", l.ID)
		}
		seen[l.ID] = struct{}{}
		if len(l.Evidence) == 0 {
			return fmt.Errorf("link %s has no evidence", l.ID)
		}
		primary, mirror := false, false
		for _, evidence := range l.Evidence {
			switch evidence.Authority {
			case AuthorityPrimary:
				primary = true
			case AuthorityMirror:
				mirror = true
			default:
				return fmt.Errorf("link %s has evidence with unknown authority %q", l.ID, evidence.Authority)
			}
		}
		if got := basisFor(primary, mirror); l.Basis != got {
			return fmt.Errorf("link %s basis %q does not match evidence %q", l.ID, l.Basis, got)
		}
		if l.State == Bilateral && len(l.Evidence) < 2 {
			return fmt.Errorf("bilateral link lacks two observations")
		}
		if l.State == PendingConfirmation && !mirror {
			return fmt.Errorf("pending link %s lacks mirror evidence", l.ID)
		}
	}
	return nil
}

type LinkChange struct {
	Kind   string `json:"kind"`
	Before *Link  `json:"before,omitempty"`
	After  *Link  `json:"after,omitempty"`
}

func Diff(before, after View) []LinkChange {
	old := map[string]Link{}
	next := map[string]Link{}
	for _, l := range before.Links {
		old[l.ID] = l
	}
	for _, l := range after.Links {
		next[l.ID] = l
	}
	ids := map[string]struct{}{}
	for id := range old {
		ids[id] = struct{}{}
	}
	for id := range next {
		ids[id] = struct{}{}
	}
	keys := make([]string, 0, len(ids))
	for id := range ids {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	out := []LinkChange{}
	for _, id := range keys {
		a, aok := old[id]
		b, bok := next[id]
		switch {
		case !aok:
			bb := b
			out = append(out, LinkChange{Kind: "added", After: &bb})
		case !bok:
			aa := a
			out = append(out, LinkChange{Kind: "removed", Before: &aa})
		case a.State != b.State || a.Confidence != b.Confidence || a.Basis != b.Basis || a.AggregationID != b.AggregationID || len(a.Evidence) != len(b.Evidence):
			aa, bb := a, b
			out = append(out, LinkChange{Kind: "changed", Before: &aa, After: &bb})
		}
	}
	return out
}
