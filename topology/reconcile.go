package topology

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"
	"wakeamp/neighbor"
)

type directed struct {
	local       Endpoint
	remote      Endpoint
	entry       neighbor.Entry
	aggregation string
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

func evidenceOf(d directed) Evidence {
	return Evidence{Source: d.entry.Key(), Local: d.local, Remote: d.remote, Sequence: d.entry.Observation.Sequence, ObservedAt: d.entry.Observation.ReceivedAt, Deadline: d.entry.Deadline, AggregationID: d.aggregation, FrameDigest: d.entry.Observation.FrameDigest}
}

// Reconcile is the online projection. It never mutates neighbor state, so a
// caller can bind the result to exactly one table generation.
func Reconcile(snapshot neighbor.Snapshot, inventory Inventory) View {
	return ReconcileWith(snapshot, inventory, nil)
}

// ReconcileWith is Reconcile with a staleness predicate: stale(remote, local)
// reports a local port that has already departed that remote endpoint. Such a
// claim is retained as evidence but always superseded, so a delayed refresh
// from an old location cannot dispute the link that replaced it.
func ReconcileWith(snapshot neighbor.Snapshot, inventory Inventory, stale func(remote, local string) bool) View {
	view := View{Generation: snapshot.Generation, At: snapshot.At}
	unknown := map[string]struct{}{}
	directions := []directed{}
	for _, entry := range snapshot.ActiveEntries() {
		o := entry.Observation
		agent, ok := inventory.Agent(o.Agent)
		if !ok {
			unknown[o.Agent] = struct{}{}
			continue
		}
		local := Endpoint{Chassis: agent.Chassis.Canonical(), Port: agent.CanonicalLocalPort(o.LocalPort), Agent: o.Agent}
		remote := Endpoint{Chassis: o.Chassis.Canonical(), Port: packetPort(o.Port.Value)}
		directions = append(directions, directed{local: local, remote: remote, entry: entry, aggregation: o.AggregationID})
	}
	for a := range unknown {
		view.UnknownAgents = append(view.UnknownAgents, a)
	}
	sort.Strings(view.UnknownAgents)
	byPair := map[string][]directed{}
	for _, d := range directions {
		id := endpointPairID(d.local, d.remote)
		byPair[id] = append(byPair[id], d)
	}
	for id, rows := range byPair {
		a, b := canonicalPair(rows[0].local, rows[0].remote)
		link := Link{ID: id, A: a, B: b, State: SingleSided, Confidence: 45, Generation: snapshot.Generation}
		reciprocal := false
		aggs := map[string]struct{}{}
		reasons := map[string]struct{}{}
		for _, row := range rows {
			link.Evidence = append(link.Evidence, evidenceOf(row))
			if row.aggregation != "" {
				aggs[row.aggregation] = struct{}{}
			}
			for _, other := range rows {
				if row.local.Key() == other.remote.Key() && row.remote.Key() == other.local.Key() {
					reciprocal = true
				}
			}
		}
		if reciprocal {
			link.State = Bilateral
			link.Confidence = 100
		} else {
			reasons["missing-reverse-observation"] = struct{}{}
		}
		if len(aggs) == 1 {
			for a := range aggs {
				link.AggregationID = a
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
	resolveClaims(view.Links, stale)
	SortLinks(view.Links)
	return view
}

func packetPort(value string) string { return strings.ToLower(strings.TrimSpace(value)) }

// resolveClaims decides which live claim is authoritative when one remote
// endpoint is claimed from more than one local port.
//
// The rule is deliberately conservative:
//   - Exactly one bilateral claim plus at most one single-sided claim: the
//     bilateral claim stays the physical authority. It is marked pending when
//     the single-sided claim is newer (a move may be starting) and stays final
//     when it is older (a completed move left the single-sided claim behind).
//     The single-sided claim is always superseded, never promoted or deleted.
//   - More than one bilateral claim, one bilateral plus several single-sided
//     claims, or conflicting aggregation identifiers, is a source conflict. No
//     claim is silently preferred.
//   - Several single-sided claims and no bilateral claim cannot be reduced to
//     one link; they are conflicted.
//
// The same rule keeps a delayed refresh from the old location from pulling a
// completed move back: the refresh is single-sided, and once its port is known
// to have departed it is superseded and cannot even mark the authority pending.
// (On its very first appearance before departure is recorded, the newer-timestamp
// rule still keeps the bilateral authority in place rather than flipping it.)
func resolveClaims(links []Link, stale func(remote, local string) bool) {
	type claim struct {
		index      int
		bilateral  bool
		conflicted bool
	}
	groups := map[string][]claim{}
	add := func(index int, remote string) {
		for _, existing := range groups[remote] {
			if existing.index == index {
				return
			}
		}
		groups[remote] = append(groups[remote], claim{index: index, bilateral: links[index].State == Bilateral, conflicted: links[index].State == Conflicted})
	}
	for i := range links {
		for _, evidence := range links[i].Evidence {
			add(i, evidence.Remote.Key())
		}
	}
	for _, claims := range groups {
		if len(claims) < 2 {
			continue
		}
		var bilateral, single []int
		for _, c := range claims {
			switch {
			case c.bilateral:
				bilateral = append(bilateral, c.index)
			case c.conflicted:
				// Aggregation or endpoint conflicts already carry their own
				// explanation; leave them untouched.
			default:
				single = append(single, c.index)
			}
		}
		switch {
		case len(bilateral) == 1 && len(single) <= 1:
			// Exactly one bilateral authority and at most one single-sided
			// challenger. The authority is retained; the challenger never
			// becomes bilateral on its own. Whether the authority is pending
			// (provisional) or final depends on which claim carries the newer
			// evidence:
			//   - A challenger newer than the authority means a move is
			//     starting: keep the old bilateral link but mark it pending
			//     while reverse evidence is awaited.
			//   - The authority newer than the challenger means the authority
			//     just completed a move and the single-sided claim is leftover
			//     evidence of the old location: the move stays final and the
			//     challenger is superseded.
			authority := &links[bilateral[0]]
			if len(single) == 1 {
				challenger := &links[single[0]]
				fresh := linkLatest(*challenger).After(linkLatest(*authority))
				if stale != nil {
					if local, ok := linkLocalKey(*challenger); ok && stale(challengerEvidenceRemote(*challenger), local) {
						// The challenger's port already departed this remote
						// endpoint. Its newer timestamp is a delayed refresh,
						// not a new move, so the authority stays final.
						fresh = false
					}
				}
				if fresh {
					markPending(authority)
				}
				markSuperseded(challenger)
			}
		case len(bilateral) == 1:
			// One bilateral authority but several single-sided claimants.
			// Choosing one as the pending destination would silently discard
			// the others, so they are conflicted instead.
			conflictLink(&links[bilateral[0]])
			for _, index := range single {
				conflictLink(&links[index])
			}
		case len(bilateral) > 1:
			for _, index := range bilateral {
				conflictLink(&links[index])
			}
			for _, index := range single {
				markSuperseded(&links[index])
			}
		case len(single) > 1:
			for _, index := range single {
				conflictLink(&links[index])
			}
		}
	}
}

func addReason(link *Link, reason string) {
	link.Reasons = append(link.Reasons, reason)
	sort.Strings(link.Reasons)
}

// linkLatest returns the newest evidence time a link carries. Freshness is the
// only signal available at reconcile time to tell a claim that just started a
// move from a leftover claim at a departed location.
func linkLatest(link Link) time.Time {
	var latest time.Time
	for _, evidence := range link.Evidence {
		if evidence.ObservedAt.After(latest) {
			latest = evidence.ObservedAt
		}
	}
	return latest
}

// challengerEvidenceRemote returns the remote key a single-sided link names.
// A single-sided link carries one direction only, so its first evidence names
// both the local and remote endpoint.
func challengerEvidenceRemote(link Link) string {
	if len(link.Evidence) == 0 {
		return ""
	}
	return link.Evidence[0].Remote.Key()
}

// linkLocalKey returns the local endpoint key of a single-sided link.
func linkLocalKey(link Link) (string, bool) {
	if len(link.Evidence) == 0 {
		return "", false
	}
	return link.Evidence[0].Local.Key(), true
}

func markPending(link *Link) {
	if !link.Pending {
		link.Pending = true
		addReason(link, "awaiting-reverse-observation")
	}
}

func markSuperseded(link *Link) {
	link.Superseded = true
	link.State = SingleSided
	link.Pending = false
	if link.Confidence > 45 {
		link.Confidence = 45
	}
	addReason(link, "missing-reverse-observation")
	addReason(link, "superseded-by-bilateral-claim")
}

func conflictLink(link *Link) {
	link.State = Conflicted
	link.Pending = false
	link.Superseded = false
	if link.Confidence > 20 {
		link.Confidence = 20
	}
	addReason(link, "endpoint-observed-from-multiple-ports")
}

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
		if l.State == Bilateral && len(l.Evidence) < 2 {
			return fmt.Errorf("bilateral link lacks two observations")
		}
		if l.Pending && l.State != Bilateral {
			return fmt.Errorf("pending link %s is not bilateral", l.ID)
		}
		if l.Superseded && l.State == Bilateral {
			return fmt.Errorf("superseded link %s is still bilateral", l.ID)
		}
	}
	return nil
}

type LinkChange struct {
	Kind   string `json:"kind"`
	Before *Link  `json:"before,omitempty"`
	After  *Link  `json:"after,omitempty"`
}

// ReasonsDiffer reports whether two links carry a different explanation, so a
// Diff surfaces a pending or superseded transition even when the state string
// is unchanged.
func (l Link) ReasonsDiffer(other Link) bool {
	if len(l.Reasons) != len(other.Reasons) {
		return true
	}
	for i := range l.Reasons {
		if l.Reasons[i] != other.Reasons[i] {
			return true
		}
	}
	return false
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
		case a.State != b.State || a.Confidence != b.Confidence || a.AggregationID != b.AggregationID || len(a.Evidence) != len(b.Evidence) ||
			a.Pending != b.Pending || a.Superseded != b.Superseded || a.ReasonsDiffer(b):
			aa, bb := a, b
			out = append(out, LinkChange{Kind: "changed", Before: &aa, After: &bb})
		}
	}
	return out
}
