package topology

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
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

// directedOf classifies one observation into a directed edge. The second
// return value is false when the agent is outside the inventory, in which
// case the observation contributes to View.UnknownAgents instead.
func directedOf(entry neighbor.Entry, inventory Inventory) (directed, bool) {
	o := entry.Observation
	agent, ok := inventory.Agent(o.Agent)
	if !ok {
		return directed{}, false
	}
	local := Endpoint{Chassis: agent.Chassis.Canonical(), Port: agent.CanonicalLocalPort(o.LocalPort), Agent: o.Agent}
	remote := Endpoint{Chassis: o.Chassis.Canonical(), Port: packetPort(o.Port.Value)}
	return directed{local: local, remote: remote, entry: entry, aggregation: o.AggregationID}, true
}

func evidenceOf(d directed) Evidence {
	return Evidence{Source: d.entry.Key(), Local: d.local, Remote: d.remote, Sequence: d.entry.Observation.Sequence, ObservedAt: d.entry.Observation.ReceivedAt, Deadline: d.entry.Deadline, AggregationID: d.aggregation, FrameDigest: d.entry.Observation.FrameDigest}
}

// deriveLink reduces the directed edges of one endpoint pair into a link.
// incomingCount reports how many distinct local endpoints observe an endpoint
// key. It is shared by Reconcile and Reconciler so both derive links the same
// way for the same edges. The canonical endpoints come from the edge with the
// smallest source key, which is what Reconcile's snapshot ordering presents
// first; the choice is therefore independent of row order.
func deriveLink(id string, rows []directed, incomingCount func(string) int, generation uint64) Link {
	first := rows[0]
	for _, row := range rows[1:] {
		if row.entry.Key() < first.entry.Key() {
			first = row
		}
	}
	a, b := canonicalPair(first.local, first.remote)
	link := Link{ID: id, A: a, B: b, State: SingleSided, Confidence: 45, Generation: generation}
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
	if incomingCount(a.Key()) > 1 || incomingCount(b.Key()) > 1 {
		link.State = Conflicted
		link.Confidence = 20
		reasons["endpoint-observed-from-multiple-ports"] = struct{}{}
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
	return link
}

// Reconcile is the online projection. It never mutates neighbor state, so a
// caller can bind the result to exactly one table generation.
func Reconcile(snapshot neighbor.Snapshot, inventory Inventory) View {
	view := View{Generation: snapshot.Generation, At: snapshot.At}
	unknown := map[string]struct{}{}
	byPair := map[string][]directed{}
	incoming := map[string]map[string]struct{}{}
	for _, entry := range snapshot.ActiveEntries() {
		d, ok := directedOf(entry, inventory)
		if !ok {
			unknown[entry.Observation.Agent] = struct{}{}
			continue
		}
		id := endpointPairID(d.local, d.remote)
		byPair[id] = append(byPair[id], d)
		if incoming[d.remote.Key()] == nil {
			incoming[d.remote.Key()] = map[string]struct{}{}
		}
		incoming[d.remote.Key()][d.local.Key()] = struct{}{}
	}
	for a := range unknown {
		view.UnknownAgents = append(view.UnknownAgents, a)
	}
	sort.Strings(view.UnknownAgents)
	incomingCount := func(key string) int { return len(incoming[key]) }
	for id, rows := range byPair {
		view.Links = append(view.Links, deriveLink(id, rows, incomingCount, snapshot.Generation))
	}
	SortLinks(view.Links)
	return view
}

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
		if l.State == Bilateral && len(l.Evidence) < 2 {
			return fmt.Errorf("bilateral link lacks two observations")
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
		case a.State != b.State || a.Confidence != b.Confidence || a.AggregationID != b.AggregationID || len(a.Evidence) != len(b.Evidence):
			aa, bb := a, b
			out = append(out, LinkChange{Kind: "changed", Before: &aa, After: &bb})
		}
	}
	return out
}
