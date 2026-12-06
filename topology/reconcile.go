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
	local  Endpoint
	remote Endpoint
	// rawLocal and rawRemote keep the un-rotated identities observed in the
	// frames. Link endpoints are projected onto physical chassis identities while
	// evidence remains faithful to what was actually reported.
	rawLocal    Endpoint
	rawRemote   Endpoint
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
	// Physical projections are always attached so explain and audit reason in
	// the link's endpoint namespace even when only one side is rotated. The raw
	// Local/Remote fields remain the source-of-record observation.
	localPhysical := d.local
	remotePhysical := d.remote
	return Evidence{
		Source:         d.entry.Key(),
		Local:          d.rawLocal,
		Remote:         d.rawRemote,
		Sequence:       d.entry.Observation.Sequence,
		ObservedAt:     d.entry.Observation.ReceivedAt,
		Deadline:       d.entry.Deadline,
		AggregationID:  d.aggregation,
		FrameDigest:    d.entry.Observation.FrameDigest,
		LocalPhysical:  &localPhysical,
		RemotePhysical: &remotePhysical,
	}
}

// Reconcile is the online projection. It never mutates neighbor state, so a
// caller can bind the result to exactly one table generation. Chassis alias
// rotations are resolved against this snapshot's generation: declarations that
// take effect later are not applied, which keeps historical views stable across
// restarts.
func Reconcile(snapshot neighbor.Snapshot, inventory Inventory) View {
	view := View{Generation: snapshot.Generation, At: snapshot.At}
	resolver := newChassisResolver(inventory, snapshot.Generation)
	unknown := map[string]struct{}{}
	directions := []directed{}
	for _, entry := range snapshot.ActiveEntries() {
		o := entry.Observation
		agent, ok := inventory.Agent(o.Agent)
		if !ok {
			unknown[o.Agent] = struct{}{}
			continue
		}
		rawLocal := Endpoint{Chassis: agent.Chassis.Canonical(), Port: agent.CanonicalLocalPort(o.LocalPort), Agent: o.Agent}
		rawRemote := Endpoint{Chassis: o.Chassis.Canonical(), Port: packetPort(o.Port.Value)}
		// Project both endpoints onto the physical chassis identities in force at
		// this generation. The agent label stays on the local endpoint.
		local := Endpoint{Chassis: resolver.resolve(agent.Chassis), Port: rawLocal.Port, Agent: o.Agent}
		remote := Endpoint{Chassis: resolver.resolve(o.Chassis), Port: rawRemote.Port}
		directions = append(directions, directed{local: local, remote: remote, rawLocal: rawLocal, rawRemote: rawRemote, entry: entry, aggregation: o.AggregationID})
	}
	for a := range unknown {
		view.UnknownAgents = append(view.UnknownAgents, a)
	}
	sort.Strings(view.UnknownAgents)
	byPair := map[string][]directed{}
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
		aliasSplitBrain := false
		for _, row := range rows {
			link.Evidence = append(link.Evidence, evidenceOf(row))
			if row.aggregation != "" {
				aggs[row.aggregation] = struct{}{}
			}
			// A raw chassis label that the inventory currently maps to more than
			// one physical chassis means one old identity points at two live
			// devices; that must surface as a conflict, not a silent merge.
			if targets, conflicted := resolver.splitBrain(row.rawRemote.Chassis); conflicted && len(targets) > 1 {
				aliasSplitBrain = true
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
		if len(incoming[a.Key()]) > 1 || len(incoming[b.Key()]) > 1 {
			link.State = Conflicted
			link.Confidence = 20
			reasons["endpoint-observed-from-multiple-ports"] = struct{}{}
		}
		if aliasSplitBrain {
			link.State = Conflicted
			link.Confidence = 15
			reasons[reasonChassisAliasConflict] = struct{}{}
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
