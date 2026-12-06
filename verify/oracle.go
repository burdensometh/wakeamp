package verify

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"wakeamp/neighbor"
	"wakeamp/topology"
)

// ColdReconcile deliberately does not call topology.Reconcile. It is slower
// and straightforward, which makes it suitable as an independent reference. It
// applies the same generation-gated chassis alias rotations through the shared
// resolver type rather than re-deriving the mapping rules itself.
func ColdReconcile(s neighbor.Snapshot, inventory topology.Inventory) topology.View {
	type arc struct {
		local, remote       topology.Endpoint
		rawLocal, rawRemote topology.Endpoint
		entry               neighbor.Entry
	}
	resolver := topology.NewChassisResolver(inventory, s.Generation)
	arcs := []arc{}
	unknown := map[string]struct{}{}
	for _, e := range s.Entries {
		if !e.ActiveAt(s.At) {
			continue
		}
		a, ok := inventory.Agent(e.Observation.Agent)
		if !ok {
			unknown[e.Observation.Agent] = struct{}{}
			continue
		}
		rawLocal := topology.Endpoint{Chassis: a.Chassis.Canonical(), Port: a.CanonicalLocalPort(e.Observation.LocalPort), Agent: e.Observation.Agent}
		rawRemote := topology.Endpoint{Chassis: e.Observation.Chassis.Canonical(), Port: strings.ToLower(strings.TrimSpace(e.Observation.Port.Value))}
		local := topology.Endpoint{Chassis: resolver.Resolve(a.Chassis), Port: rawLocal.Port, Agent: e.Observation.Agent}
		remote := topology.Endpoint{Chassis: resolver.Resolve(e.Observation.Chassis), Port: rawRemote.Port}
		arcs = append(arcs, arc{local: local, remote: remote, rawLocal: rawLocal, rawRemote: rawRemote, entry: e})
	}
	view := topology.View{Generation: s.Generation, At: s.At}
	for a := range unknown {
		view.UnknownAgents = append(view.UnknownAgents, a)
	}
	sort.Strings(view.UnknownAgents)
	used := make([]bool, len(arcs))
	incoming := func(key string) int {
		seen := map[string]struct{}{}
		for _, a := range arcs {
			if a.remote.Key() == key {
				seen[a.local.Key()] = struct{}{}
			}
		}
		return len(seen)
	}
	for i, a := range arcs {
		if used[i] {
			continue
		}
		group := []arc{a}
		used[i] = true
		for j := i + 1; j < len(arcs); j++ {
			b := arcs[j]
			if pairEqual(a.local, a.remote, b.local, b.remote) {
				group = append(group, b)
				used[j] = true
			}
		}
		left, right := a.local, a.remote
		if left.Key() > right.Key() {
			left, right = right, left
		}
		sum := sha256.Sum256([]byte(left.Key() + "\x00" + right.Key()))
		link := topology.Link{ID: "lnk-" + hex.EncodeToString(sum[:8]), A: left, B: right, State: topology.SingleSided, Confidence: 45, Generation: s.Generation}
		reverse := false
		aggs := map[string]struct{}{}
		aliasSplitBrain := false
		for _, g := range group {
			if g.local.Key() == a.remote.Key() && g.remote.Key() == a.local.Key() {
				reverse = true
			}
			if g.entry.Observation.AggregationID != "" {
				aggs[g.entry.Observation.AggregationID] = struct{}{}
			}
			if targets, conflicted := resolver.SplitBrain(g.rawRemote.Chassis); conflicted && len(targets) > 1 {
				aliasSplitBrain = true
			}
			// Evidence keeps the raw observed identities; the physical projection
			// is always attached so explain/audit use the link endpoint namespace.
			localPhysical := g.local
			remotePhysical := g.remote
			ev := topology.Evidence{Source: g.entry.Key(), Local: g.rawLocal, Remote: g.rawRemote, Sequence: g.entry.Observation.Sequence, ObservedAt: g.entry.Observation.ReceivedAt, Deadline: g.entry.Deadline, AggregationID: g.entry.Observation.AggregationID, FrameDigest: g.entry.Observation.FrameDigest, LocalPhysical: &localPhysical, RemotePhysical: &remotePhysical}
			link.Evidence = append(link.Evidence, ev)
		}
		if reverse {
			link.State = topology.Bilateral
			link.Confidence = 100
		} else {
			link.Reasons = append(link.Reasons, "missing-reverse-observation")
		}
		if incoming(left.Key()) > 1 || incoming(right.Key()) > 1 {
			link.State = topology.Conflicted
			link.Confidence = 20
			link.Reasons = append(link.Reasons, "endpoint-observed-from-multiple-ports")
		}
		if aliasSplitBrain {
			link.State = topology.Conflicted
			link.Confidence = 15
			link.Reasons = append(link.Reasons, topology.ReasonChassisAliasConflict)
		}
		if len(aggs) == 1 {
			for x := range aggs {
				link.AggregationID = x
			}
		} else if len(aggs) > 1 {
			link.State = topology.Conflicted
			link.Confidence = 15
			link.Reasons = append(link.Reasons, "aggregation-id-mismatch")
		}
		sort.Strings(link.Reasons)
		sort.Slice(link.Evidence, func(i, j int) bool { return link.Evidence[i].Source < link.Evidence[j].Source })
		view.Links = append(view.Links, link)
	}
	topology.SortLinks(view.Links)
	return view
}

func pairEqual(a1, a2, b1, b2 topology.Endpoint) bool {
	return (a1.Key() == b1.Key() && a2.Key() == b2.Key()) || (a1.Key() == b2.Key() && a2.Key() == b1.Key())
}

type Mismatch struct {
	LinkID    string `json:"link_id"`
	Field     string `json:"field"`
	Online    any    `json:"online"`
	Reference any    `json:"reference"`
}

func Compare(online, reference topology.View) []Mismatch {
	out := []Mismatch{}
	om := map[string]topology.Link{}
	rm := map[string]topology.Link{}
	ids := map[string]struct{}{}
	for _, l := range online.Links {
		om[l.ID] = l
		ids[l.ID] = struct{}{}
	}
	for _, l := range reference.Links {
		rm[l.ID] = l
		ids[l.ID] = struct{}{}
	}
	keys := make([]string, 0, len(ids))
	for id := range ids {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	for _, id := range keys {
		o, ook := om[id]
		r, rok := rm[id]
		if !ook || !rok {
			out = append(out, Mismatch{LinkID: id, Field: "presence", Online: ook, Reference: rok})
			continue
		}
		if o.State != r.State {
			out = append(out, Mismatch{LinkID: id, Field: "state", Online: o.State, Reference: r.State})
		}
		if o.Confidence != r.Confidence {
			out = append(out, Mismatch{LinkID: id, Field: "confidence", Online: o.Confidence, Reference: r.Confidence})
		}
		if o.AggregationID != r.AggregationID {
			out = append(out, Mismatch{LinkID: id, Field: "aggregation_id", Online: o.AggregationID, Reference: r.AggregationID})
		}
		if len(o.Evidence) != len(r.Evidence) {
			out = append(out, Mismatch{LinkID: id, Field: "evidence_count", Online: len(o.Evidence), Reference: len(r.Evidence)})
		}
	}
	return out
}

func Check(snapshot neighbor.Snapshot, view topology.View, inventory topology.Inventory) error {
	if snapshot.Generation != view.Generation {
		return fmt.Errorf("generation mismatch")
	}
	if err := topology.ValidateSnapshotInventory(inventory); err != nil {
		return err
	}
	if err := view.Validate(); err != nil {
		return err
	}
	if mismatches := Compare(view, ColdReconcile(snapshot, inventory)); len(mismatches) > 0 {
		return fmt.Errorf("%d oracle mismatches, first=%s/%s", len(mismatches), mismatches[0].LinkID, mismatches[0].Field)
	}
	return nil
}
