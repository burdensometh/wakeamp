package verify

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"
	"wakeamp/neighbor"
	"wakeamp/topology"
)

// ColdReconcile deliberately does not call topology.Reconcile. It is slower
// and straightforward, which makes it suitable as an independent reference.
func ColdReconcile(s neighbor.Snapshot, inventory topology.Inventory) topology.View {
	return ColdReconcileWith(s, inventory, nil)
}

// ColdReconcileWith is ColdReconcile with a staleness predicate that mirrors
// topology.ReconcileWith: a claim from a local port already known to have
// departed a remote endpoint is superseded and cannot make an established
// bilateral link pending.
func ColdReconcileWith(s neighbor.Snapshot, inventory topology.Inventory, stale func(remote, local string) bool) topology.View {
	type arc struct {
		local, remote topology.Endpoint
		entry         neighbor.Entry
	}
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
		arcs = append(arcs, arc{local: topology.Endpoint{Chassis: a.Chassis.Canonical(), Port: a.CanonicalLocalPort(e.Observation.LocalPort), Agent: e.Observation.Agent}, remote: topology.Endpoint{Chassis: e.Observation.Chassis.Canonical(), Port: strings.ToLower(strings.TrimSpace(e.Observation.Port.Value))}, entry: e})
	}
	view := topology.View{Generation: s.Generation, At: s.At}
	for a := range unknown {
		view.UnknownAgents = append(view.UnknownAgents, a)
	}
	sort.Strings(view.UnknownAgents)
	used := make([]bool, len(arcs))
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
		for _, g := range group {
			if g.local.Key() == a.remote.Key() && g.remote.Key() == a.local.Key() {
				reverse = true
			}
			if g.entry.Observation.AggregationID != "" {
				aggs[g.entry.Observation.AggregationID] = struct{}{}
			}
			link.Evidence = append(link.Evidence, topology.Evidence{Source: g.entry.Key(), Local: g.local, Remote: g.remote, Sequence: g.entry.Observation.Sequence, ObservedAt: g.entry.Observation.ReceivedAt, Deadline: g.entry.Deadline, AggregationID: g.entry.Observation.AggregationID, FrameDigest: g.entry.Observation.FrameDigest})
		}
		if reverse {
			link.State = topology.Bilateral
			link.Confidence = 100
		} else {
			link.Reasons = append(link.Reasons, "missing-reverse-observation")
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
	resolveClaimsReference(view.Links, stale)
	topology.SortLinks(view.Links)
	return view
}

// resolveClaimsReference mirrors topology's authority rule independently: one
// bilateral claim plus single-sided challengers leaves the bilateral claim
// pending and the challengers superseded; competing bilateral claims or
// competing single-sided claims are conflicted.
func resolveClaimsReference(links []topology.Link, stale func(remote, local string) bool) {
	remotes := map[string][]int{}
	for i := range links {
		for _, evidence := range links[i].Evidence {
			remote := evidence.Remote.Key()
			duplicate := false
			for _, index := range remotes[remote] {
				if index == i {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			remotes[remote] = append(remotes[remote], i)
		}
	}
	for _, indexes := range remotes {
		if len(indexes) < 2 {
			continue
		}
		var bilateral, single []int
		for _, index := range indexes {
			switch links[index].State {
			case topology.Bilateral:
				bilateral = append(bilateral, index)
			case topology.Conflicted:
			default:
				single = append(single, index)
			}
		}
		switch {
		case len(bilateral) == 1 && len(single) <= 1:
			if len(single) == 1 {
				fresh := latestEvidence(links[single[0]]).After(latestEvidence(links[bilateral[0]]))
				if stale != nil {
					if local, remote, ok := singleLocalRemote(links[single[0]]); ok && stale(remote, local) {
						fresh = false
					}
				}
				if fresh {
					links[bilateral[0]].Pending = true
					links[bilateral[0]].Reasons = append(links[bilateral[0]].Reasons, "awaiting-reverse-observation")
					sort.Strings(links[bilateral[0]].Reasons)
				}
				links[single[0]].Superseded = true
				links[single[0]].State = topology.SingleSided
				links[single[0]].Pending = false
				if links[single[0]].Confidence > 45 {
					links[single[0]].Confidence = 45
				}
				links[single[0]].Reasons = append(links[single[0]].Reasons, "missing-reverse-observation", "superseded-by-bilateral-claim")
				sort.Strings(links[single[0]].Reasons)
			}
		case len(bilateral) == 1:
			links[bilateral[0]].State = topology.Conflicted
			links[bilateral[0]].Pending = false
			if links[bilateral[0]].Confidence > 20 {
				links[bilateral[0]].Confidence = 20
			}
			links[bilateral[0]].Reasons = append(links[bilateral[0]].Reasons, "endpoint-observed-from-multiple-ports")
			sort.Strings(links[bilateral[0]].Reasons)
			for _, index := range single {
				links[index].State = topology.Conflicted
				links[index].Pending = false
				if links[index].Confidence > 20 {
					links[index].Confidence = 20
				}
				links[index].Reasons = append(links[index].Reasons, "endpoint-observed-from-multiple-ports")
				sort.Strings(links[index].Reasons)
			}
		case len(bilateral) > 1:
			for _, index := range bilateral {
				links[index].State = topology.Conflicted
				links[index].Pending = false
				if links[index].Confidence > 20 {
					links[index].Confidence = 20
				}
				links[index].Reasons = append(links[index].Reasons, "endpoint-observed-from-multiple-ports")
				sort.Strings(links[index].Reasons)
			}
			for _, index := range single {
				links[index].Superseded = true
				links[index].State = topology.SingleSided
				links[index].Pending = false
				if links[index].Confidence > 45 {
					links[index].Confidence = 45
				}
				links[index].Reasons = append(links[index].Reasons, "missing-reverse-observation", "superseded-by-bilateral-claim")
				sort.Strings(links[index].Reasons)
			}
		case len(single) > 1:
			for _, index := range single {
				links[index].State = topology.Conflicted
				links[index].Pending = false
				if links[index].Confidence > 20 {
					links[index].Confidence = 20
				}
				links[index].Reasons = append(links[index].Reasons, "endpoint-observed-from-multiple-ports")
				sort.Strings(links[index].Reasons)
			}
		}
	}
}

func latestEvidence(link topology.Link) time.Time {
	var latest time.Time
	for _, evidence := range link.Evidence {
		if evidence.ObservedAt.After(latest) {
			latest = evidence.ObservedAt
		}
	}
	return latest
}

func singleLocalRemote(link topology.Link) (local, remote string, ok bool) {
	if len(link.Evidence) == 0 {
		return "", "", false
	}
	return link.Evidence[0].Local.Key(), link.Evidence[0].Remote.Key(), true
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
		if o.Pending != r.Pending {
			out = append(out, Mismatch{LinkID: id, Field: "pending", Online: o.Pending, Reference: r.Pending})
		}
		if o.Superseded != r.Superseded {
			out = append(out, Mismatch{LinkID: id, Field: "superseded", Online: o.Superseded, Reference: r.Superseded})
		}
	}
	return out
}

func Check(snapshot neighbor.Snapshot, view topology.View, inventory topology.Inventory) error {
	return CheckWith(snapshot, view, inventory, nil)
}

// CheckWith is Check with the staleness predicate used to build view, so the
// cold reference applies the same departed-port rule.
func CheckWith(snapshot neighbor.Snapshot, view topology.View, inventory topology.Inventory, stale func(remote, local string) bool) error {
	if snapshot.Generation != view.Generation {
		return fmt.Errorf("generation mismatch")
	}
	if err := topology.ValidateSnapshotInventory(inventory); err != nil {
		return err
	}
	if err := view.Validate(); err != nil {
		return err
	}
	if mismatches := Compare(view, ColdReconcileWith(snapshot, inventory, stale)); len(mismatches) > 0 {
		return fmt.Errorf("%d oracle mismatches, first=%s/%s", len(mismatches), mismatches[0].LinkID, mismatches[0].Field)
	}
	return nil
}
