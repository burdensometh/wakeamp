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
// and straightforward, which makes it suitable as an independent reference.
// It independently re-applies the authority rules: a live primary assignment
// for a local port suppresses a disagreeing mirror claim; mirror-only evidence
// yields a pending-confirmation link rather than a vanished one.
func ColdReconcile(s neighbor.Snapshot, inventory topology.Inventory) topology.View {
	type arc struct {
		local, remote topology.Endpoint
		entry         neighbor.Entry
		authority     topology.Authority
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
		authority := a.SourceAuthority()
		if a.Authority == "" && e.Observation.Authority.Normalized() == "mirror" {
			authority = topology.AuthorityMirror
		}
		arcs = append(arcs, arc{
			local:     topology.Endpoint{Chassis: a.Chassis.Canonical(), Port: a.CanonicalLocalPort(e.Observation.LocalPort), Agent: e.Observation.Agent},
			remote:    topology.Endpoint{Chassis: e.Observation.Chassis.Canonical(), Port: strings.ToLower(strings.TrimSpace(e.Observation.Port.Value))},
			entry:     e,
			authority: authority,
		})
	}
	primaryWinners := map[string]map[string]string{}
	primaryLocals := map[string]map[string]string{}
	for _, a := range arcs {
		if a.authority != topology.AuthorityPrimary {
			continue
		}
		if primaryWinners[a.local.Key()] == nil {
			primaryWinners[a.local.Key()] = map[string]string{}
		}
		if old, ok := primaryWinners[a.local.Key()][a.remote.Key()]; !ok || a.entry.Key() < old {
			primaryWinners[a.local.Key()][a.remote.Key()] = a.entry.Key()
		}
		if primaryLocals[a.remote.Key()] == nil {
			primaryLocals[a.remote.Key()] = map[string]string{}
		}
		if old, ok := primaryLocals[a.remote.Key()][a.local.Key()]; !ok || a.entry.Key() < old {
			primaryLocals[a.remote.Key()][a.local.Key()] = a.entry.Key()
		}
	}
	kept := make([]arc, 0, len(arcs))
	view := topology.View{Generation: s.Generation, At: s.At}
	for _, a := range arcs {
		if a.authority == topology.AuthorityMirror {
			if winner, conflicted := coldDisagreed(primaryWinners[a.local.Key()], a.remote.Key()); conflicted {
				view.Suppressed = append(view.Suppressed, topology.SuppressedEvidence{
					Evidence: topology.Evidence{
						Source:        a.entry.Key(),
						Authority:     topology.AuthorityMirror,
						Local:         a.local,
						Remote:        a.remote,
						Sequence:      a.entry.Observation.Sequence,
						ObservedAt:    a.entry.Observation.ReceivedAt,
						Deadline:      a.entry.Deadline,
						AggregationID: a.entry.Observation.AggregationID,
						FrameDigest:   a.entry.Observation.FrameDigest,
					},
					Reason:       "mirror-cannot-override-primary-port-attribution",
					OverriddenBy: winner,
				})
				continue
			}
			if winner, conflicted := coldDisagreed(primaryLocals[a.remote.Key()], a.local.Key()); conflicted {
				view.Suppressed = append(view.Suppressed, topology.SuppressedEvidence{
					Evidence: topology.Evidence{
						Source:        a.entry.Key(),
						Authority:     topology.AuthorityMirror,
						Local:         a.local,
						Remote:        a.remote,
						Sequence:      a.entry.Observation.Sequence,
						ObservedAt:    a.entry.Observation.ReceivedAt,
						Deadline:      a.entry.Deadline,
						AggregationID: a.entry.Observation.AggregationID,
						FrameDigest:   a.entry.Observation.FrameDigest,
					},
					Reason:       "mirror-cannot-override-primary-port-attribution",
					OverriddenBy: winner,
				})
				continue
			}
		}
		kept = append(kept, a)
	}
	sort.Slice(view.Suppressed, func(i, j int) bool {
		return view.Suppressed[i].Evidence.Source < view.Suppressed[j].Evidence.Source
	})
	for a := range unknown {
		view.UnknownAgents = append(view.UnknownAgents, a)
	}
	sort.Strings(view.UnknownAgents)

	used := make([]bool, len(kept))
	incoming := func(key string) int {
		seen := map[string]struct{}{}
		for _, a := range kept {
			if a.remote.Key() == key {
				seen[a.local.Key()] = struct{}{}
			}
		}
		return len(seen)
	}
	for i, a := range kept {
		if used[i] {
			continue
		}
		group := []arc{a}
		used[i] = true
		for j := i + 1; j < len(kept); j++ {
			b := kept[j]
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
		reciprocal := false
		primaryForward := false
		primaryReverse := false
		primaryUsed := false
		mirrorUsed := false
		aggs := map[string]struct{}{}
		for _, g := range group {
			if g.local.Key() == a.remote.Key() && g.remote.Key() == a.local.Key() {
				reciprocal = true
			}
			if g.authority == topology.AuthorityPrimary {
				primaryUsed = true
			} else {
				mirrorUsed = true
			}
			if g.local.Key() == link.A.Key() && g.remote.Key() == link.B.Key() && g.authority == topology.AuthorityPrimary {
				primaryForward = true
			}
			if g.local.Key() == link.B.Key() && g.remote.Key() == link.A.Key() && g.authority == topology.AuthorityPrimary {
				primaryReverse = true
			}
			if g.entry.Observation.AggregationID != "" {
				aggs[g.entry.Observation.AggregationID] = struct{}{}
			}
			link.Evidence = append(link.Evidence, topology.Evidence{
				Source:        g.entry.Key(),
				Authority:     g.authority,
				Local:         g.local,
				Remote:        g.remote,
				Sequence:      g.entry.Observation.Sequence,
				ObservedAt:    g.entry.Observation.ReceivedAt,
				Deadline:      g.entry.Deadline,
				AggregationID: g.entry.Observation.AggregationID,
				FrameDigest:   g.entry.Observation.FrameDigest,
			})
		}
		switch {
		case primaryUsed && mirrorUsed:
			link.Basis = topology.BasisMixed
		case primaryUsed:
			link.Basis = topology.BasisPrimary
		default:
			link.Basis = topology.BasisMirror
		}
		switch {
		case reciprocal && primaryForward && primaryReverse:
			link.State = topology.Bilateral
			link.Confidence = 100
		case reciprocal:
			link.State = topology.PendingConfirmation
			link.Confidence = 60
			link.Reasons = append(link.Reasons, "awaiting-primary-confirmation")
		case !primaryUsed:
			link.State = topology.PendingConfirmation
			link.Confidence = 35
			link.Reasons = append(link.Reasons, "mirror-only-evidence")
		default:
			link.Reasons = append(link.Reasons, "missing-reverse-observation")
		}
		if incoming(left.Key()) > 1 || incoming(right.Key()) > 1 {
			link.State = topology.Conflicted
			link.Confidence = 20
			link.Reasons = append(link.Reasons, "endpoint-observed-from-multiple-ports")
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
		// The online reconciler deduplicates reasons via a set then sorts.
		link.Reasons = dedupeStrings(link.Reasons)
		sort.Strings(link.Reasons)
		sort.Slice(link.Evidence, func(i, j int) bool { return link.Evidence[i].Source < link.Evidence[j].Source })
		view.Links = append(view.Links, link)
	}
	topology.SortLinks(view.Links)
	return view
}

func coldDisagreed(primarySet map[string]string, claim string) (string, bool) {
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

func dedupeStrings(values []string) []string {
	seen := map[string]struct{}{}
	out := values[:0]
	for _, v := range values {
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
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
		if o.Basis != r.Basis {
			out = append(out, Mismatch{LinkID: id, Field: "basis", Online: o.Basis, Reference: r.Basis})
		}
		if o.AggregationID != r.AggregationID {
			out = append(out, Mismatch{LinkID: id, Field: "aggregation_id", Online: o.AggregationID, Reference: r.AggregationID})
		}
		if len(o.Evidence) != len(r.Evidence) {
			out = append(out, Mismatch{LinkID: id, Field: "evidence_count", Online: len(o.Evidence), Reference: len(r.Evidence)})
		}
		if len(o.Evidence) == len(r.Evidence) {
			oo, rr := append([]topology.Evidence(nil), o.Evidence...), append([]topology.Evidence(nil), r.Evidence...)
			sort.Slice(oo, func(i, j int) bool { return oo[i].Source < oo[j].Source })
			sort.Slice(rr, func(i, j int) bool { return rr[i].Source < rr[j].Source })
			for i := range oo {
				if oo[i].Authority != rr[i].Authority {
					out = append(out, Mismatch{LinkID: id, Field: "evidence_authority", Online: oo[i].Authority, Reference: rr[i].Authority})
					break
				}
			}
		}
	}
	if len(online.Suppressed) != len(reference.Suppressed) {
		out = append(out, Mismatch{LinkID: "suppressed-evidence", Field: "count", Online: len(online.Suppressed), Reference: len(reference.Suppressed)})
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
