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

func evidenceOf(d directed) Evidence {
	return Evidence{Source: d.entry.Key(), Local: d.local, Remote: d.remote, Sequence: d.entry.Observation.Sequence, ObservedAt: d.entry.Observation.ReceivedAt, Deadline: d.entry.Deadline, AggregationID: d.aggregation, FrameDigest: d.entry.Observation.FrameDigest}
}

// Reconcile is the online projection. It never mutates neighbor state, so a
// caller can bind the result to exactly one table generation.
func Reconcile(snapshot neighbor.Snapshot, inventory Inventory) View {
	view := View{Generation: snapshot.Generation, At: snapshot.At}
	unknown := map[string]struct{}{}
	directions := []directed{}
	active := snapshot.ActiveEntries()
	bindings := resolvePortBindings(active, inventory)
	for _, entry := range active {
		o := entry.Observation
		agent, ok := inventory.Agent(o.Agent)
		if !ok {
			unknown[o.Agent] = struct{}{}
			continue
		}
		local := NewLocalEndpoint(o.Agent, agent, o.LocalPort, bindings)
		remote := NewRemoteEndpoint(o)
		directions = append(directions, directed{local: local, remote: remote, entry: entry, aggregation: o.AggregationID})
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
		if len(incoming[a.Key()]) > 1 || len(incoming[b.Key()]) > 1 {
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
	// Migration is set when this change bridges a legacy text-only link id to
	// its subtype-qualified new identity. It keeps migration-time diffs
	// continuous instead of presenting the same physical link as removed+added.
	Migration *LinkMigration `json:"migration,omitempty"`
}

// LinkMigration records the identity mapping that gave rise to a continuity
// change. Status is Mapped when evidence uniquely supports the new identity
// and PendingConfirmation when the old record cannot be resolved.
type LinkMigration struct {
	LegacyID string   `json:"legacy_id"`
	NewID    string   `json:"new_id"`
	Status   string   `json:"status"`
	Evidence []string `json:"evidence,omitempty"`
}

func diffMaps(before, after View) (map[string]Link, map[string]Link) {
	old := map[string]Link{}
	next := map[string]Link{}
	for _, l := range before.Links {
		old[l.ID] = l
	}
	for _, l := range after.Links {
		next[l.ID] = l
	}
	return old, next
}

// Diff compares two views strictly by link id.
func Diff(before, after View) []LinkChange {
	old, next := diffMaps(before, after)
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
		case linksDiffer(a, b):
			aa, bb := a, b
			out = append(out, LinkChange{Kind: "changed", Before: &aa, After: &bb})
		}
	}
	return out
}

func linksDiffer(a, b Link) bool {
	return a.State != b.State || a.Confidence != b.Confidence || a.AggregationID != b.AggregationID || len(a.Evidence) != len(b.Evidence)
}

// DiffWithAliases compares views while treating aliases[legacyID] = newID as
// the same physical link across an identity migration. A mapped pair is emitted
// as a single "changed" continuity entry (annotated with the mapping) rather
// than a removed plus added pair. Aliases must be evidence-backed; ambiguous
// legacy ids should be left out of the alias map and reported as pending.
func DiffWithAliases(before, after View, aliases map[string]string) []LinkChange {
	_, next := diffMaps(before, after)
	consumedNew := map[string]struct{}{}
	out := []LinkChange{}
	for _, oldLink := range before.Links {
		newID, aliased := aliases[oldLink.ID]
		if !aliased {
			aa := oldLink
			out = append(out, LinkChange{Kind: "removed", Before: &aa})
			continue
		}
		newLink, ok := next[newID]
		if !ok {
			// The alias target disappeared; report the legacy link as removed.
			aa := oldLink
			out = append(out, LinkChange{Kind: "removed", Before: &aa})
			continue
		}
		consumedNew[newID] = struct{}{}
		aa, bb := oldLink, newLink
		change := LinkChange{Kind: "changed", Before: &aa, After: &bb, Migration: &LinkMigration{
			LegacyID: oldLink.ID, NewID: newID, Status: MigrationMapped,
		}}
		out = append(out, change)
	}
	for _, newLink := range after.Links {
		if _, consumed := consumedNew[newLink.ID]; consumed {
			continue
		}
		bb := newLink
		out = append(out, LinkChange{Kind: "added", After: &bb})
	}
	sort.Slice(out, func(i, j int) bool {
		ki := changeSortKey(out[i])
		kj := changeSortKey(out[j])
		if ki != kj {
			return ki < kj
		}
		return out[i].Kind < out[j].Kind
	})
	return out
}

func changeSortKey(c LinkChange) string {
	if c.After != nil {
		return c.After.ID
	}
	if c.Before != nil {
		return c.Before.ID
	}
	return ""
}
