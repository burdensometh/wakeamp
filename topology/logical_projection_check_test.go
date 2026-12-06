package topology_test

import (
	"encoding/json"
	"testing"
	"time"

	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/topology"
	"wakeamp/verify"
)

const logicalTestAt = int64(100)

func logicalInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
}

// logObs adds one structured LLDP observation with an optional aggregation id.
func logObs(t *testing.T, table *neighbor.Table, agent, local, remoteChassis, remotePort, agg string, seq uint64) {
	t.Helper()
	o := packet.Observation{
		Agent: agent, LocalPort: local,
		Chassis:       packet.Identity{Subtype: 7, Value: remoteChassis},
		Port:          packet.Identity{Subtype: 5, Value: remotePort},
		TTL:           30 * time.Second,
		Sequence:      seq,
		ReceivedAt:    time.Unix(logicalTestAt, 0).UTC(),
		AggregationID: agg,
	}
	if _, err := table.Apply(o); err != nil {
		t.Fatalf("apply %s/%s: %v", agent, local, err)
	}
}

func reconcileLogicalTest(t *testing.T, table *neighbor.Table) topology.View {
	t.Helper()
	return topology.Reconcile(table.Snapshot(time.Unix(logicalTestAt+1, 0).UTC()), logicalInventory())
}

func findLogical(t *testing.T, links []topology.LogicalLink, agg string) topology.LogicalLink {
	t.Helper()
	for _, l := range links {
		if l.AggregationID == agg {
			return l
		}
	}
	t.Fatalf("no logical link with aggregation %q in %#v", agg, links)
	return topology.LogicalLink{}
}

// 1. Consistent two-sided aggregation identifiers collapse physical members into
// one logical line while every physical member and its evidence survive.
func TestLogicalGroupsConsistentMembersWithEvidence(t *testing.T) {
	table := neighbor.NewTable()
	logObs(t, table, "a", "eth1", "b", "eth9", "po1", 1)
	logObs(t, table, "b", "eth9", "a", "eth1", "po1", 1)
	logObs(t, table, "a", "eth2", "b", "eth10", "po1", 1)
	logObs(t, table, "b", "eth10", "a", "eth2", "po1", 1)

	view := reconcileLogicalTest(t, table)
	links := view.LogicalLinks()
	if len(links) != 1 {
		t.Fatalf("expected exactly one logical link, got %d: %#v", len(links), links)
	}
	l := links[0]
	if l.AggregationID != "po1" || l.State != topology.Bilateral || l.Confidence != 100 || l.Degraded {
		t.Fatalf("unexpected logical link rollup: %#v", l)
	}
	if len(l.Members) != 2 {
		t.Fatalf("expected two physical members, got %d: %#v", len(l.Members), l.Members)
	}
	ids := map[string]struct{}{}
	evidenceSources := map[string]struct{}{}
	for _, m := range l.Members {
		if m.LinkID == "" {
			t.Fatal("member missing stable link id")
		}
		if _, dup := ids[m.LinkID]; dup {
			t.Fatalf("duplicate member %s", m.LinkID)
		}
		ids[m.LinkID] = struct{}{}
		if m.State != topology.Bilateral || len(m.Evidence) != 2 {
			t.Fatalf("member %s did not retain its bilateral evidence: %#v", m.LinkID, m)
		}
		if m.SideA != "po1" || m.SideB != "po1" {
			t.Fatalf("member side aggregation not recorded: %#v", m)
		}
		for _, e := range m.Evidence {
			evidenceSources[e.Source] = struct{}{}
			if e.AggregationID != "po1" {
				t.Fatalf("evidence aggregation lost: %#v", e)
			}
		}
	}
	if len(ids) != 2 || len(evidenceSources) != 4 || len(l.Evidence) != 4 {
		t.Fatalf("physical evidence not fully preserved: members=%d sources=%d flat=%d", len(ids), len(evidenceSources), len(l.Evidence))
	}
	if l.Generation != view.Generation {
		t.Fatalf("logical generation %d != view generation %d", l.Generation, view.Generation)
	}
	// Package-level projection must agree with the view method.
	if got := topology.LogicalLinks(view); len(got) != 1 || got[0].ID != l.ID {
		t.Fatalf("package-level LogicalLinks mismatch: %#v", got)
	}
	if l.ID != topology.LogicalLinks(view)[0].ID || len(l.ID) != len("log-")+16 {
		t.Fatalf("logical id has unexpected shape %q", l.ID)
	}
	// JSON must carry the evidence and member structure.
	raw, err := json.Marshal(l)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["aggregation_id"] != "po1" || decoded["state"] != "bilateral" {
		t.Fatalf("unexpected JSON encoding: %s", raw)
	}
}

// 2. A single-sided member degrades the logical link; healthy siblings can
// never promote it to bilateral.
func TestLogicalDegradesWhenMemberIsSingleSided(t *testing.T) {
	table := neighbor.NewTable()
	// Healthy member M1: both directions, same bundle.
	logObs(t, table, "a", "eth1", "b", "eth9", "po1", 1)
	logObs(t, table, "b", "eth9", "a", "eth1", "po1", 1)
	// Degraded member M2: only the A->B observation exists.
	logObs(t, table, "a", "eth2", "b", "eth10", "po1", 1)

	view := reconcileLogicalTest(t, table)
	links := view.LogicalLinks()
	if len(links) != 1 {
		t.Fatalf("expected one logical group, got %#v", links)
	}
	l := links[0]
	if l.State != topology.SingleSided {
		t.Fatalf("logical link must degrade to single-sided, got state=%s reasons=%v", l.State, l.Reasons)
	}
	if !l.Degraded || l.Confidence != 45 {
		t.Fatalf("expected degraded flag and weakest confidence 45, got degraded=%v conf=%d", l.Degraded, l.Confidence)
	}
	if !containsReason(l.Reasons, "member-single-sided") || !containsReason(l.Reasons, "missing-reverse-observation") {
		t.Fatalf("degradation reasons missing: %v", l.Reasons)
	}
	if len(l.Members) != 2 || len(l.Evidence) != 3 {
		t.Fatalf("degraded member evidence must still be retained: members=%d evidence=%d", len(l.Members), len(l.Evidence))
	}
	// The healthy member itself stays bilateral inside the group.
	var healthy, degraded *topology.LogicalMember
	for i := range l.Members {
		m := &l.Members[i]
		if m.State == topology.Bilateral {
			healthy = m
		} else if m.State == topology.SingleSided {
			degraded = m
		}
	}
	if healthy == nil || degraded == nil {
		t.Fatalf("expected one bilateral and one single-sided member, got %#v", l.Members)
	}
	if len(healthy.Evidence) != 2 || len(degraded.Evidence) != 1 {
		t.Fatalf("member evidence counts wrong: healthy=%d degraded=%d", len(healthy.Evidence), len(degraded.Evidence))
	}
}

// 3. Removing one member leaves the logical identity and the surviving
// member's physical identity untouched.
func TestLogicalIdentityStableAfterMemberRemoval(t *testing.T) {
	at := time.Unix(logicalTestAt, 0).UTC()
	table := neighbor.NewTable()
	logObs(t, table, "a", "eth1", "b", "eth9", "po1", 1)
	logObs(t, table, "b", "eth9", "a", "eth1", "po1", 1)
	logObs(t, table, "a", "eth2", "b", "eth10", "po1", 1)
	logObs(t, table, "b", "eth10", "a", "eth2", "po1", 1)

	before := reconcileLogicalTest(t, table)
	beforeLogical := before.LogicalLinks()
	if len(beforeLogical) != 1 || len(beforeLogical[0].Members) != 2 {
		t.Fatalf("setup failed: %#v", beforeLogical)
	}
	groupBefore := beforeLogical[0]
	survivorIDs := map[string]struct{}{}
	removedLinkID := ""
	for _, m := range groupBefore.Members {
		if m.A.Port == "eth2" || m.B.Port == "eth10" || m.A.Key() == "7:a/eth2" || m.B.Key() == "7:b/eth10" {
			removedLinkID = m.LinkID
			continue
		}
		survivorIDs[m.LinkID] = struct{}{}
	}
	if removedLinkID == "" || len(survivorIDs) != 1 {
		t.Fatalf("could not identify members: removed=%q survivors=%v", removedLinkID, survivorIDs)
	}
	survivorBefore := ""
	for id := range survivorIDs {
		survivorBefore = id
	}

	// Remove every evidence source of the eth2/eth10 member through the
	// authoritative withdrawal path.
	if _, err := table.Withdraw("a", "eth2", "member-removed", 2, at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Withdraw("b", "eth10", "member-removed", 2, at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	after := topology.Reconcile(table.Snapshot(at.Add(time.Second)), logicalInventory())
	afterLogical := after.LogicalLinks()
	if len(afterLogical) != 1 {
		t.Fatalf("expected the same logical group to survive, got %#v", afterLogical)
	}
	groupAfter := afterLogical[0]
	if groupAfter.ID != groupBefore.ID {
		t.Fatalf("logical identity changed after member removal: before=%s after=%s", groupBefore.ID, groupAfter.ID)
	}
	if groupAfter.AggregationID != "po1" {
		t.Fatalf("aggregation label lost: %q", groupAfter.AggregationID)
	}
	if len(groupAfter.Members) != 1 || groupAfter.Members[0].LinkID != survivorBefore {
		t.Fatalf("healthy member changed identity after removal: %#v (survivor was %s)", groupAfter.Members, survivorBefore)
	}
	if _, stillThere := survivorIDs[groupAfter.Members[0].LinkID]; !stillThere {
		t.Fatalf("surviving member id %s not among pre-removal ids %v", groupAfter.Members[0].LinkID, survivorIDs)
	}
	for _, m := range groupAfter.Members {
		if m.LinkID == removedLinkID {
			t.Fatal("removed member still projected")
		}
	}
	// The surviving physical link keeps its content-addressed id.
	survivingPhysical, ok := after.Link(survivorBefore)
	if !ok {
		t.Fatalf("surviving physical link %s disappeared", survivorBefore)
	}
	if survivingPhysical.State != topology.Bilateral {
		t.Fatalf("surviving healthy member changed state: %#v", survivingPhysical)
	}
}

// 4. Conflicting aggregation identifiers at the two ends produce an explicit
// conflict and never select either side's label.
func TestLogicalAggregationEndConflictIsReported(t *testing.T) {
	table := neighbor.NewTable()
	// A healthy member in bundle bond-one.
	logObs(t, table, "a", "eth1", "b", "eth9", "bond-one", 1)
	logObs(t, table, "b", "eth9", "a", "eth1", "bond-one", 1)
	// A second member whose ends advertise different identifiers.
	logObs(t, table, "a", "eth4", "b", "eth12", "bond-one", 1)
	logObs(t, table, "b", "eth12", "a", "eth4", "bond-two", 1)

	view := reconcileLogicalTest(t, table)
	links := view.LogicalLinks()

	var conflict *topology.LogicalLink
	var healthy *topology.LogicalLink
	for i := range links {
		l := &links[i]
		if l.State == topology.Conflicted {
			conflict = l
		}
		if l.AggregationID == "bond-one" {
			healthy = l
		}
	}
	if conflict == nil {
		t.Fatalf("expected a conflicted logical link, got %#v", links)
	}
	if conflict.AggregationID != "" {
		t.Fatalf("conflict link must not choose a side label, got %q", conflict.AggregationID)
	}
	if !containsReason(conflict.Reasons, "aggregation-id-mismatch") || !containsReason(conflict.Reasons, "aggregation-id-conflict") {
		t.Fatalf("conflict reasons missing: %v", conflict.Reasons)
	}
	if len(conflict.Conflicts) != 1 {
		t.Fatalf("expected one conflict record, got %#v", conflict.Conflicts)
	}
	c := conflict.Conflicts[0]
	if !containsString(c.LeftIDs, "bond-one") || !containsString(c.RightIDs, "bond-two") {
		t.Fatalf("conflict did not record both end identifiers: %#v", c)
	}
	if c.MemberLinkID == "" || len(conflict.Members) != 1 || len(conflict.Evidence) != 2 {
		t.Fatalf("conflict must retain the physical member and its evidence: %#v", conflict)
	}
	// Neither conflicting label is adopted as the conflict identity...
	if conflict.ID == "" || conflict.ID[:4] != "log-" {
		t.Fatalf("conflict link needs a stable log- id: %q", conflict.ID)
	}
	// ...and the healthy group keeps only the genuinely consistent member.
	if healthy == nil {
		t.Fatalf("healthy bond-one group missing; links=%#v", links)
	}
	if len(healthy.Members) != 1 || healthy.Members[0].State != topology.Bilateral {
		t.Fatalf("conflicted member must not be folded into the healthy group: %#v", healthy.Members)
	}
	if healthy.State != topology.Bilateral {
		t.Fatalf("healthy group degraded by an unrelated conflict: %s", healthy.State)
	}
	// No logical link may claim bond-two as its chosen aggregation id.
	for _, l := range links {
		if l.AggregationID == "bond-two" {
			t.Fatalf("a conflicting side identifier was chosen as a logical identity: %#v", l)
		}
	}
}

// 5. The projection works over the randomized fabric used by the independent
// workload harness and never disagrees with the cold physical oracle.
func TestLogicalProjectionOverFabric(t *testing.T) {
	at := time.Unix(1_800_000_000, 0).UTC()
	fabric, err := verify.GenerateFabric(verify.FabricOptions{
		Pairs: 6, SingleSided: 2, Conflicts: 1, AggregatedMembers: 6, Seed: 42,
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := fabric.Snapshot(at)
	if err != nil {
		t.Fatal(err)
	}
	online := topology.Reconcile(snap, fabric.Inventory)
	if mismatches := verify.Compare(online, verify.ColdReconcile(snap, fabric.Inventory)); len(mismatches) != 0 {
		t.Fatalf("physical oracle mismatch after logical work: %#v", mismatches)
	}
	logical := online.LogicalLinks()
	// The generator assigns bundle-%03d with pair/2, so six aggregated pairs
	// form three label groups of two physical members each.
	if len(logical) != 3 {
		t.Fatalf("expected three logical groups, got %d: %#v", len(logical), logical)
	}
	memberCount, evidenceCount := 0, 0
	for _, l := range logical {
		if l.Generation != online.Generation {
			t.Fatalf("generation bound mismatch")
		}
		memberCount += len(l.Members)
		evidenceCount += len(l.Evidence)
		for _, m := range l.Members {
			if len(m.Evidence) == 0 {
				t.Fatalf("member %s has no evidence", m.LinkID)
			}
		}
	}
	if memberCount != 6 {
		t.Fatalf("expected all six aggregated physical members represented, got %d", memberCount)
	}
	if evidenceCount < 6 {
		t.Fatalf("expected every member observation retained, got %d evidence", evidenceCount)
	}
	// bundle-000 contains the single-sided pairs and the dual-home conflict
	// claimant pair, so its conservative rollup must be conflicted.
	var bundle0 *topology.LogicalLink
	for i := range logical {
		if logical[i].AggregationID == "bundle-000" {
			bundle0 = &logical[i]
		}
	}
	if bundle0 == nil {
		t.Fatalf("bundle-000 missing: %#v", logical)
	}
	if bundle0.State != topology.Conflicted {
		t.Fatalf("bundle-000 should roll up to conflicted (single-sided + endpoint claim), got %s reasons=%v", bundle0.State, bundle0.Reasons)
	}
	// The fully bilateral bundles must stay bilateral.
	for _, agg := range []string{"bundle-001", "bundle-002"} {
		l := findLogical(t, logical, agg)
		if l.State != topology.Bilateral || len(l.Members) != 2 {
			t.Fatalf("%s rollup wrong: %#v", agg, l)
		}
	}
	result, err := verify.RunFabric(fabric, at)
	if err != nil {
		t.Fatalf("fabric audit failed: %v (violations=%#v)", err, result.Violations)
	}
}

func containsReason(reasons []string, want string) bool {
	for _, r := range reasons {
		if r == want {
			return true
		}
	}
	return false
}

func containsString(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}
