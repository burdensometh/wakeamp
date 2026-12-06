package topology

import (
	"encoding/json"
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func legacyRecord(index int, agent, local, rchassis, rport string) packet.LegacyRecord {
	return packet.LegacyRecord{
		Index: index, Agent: agent, Local: local,
		RemoteChassis: rchassis, RemotePort: rport,
		TTLSeconds: 30, Sequence: 1, ReceivedUnix: 1_796_025_600,
	}
}

func TestResolveLegacyNoEvidenceIsPending(t *testing.T) {
	inv := Inventory{Agents: map[string]Agent{
		"leaf-a": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-a"}},
		"leaf-b": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-b"}},
	}}
	records := []packet.LegacyRecord{
		legacyRecord(0, "leaf-a", "Ethernet1", "leaf-b", "Ethernet9"),
		legacyRecord(1, "leaf-b", "Ethernet9", "leaf-a", "Ethernet1"),
	}
	res := ResolveLegacyRecords(records, neighbor.Snapshot{}, inv)
	for _, r := range res {
		if r.Status != MigrationPending {
			t.Fatalf("row %d expected pending without subtype evidence, got %#v", r.Index, r)
		}
		if r.Reason != ReasonPortSubtypeUnknown {
			t.Fatalf("row %d unexpected reason %q", r.Index, r.Reason)
		}
		if r.Port.Subtype != 0 {
			t.Fatalf("pending row must not carry a guessed subtype: %#v", r.Port)
		}
	}
}

func TestResolveLegacyExplicitSubtypeFields(t *testing.T) {
	r := legacyRecord(0, "a", "eth1", "b", "mac-port")
	r.RemotePortSubtype = 3
	r.RemoteChassisSubtype = 4
	res := ResolveLegacyRecords([]packet.LegacyRecord{r}, neighbor.Snapshot{}, Inventory{})
	if len(res) != 1 || res[0].Status != MigrationMapped {
		t.Fatalf("expected mapped via explicit fields: %#v", res)
	}
	if res[0].Port.Subtype != 3 || res[0].Chassis.Subtype != 4 {
		t.Fatalf("subtypes not preserved: %#v %#v", res[0].Chassis, res[0].Port)
	}
	if len(res[0].Evidence) == 0 {
		t.Fatalf("expected evidence labels")
	}
}

func TestResolveLegacyCorrelatesTypedTableEvidence(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	// Existing new-identity evidence for the same chain uses port subtype 7.
	if _, err := table.Apply(typedObs("leaf-a", "Ethernet1", "leaf-b", "Ethernet9", 7, 4, at)); err != nil {
		t.Fatal(err)
	}
	inv := Inventory{Agents: map[string]Agent{
		"leaf-a": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-a"}},
		"leaf-b": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-b"}},
	}}
	records := []packet.LegacyRecord{legacyRecord(0, "leaf-a", "Ethernet1", "leaf-b", "Ethernet9")}
	res := ResolveLegacyRecords(records, table.Snapshot(at), inv)
	if res[0].Status != MigrationMapped {
		t.Fatalf("expected mapping from table evidence: %#v", res[0])
	}
	if res[0].Port.Subtype != 7 {
		t.Fatalf("expected evidenced subtype 7, got %d", res[0].Port.Subtype)
	}
	found := false
	for _, ev := range res[0].Evidence {
		if ev == "neighbor:leaf-a/ethernet1" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected neighbor evidence source, got %v", res[0].Evidence)
	}
}

func TestResolveLegacyAmbiguousSubtypeEvidencePending(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}, PortAliases: map[string][]string{"eth1": {"ethernet1"}}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
	// Two surviving typed observations of the same legacy row text disagree
	// on the port subtype.
	if _, err := table.Apply(typedObs("a", "ethernet1", "b", "Eth1", 5, 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Apply(typedObs("a", "Eth1", "b", "Eth1", 7, 2, at)); err != nil {
		t.Fatal(err)
	}
	r := legacyRecord(0, "a", "Ethernet1", "b", "Eth1")
	res := ResolveLegacyRecords([]packet.LegacyRecord{r}, table.Snapshot(at), inv)
	if res[0].Status != MigrationPending || res[0].Reason != ReasonPortSubtypeAmbiguous {
		t.Fatalf("expected ambiguous pending: %#v", res[0])
	}
	if len(res[0].Candidates) != 2 {
		t.Fatalf("expected both subtype candidates, got %#v", res[0].Candidates)
	}
}

func TestResolveLegacyInventoryPortIDs(t *testing.T) {
	inv := Inventory{Agents: map[string]Agent{
		"b": {
			Chassis: packet.Identity{Subtype: 7, Value: "b"},
			PortIDs: map[string]packet.Identity{"ethernet9": {Subtype: 5, Value: "Ethernet9"}},
		},
	}}
	r := legacyRecord(0, "a", "eth1", "b", "Ethernet9")
	res := ResolveLegacyRecords([]packet.LegacyRecord{r}, neighbor.Snapshot{}, inv)
	if res[0].Status != MigrationMapped || res[0].Port.Subtype != 5 {
		t.Fatalf("expected inventory PortIDs mapping: %#v", res[0])
	}
}

func TestPlanMigrationUniqueSignatureKeepsContinuity(t *testing.T) {
	before := View{Links: []Link{{
		ID:    "lnk-oldtext",
		A:     Endpoint{Chassis: "7:a", Port: "eth1"},
		B:     Endpoint{Chassis: "7:b", Port: "eth9"},
		State: Bilateral,
	}}}
	after := View{Links: []Link{{
		ID:    "lnk-newsubtype",
		A:     Endpoint{Chassis: "7:a", Port: "eth1", PortSubtype: 5},
		B:     Endpoint{Chassis: "7:b", Port: "eth9", PortSubtype: 5},
		State: Bilateral,
	}}}
	plan := PlanMigration(before, after)
	if len(plan.Mappings) != 1 || plan.Mappings[0].Status != MigrationMapped {
		t.Fatalf("expected one mapped plan: %#v", plan.Mappings)
	}
	if plan.Aliases["lnk-oldtext"] != "lnk-newsubtype" {
		t.Fatalf("bad aliases %#v", plan.Aliases)
	}
	changes := DiffContinuity(before, after, plan)
	if len(changes) != 1 || changes[0].Kind != "changed" {
		t.Fatalf("expected one continuity change, got %#v", changes)
	}
	c := changes[0]
	if c.Migration == nil || c.Migration.LegacyID != "lnk-oldtext" || c.Migration.NewID != "lnk-newsubtype" {
		t.Fatalf("missing migration annotation: %#v", c.Migration)
	}
	// The strict id-only diff would instead report remove+add; the continuity
	// layer must not.
	strict := Diff(before, after)
	kinds := map[string]int{}
	for _, ch := range strict {
		kinds[ch.Kind]++
	}
	if kinds["removed"] != 1 || kinds["added"] != 1 {
		t.Fatalf("strict diff baseline expectation failed: %#v", kinds)
	}
}

func TestPlanMigrationSplitSignatureIsPending(t *testing.T) {
	before := View{Links: []Link{{
		ID: "lnk-oldtext",
		A:  Endpoint{Chassis: "7:a", Port: "eth1"},
		B:  Endpoint{Chassis: "7:b", Port: "eth1"},
	}}}
	after := View{Links: []Link{
		{ID: "lnk-five", A: Endpoint{Chassis: "7:a", Port: "eth1", PortSubtype: 5}, B: Endpoint{Chassis: "7:b", Port: "eth1", PortSubtype: 5}},
		{ID: "lnk-seven", A: Endpoint{Chassis: "7:a", Port: "eth1"}, B: Endpoint{Chassis: "7:b", Port: "eth1", PortSubtype: 7}},
	}}
	plan := PlanMigration(before, after)
	if len(plan.Pending) != 1 || plan.Pending[0].LegacyLinkID != "lnk-oldtext" {
		t.Fatalf("expected one pending link: %#v", plan.Pending)
	}
	if _, mapped := plan.Aliases["lnk-oldtext"]; mapped {
		t.Fatalf("ambiguous old link must not be aliased: %#v", plan.Aliases)
	}
	changes := DiffContinuity(before, after, plan)
	kinds := map[string]int{}
	for _, ch := range changes {
		kinds[ch.Kind]++
	}
	if kinds["removed"] != 1 || kinds["added"] != 2 {
		t.Fatalf("pending split should surface removed+adds, got %#v", kinds)
	}
}

// End-to-end topology-level migration: legacy text records synthesize the old
// view; typed evidence produces the new view; the planner bridges them.
func TestLegacyRecordViewToNewViewContinuity(t *testing.T) {
	at := time.Unix(1_796_025_600, 0).UTC()
	inv := Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}, PortAliases: map[string][]string{"eth1": {"ethernet1"}}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}, PortAliases: map[string][]string{"eth9": {"ethernet9"}}},
	}}
	records := []packet.LegacyRecord{
		legacyRecord(0, "a", "ethernet1", "b", "eth9"),
		legacyRecord(1, "b", "ethernet9", "a", "eth1"),
	}
	before, err := LegacyRecordView(records, at, inv)
	if err != nil {
		t.Fatal(err)
	}
	if len(before.Links) != 1 || before.Links[0].State != Bilateral {
		t.Fatalf("old legacy view unexpected: %#v", before.Links)
	}
	oldID := before.Links[0].ID

	table := neighbor.NewTable()
	if _, err := table.Apply(typedObs("a", "ethernet1", "b", "eth9", 5, 4, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Apply(typedObs("b", "ethernet9", "a", "eth1", 5, 7, at)); err != nil {
		t.Fatal(err)
	}
	after := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if len(after.Links) != 1 || after.Links[0].State != Bilateral {
		t.Fatalf("new view unexpected: %#v", after.Links)
	}
	newID := after.Links[0].ID
	if oldID == newID {
		t.Fatalf("identity upgrade must change link id: old=%s new=%s", oldID, newID)
	}
	plan := PlanMigration(before, after)
	if len(plan.Mappings) != 1 || plan.Mappings[0].Status != MigrationMapped {
		t.Fatalf("expected continuity mapping: %#v", plan.Mappings)
	}
	changes := DiffContinuity(before, after, plan)
	if len(changes) != 1 || changes[0].Kind != "changed" || changes[0].Migration.NewID != newID {
		t.Fatalf("expected single continuity change: %#v", changes)
	}
}

func TestProjectLegacyRecomputesTextIDs(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	inv := Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
	table := neighbor.NewTable()
	if _, err := table.Apply(typedObs("a", "eth1", "b", "eth9", 5, 1, at)); err != nil {
		t.Fatal(err)
	}
	v := Reconcile(table.Snapshot(at), inv)
	projected := ProjectLegacy(v)
	for i := range projected.Links {
		l := projected.Links[i]
		if l.A.PortSubtype != 0 || l.B.PortSubtype != 0 {
			t.Fatalf("projection must clear subtypes: %#v", l)
		}
		want := endpointPairID(l.A, l.B)
		if l.ID != want {
			t.Fatalf("projected id %s != legacy formula %s", l.ID, want)
		}
	}
}

// A baseline-era view JSON (string endpoints, no subtype fields) must still
// decode and correlate with the new subtype-qualified view for continuity.
func TestOldViewJSONOpensAndMaps(t *testing.T) {
	oldJSON := `{
		"generation": 7,
		"at": "2026-11-30T08:00:00Z",
		"links": [{
			"id": "lnk-oldjson",
			"a": {"chassis": "7:leaf-a", "port": "ethernet1", "agent": "leaf-a"},
			"b": {"chassis": "7:leaf-b", "port": "ethernet9", "agent": "leaf-b"},
			"state": "bilateral", "confidence": 100, "generation": 7,
			"evidence": [{"source": "leaf-a/ethernet1"}]
		}]
	}`
	var before View
	if err := json.Unmarshal([]byte(oldJSON), &before); err != nil {
		t.Fatalf("old snapshot must open: %v", err)
	}
	if before.Links[0].A.PortSubtype != 0 || before.Links[0].A.Key() != "7:leaf-a/ethernet1" {
		t.Fatalf("old endpoint key changed: %#v", before.Links[0].A)
	}
	newJSON := `{
		"generation": 8,
		"at": "2026-11-30T08:00:01Z",
		"links": [{
			"id": "lnk-newjson",
			"a": {"chassis": "7:leaf-a", "port": "ethernet1", "chassis_subtype": 7, "port_subtype": 5, "agent": "leaf-a"},
			"b": {"chassis": "7:leaf-b", "port": "ethernet9", "chassis_subtype": 7, "port_subtype": 5, "agent": "leaf-b"},
			"state": "bilateral", "confidence": 100, "generation": 8,
			"evidence": [{"source": "leaf-a/ethernet1"}, {"source": "leaf-b/ethernet9"}]
		}]
	}`
	var after View
	if err := json.Unmarshal([]byte(newJSON), &after); err != nil {
		t.Fatal(err)
	}
	plan := PlanMigration(before, after)
	if len(plan.Mappings) != 1 || plan.Aliases["lnk-oldjson"] != "lnk-newjson" {
		t.Fatalf("old JSON view not mapped: %#v", plan.Mappings)
	}
	changes := DiffContinuity(before, after, plan)
	if len(changes) != 1 || changes[0].Kind != "changed" || changes[0].Migration == nil {
		t.Fatalf("expected continuity change from JSON views: %#v", changes)
	}
}
