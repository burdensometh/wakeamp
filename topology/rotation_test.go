package topology

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

// rotatingInventory builds an inventory where physical chassis "b" was at one
// time advertised under the management label "old-b".
func rotatingInventory(effective uint64) Inventory {
	return Inventory{
		Agents: map[string]Agent{
			"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
			"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		},
		ChassisRotations: []ChassisRotation{{
			From:                packet.Identity{Subtype: 7, Value: "old-b"},
			To:                  packet.Identity{Subtype: 7, Value: "b"},
			EffectiveGeneration: effective,
		}},
	}
}

func obs(agent, local, remoteChassis, remotePort string, seq uint64, at time.Time) packet.Observation {
	return packet.Observation{
		Agent:      agent,
		LocalPort:  local,
		Chassis:    packet.Identity{Subtype: 7, Value: remoteChassis},
		Port:       packet.Identity{Subtype: 5, Value: remotePort},
		TTL:        time.Hour,
		Sequence:   seq,
		ReceivedAt: at,
	}
}

// TestRotationNotAppliedBeforeEffectiveGeneration proves historical evidence
// keeps its raw chassis label: a snapshot whose generation is below the
// effective generation must not see the mapping.
func TestRotationNotAppliedBeforeEffectiveGeneration(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	// a sees the device under its old label.
	if _, err := table.Apply(obs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	// The rotation only becomes effective at generation 5; the table is at
	// generation 1 now.
	inv := rotatingInventory(5)
	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if len(view.Links) != 1 {
		t.Fatalf("want one link, got %#v", view.Links)
	}
	link := view.Links[0]
	if link.A.Chassis == "7:b" || link.B.Chassis == "7:b" {
		t.Fatalf("future rotation leaked into historical snapshot: %#v", link)
	}
	if got := link.Evidence[0].Remote.Chassis; got != "7:old-b" {
		t.Fatalf("evidence must keep raw label, got %q", got)
	}
	if link.State != SingleSided {
		t.Fatalf("pre-effective link must stay single-sided, got %s", link.State)
	}
}

// TestRotationMergesNewObservations proves that once the rotation is effective,
// a new observation from the physical device reconciles into one bilateral link
// while the old observation still shows its raw label in the evidence.
func TestRotationMergesNewObservations(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	if _, err := table.Apply(obs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	// The reciprocal observation arrives after re-badging: b now advertises
	// itself as "b".
	if _, err := table.Apply(obs("b", "eth9", "a", "eth1", 1, at)); err != nil {
		t.Fatal(err)
	}
	// Table is at generation 2; make the rotation already effective (gen 1).
	inv := rotatingInventory(1)
	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if len(view.Links) != 1 {
		t.Fatalf("want one merged link, got %#v", view.Links)
	}
	link := view.Links[0]
	if link.State != Bilateral {
		t.Fatalf("rotated reciprocal observation should make bilateral, got %s reasons=%v", link.State, link.Reasons)
	}
	// Both link endpoints must be physical identities.
	chassis := map[string]struct{}{link.A.Chassis: {}, link.B.Chassis: {}}
	if _, ok := chassis["7:b"]; !ok {
		t.Fatalf("link missing physical chassis b: %#v", link)
	}
	if _, ok := chassis["7:old-b"]; ok {
		t.Fatalf("link endpoint must not use rotated label: %#v", link)
	}
	// Evidence remains faithful to the two raw labels.
	rawRemotes := map[string]struct{}{}
	for _, ev := range link.Evidence {
		rawRemotes[ev.Remote.Chassis] = struct{}{}
		if ev.Remote.Chassis == "7:old-b" && ev.RemotePhysical == nil {
			t.Fatalf("rotated evidence should carry physical projection")
		}
	}
	if _, ok := rawRemotes["7:old-b"]; !ok {
		t.Fatalf("pre-rotation raw label must survive in evidence: %#v", link.Evidence)
	}
}

// TestRotationSplitBrainConflict ensures one old label cannot point at two
// simultaneously active physical devices.
func TestRotationSplitBrainConflict(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	inv := Inventory{
		Agents: map[string]Agent{
			"a":  {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
			"b":  {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
			"c":  {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
			"ob": {Chassis: packet.Identity{Subtype: 7, Value: "ob"}},
		},
		ChassisRotations: []ChassisRotation{
			{From: packet.Identity{Subtype: 7, Value: "old-b"}, To: packet.Identity{Subtype: 7, Value: "b"}, EffectiveGeneration: 1},
			{From: packet.Identity{Subtype: 7, Value: "old-b"}, To: packet.Identity{Subtype: 7, Value: "c"}, EffectiveGeneration: 1},
		},
	}
	if err := ValidateSnapshotInventory(inv); err == nil {
		t.Fatalf("overlapping live mappings must fail validation")
	}
	// Even if validation were bypassed, reconciliation must flag the split brain.
	table := neighbor.NewTable()
	if _, err := table.Apply(obs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Apply(obs("ob", "eth2", "old-b", "eth3", 1, at)); err != nil {
		t.Fatal(err)
	}
	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	foundConflict := false
	for _, link := range view.Links {
		for _, reason := range link.Reasons {
			if reason == ReasonChassisAliasConflict {
				foundConflict = true
			}
		}
	}
	if !foundConflict {
		t.Fatalf("expected chassis alias split-brain conflict in %#v", view.Links)
	}
}

// TestRotationRevocationSurfacesRealConflict verifies that removing an erroneous
// mapping stops merging, allowing the genuine multi-claim conflict to reappear.
func TestRotationRevocationSurfacesRealConflict(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	// Two distinct local sources both claim the same remote raw label. This is a
	// real dual-home conflict.
	if _, err := table.Apply(obs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	inv := rotatingInventory(1)
	merged := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if len(merged.Links) != 1 {
		t.Fatalf("setup expected one link, got %#v", merged.Links)
	}
	// Revoke the mapping from generation 4 onward.
	inv.ChassisRotations[0].RevokedAtGeneration = 4
	if err := ValidateSnapshotInventory(inv); err != nil {
		t.Fatal(err)
	}
	// At generation 3 the rotation is still in force.
	if !inv.ChassisRotations[0].activeAt(3) {
		t.Fatalf("rotation should remain active before revocation generation")
	}
	// At generation 4 it must no longer apply, and the raw label returns.
	snapAt4 := table.Snapshot(at.Add(time.Second))
	snapAt4.Generation = 4
	view := Reconcile(snapAt4, inv)
	if len(view.Links) != 1 {
		t.Fatalf("want one link after revocation, got %#v", view.Links)
	}
	chassis := map[string]struct{}{view.Links[0].A.Chassis: {}, view.Links[0].B.Chassis: {}}
	if _, ok := chassis["7:old-b"]; !ok {
		t.Fatalf("after revocation the raw label must reappear: %#v", view.Links[0])
	}
}

// TestRegistryDeclareAndRevoke covers the live registry used by the service.
func TestRegistryDeclareAndRevoke(t *testing.T) {
	from := packet.Identity{Subtype: 7, Value: "old-b"}
	to := packet.Identity{Subtype: 7, Value: "b"}
	registry := NewChassisRegistry(nil)
	registry.ApplyRotation(from, to, 3, "rebadge")
	rots := registry.Rotations()
	if len(rots) != 1 || rots[0].EffectiveGeneration != 3 {
		t.Fatalf("unexpected declarations %#v", rots)
	}
	// Idempotent replay of the same journaled event.
	registry.ApplyRotation(from, to, 3, "rebadge")
	if len(registry.Rotations()) != 1 {
		t.Fatalf("replayed declaration must be idempotent")
	}
	registry.RevokeRotation(from, to, 9, "wrong-mapping")
	rots = registry.Rotations()
	if len(rots) != 1 || rots[0].RevokedAtGeneration != 9 {
		t.Fatalf("revocation not applied %#v", rots)
	}
	if rots[0].activeAt(9) {
		t.Fatalf("revoked rotation must be inactive at revocation generation")
	}
	if !rots[0].activeAt(8) {
		t.Fatalf("revoked rotation must stay active before revocation")
	}
}

func TestValidateChassisRotationRules(t *testing.T) {
	agents := map[string]Agent{"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}}}
	cases := []struct {
		name string
		rot  ChassisRotation
	}{
		{"bad from identity", ChassisRotation{From: packet.Identity{Subtype: 0, Value: ""}, To: packet.Identity{Subtype: 7, Value: "b"}, EffectiveGeneration: 1}},
		{"unknown target", ChassisRotation{From: packet.Identity{Subtype: 7, Value: "x"}, To: packet.Identity{Subtype: 7, Value: "ghost"}, EffectiveGeneration: 1}},
		{"from is physical chassis", ChassisRotation{From: packet.Identity{Subtype: 7, Value: "b"}, To: packet.Identity{Subtype: 7, Value: "other"}, EffectiveGeneration: 1}},
		{"revocation before effective", ChassisRotation{From: packet.Identity{Subtype: 7, Value: "x"}, To: packet.Identity{Subtype: 7, Value: "b"}, EffectiveGeneration: 5, RevokedAtGeneration: 4}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inv := Inventory{Agents: agents, ChassisRotations: []ChassisRotation{tc.rot}}
			if err := ValidateSnapshotInventory(inv); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

// TestResolverGenerationGating directly asserts the restart safety rule: a
// mapping effective at generation 10 must not be applied when resolving for an
// older snapshot, even within the same long-lived inventory.
func TestResolverGenerationGating(t *testing.T) {
	inv := rotatingInventory(10)
	oldB := packet.Identity{Subtype: 7, Value: "old-b"}
	atGen3 := NewChassisResolver(inv, 3)
	if got := atGen3.Resolve(oldB); got != "7:old-b" {
		t.Fatalf("gen 3 must not see a gen-10 mapping, got %q", got)
	}
	atGen10 := NewChassisResolver(inv, 10)
	if got := atGen10.Resolve(oldB); got != "7:b" {
		t.Fatalf("gen 10 must apply the mapping, got %q", got)
	}
	// Revoking at generation 12 stops application from that generation on while
	// leaving the gen-10 view reproducible.
	inv.ChassisRotations[0].RevokedAtGeneration = 12
	atGen12 := NewChassisResolver(inv, 12)
	if got := atGen12.Resolve(oldB); got != "7:old-b" {
		t.Fatalf("revoked mapping must not apply at/after revocation, got %q", got)
	}
	if got := NewChassisResolver(inv, 11).Resolve(oldB); got != "7:b" {
		t.Fatalf("mapping must still apply between effective and revocation generations")
	}
}

// TestEvidenceDirectionKeyExplain verifies explain reasons in the physical
// namespace after rotation.
func TestEvidenceDirectionKeyExplain(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	if _, err := table.Apply(obs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Apply(obs("b", "eth9", "a", "eth1", 1, at)); err != nil {
		t.Fatal(err)
	}
	view := Reconcile(table.Snapshot(at.Add(time.Second)), rotatingInventory(1))
	link := view.Links[0]
	explanation := Explain(link)
	// Bilateral means neither direction may be reported missing even though the
	// raw evidence uses old-b.
	for _, missing := range explanation.Missing {
		t.Fatalf("rotated bilateral link should have no missing direction, got %q", missing)
	}
}
