package wakeamp

import (
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

// TestRotationIdempotentRedeclare confirms re-declaring the identical
// from/to/effective window does not duplicate a rotation or error.
func TestRotationIdempotentRedeclare(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	svc, err := New(Options{Clock: clock, Inventory: rotInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	oldB := packet.Identity{Subtype: 7, Value: "old-b"}
	physB := packet.Identity{Subtype: 7, Value: "b"}
	if _, err := svc.DeclareChassisRotation(topology.ChassisRotation{From: oldB, To: physB}); err != nil {
		t.Fatal(err)
	}
	first := svc.ChassisRotations()[0].EffectiveGeneration
	// A second zero-effective declaration is stamped with the unchanged table
	// generation, so it resolves to the same journaled window and must not
	// duplicate the declaration.
	if _, err := svc.DeclareChassisRotation(topology.ChassisRotation{From: oldB, To: physB}); err != nil {
		t.Fatal(err)
	}
	rots := svc.ChassisRotations()
	if len(rots) != 1 {
		t.Fatalf("identical re-declaration duplicated a rotation: %#v", rots)
	}
	if rots[0].EffectiveGeneration != first {
		t.Fatalf("effective generation drifted on replay: %d vs %d", rots[0].EffectiveGeneration, first)
	}
}

// TestRotationChangesEndpointAcrossGenerations verifies that a link drawn on the
// raw label before the rotation is, after the rotation takes effect, drawn on
// the physical chassis — comparing the same evidence reconciled under two
// generation-gated inventories.
func TestRotationChangesEndpointAcrossGenerations(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	svc, err := New(Options{Clock: clock, Inventory: rotInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	oldB := packet.Identity{Subtype: 7, Value: "old-b"}
	physB := packet.Identity{Subtype: 7, Value: "b"}

	if _, err := svc.ApplyObservation(serviceObs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	snapshot := svc.Snapshot()

	// Before the rotation: link endpoint uses the raw label.
	before := topology.Reconcile(snapshot, svc.ChassisRotationsInventory())
	if len(before.Links) != 1 {
		t.Fatalf("setup expected one link: %#v", before.Links)
	}
	beforeChassis := map[string]struct{}{before.Links[0].A.Chassis: {}, before.Links[0].B.Chassis: {}}
	if _, ok := beforeChassis["7:old-b"]; !ok {
		t.Fatalf("pre-rotation link must use raw label: %#v", before.Links[0])
	}

	// Apply an immediately-effective rotation.
	if _, err := svc.DeclareChassisRotation(topology.ChassisRotation{From: oldB, To: physB}); err != nil {
		t.Fatal(err)
	}
	after := topology.Reconcile(snapshot, svc.ChassisRotationsInventory())
	if len(after.Links) != 1 {
		t.Fatalf("post-rotation expected one link: %#v", after.Links)
	}
	afterChassis := map[string]struct{}{after.Links[0].A.Chassis: {}, after.Links[0].B.Chassis: {}}
	if _, ok := afterChassis["7:b"]; !ok {
		t.Fatalf("post-rotation link must use physical chassis b: %#v", after.Links[0])
	}
	if before.Links[0].ID == after.Links[0].ID {
		t.Fatalf("link identity should change when its endpoint chassis changes")
	}
	// The raw evidence is still present, unchanged, on the rotated link.
	var sawRaw bool
	for _, ev := range after.Links[0].Evidence {
		if ev.Remote.Chassis == "7:old-b" {
			sawRaw = true
		}
	}
	if !sawRaw {
		t.Fatalf("raw evidence not preserved after rotation: %#v", after.Links[0].Evidence)
	}
}
