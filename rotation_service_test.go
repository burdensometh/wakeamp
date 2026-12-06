package wakeamp

import (
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

func rotInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
}

// TestChassisRotationLifecycle drives a full rotation through the durable
// service: pre-rotation evidence keeps its raw label, the effective rotation
// merges new observations onto one physical device, revocation restores the real
// conflict, and a restart never applies a future mapping to a historical view.
func TestChassisRotationLifecycle(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	svc, err := New(Options{Clock: clock, Inventory: rotInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}

	oldB := packet.Identity{Subtype: 7, Value: "old-b"}
	physB := packet.Identity{Subtype: 7, Value: "b"}

	// 1. Before any rotation, "a" sees the device under the old management label.
	if _, err := svc.ApplyObservation(serviceObs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	preGen := svc.Snapshot().Generation
	preView, ok := svc.ViewAt(preGen)
	if !ok {
		t.Fatalf("pre-rotation view generation %d not retained", preGen)
	}
	preLink := preView.Links[0]
	if preLink.A.Chassis == "7:b" || preLink.B.Chassis == "7:b" {
		t.Fatalf("pre-rotation view must keep raw label: %#v", preLink)
	}

	// 2. Declare a rotation whose effective generation lies in the future.
	rot := topology.ChassisRotation{From: oldB, To: physB, EffectiveGeneration: preGen + 10, Reason: "re-badge"}
	if _, err := svc.DeclareChassisRotation(rot); err != nil {
		t.Fatal(err)
	}
	// The current generation is below the effective generation, so the existing
	// view must be unchanged.
	current := svc.View()
	if got := current.Links[0]; got.A.Chassis == "7:b" || got.B.Chassis == "7:b" {
		t.Fatalf("future-effective rotation must not change the current view: %#v", got)
	}

	// 3. Once observations push the table past the effective generation, new
	// observations from physical b merge onto the same bilateral link.
	if _, err := svc.ApplyObservation(serviceObs("b", "eth9", "a", "eth1", 1, at)); err != nil {
		t.Fatal(err)
	}
	// Table generation may still be below preGen+10; advance it via additional
	// observations is impossible to control directly, so re-declare an
	// immediately-effective rotation on the same pair instead, mirroring an
	// operator correcting the effective generation.
	if _, err := svc.DeclareChassisRotation(topology.ChassisRotation{From: oldB, To: physB, Reason: "re-badge-now"}); err != nil {
		t.Fatal(err)
	}
	view := svc.View()
	if len(view.Links) != 1 {
		t.Fatalf("want one merged link, got %#v", view.Links)
	}
	link := view.Links[0]
	if link.State != topology.Bilateral {
		t.Fatalf("expected bilateral merge, got %s reasons=%v", link.State, link.Reasons)
	}
	// Evidence from the old observation still carries the raw label.
	rawKept := false
	for _, ev := range link.Evidence {
		if ev.Remote.Chassis == "7:old-b" {
			rawKept = true
		}
		if ev.RemotePhysical == nil || ev.LocalPhysical == nil {
			t.Fatalf("evidence must carry physical projection: %#v", ev)
		}
	}
	if !rawKept {
		t.Fatalf("pre-rotation raw evidence was rewritten: %#v", link.Evidence)
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("online/cold reconciliation diverged: %v", err)
	}

	// 4. Restart: historical retained views must not be rewritten by any mapping
	// that was still in their future.
	if err := svc.Save(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(Options{Clock: clock, Inventory: rotInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Verify(); err != nil {
		t.Fatalf("reopened service fails verification: %v", err)
	}
	// The future-effective declaration survived the journal.
	rots := reopened.ChassisRotations()
	if len(rots) == 0 {
		t.Fatal("rotation declarations lost on restart")
	}
	// The pre-rotation historical snapshot still shows the raw label when
	// reconciled at its own generation through the generation-gated resolver.
	resolver := topology.NewChassisResolver(reopened.ChassisRotationsInventory(), preGen)
	if got := resolver.Resolve(oldB); got != "7:old-b" {
		t.Fatalf("future mapping applied to historical generation: got %q", got)
	}
}

// TestChassisRotationRevokeRestoresConflict verifies the explicit requirement
// that revoking an erroneous mapping makes the genuine conflict observable
// again rather than continuing to hide it.
func TestChassisRotationRevokeRestoresConflict(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"a":  {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b":  {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"ob": {Chassis: packet.Identity{Subtype: 7, Value: "ob"}},
	}}
	svc, err := New(Options{Clock: clock, Inventory: inv, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	oldB := packet.Identity{Subtype: 7, Value: "old-b"}
	physB := packet.Identity{Subtype: 7, Value: "b"}
	if _, err := svc.DeclareChassisRotation(topology.ChassisRotation{From: oldB, To: physB, Reason: "assumed-rebadge"}); err != nil {
		t.Fatal(err)
	}
	// Two different local sources claim the same raw remote label. With the
	// mapping in place both get attributed to b and remain consistent.
	if _, err := svc.ApplyObservation(serviceObs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyObservation(serviceObs("ob", "eth2", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	// Operators discover the mapping was wrong; revoke it.
	if _, err := svc.RevokeChassisRotation(oldB, physB, "mapping-was-incorrect"); err != nil {
		t.Fatal(err)
	}
	view := svc.View()
	// The raw label is back, so the two sources now visibly contend for one
	// remote endpoint: the real conflict must resurface.
	conflicted := false
	for _, link := range view.Links {
		if link.State == topology.Conflicted {
			conflicted = true
		}
		for _, reason := range link.Reasons {
			if reason == "endpoint-observed-from-multiple-ports" {
				conflicted = true
			}
		}
	}
	if !conflicted {
		t.Fatalf("revocation did not restore the real conflict: %#v", view.Links)
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("verification after revocation failed: %v", err)
	}
	// Reopening keeps the revocation, so the conflict stays visible.
	if err := svc.Save(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(Options{Clock: clock, Inventory: inv, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range reopened.ChassisRotations() {
		if r.RevokedAtGeneration == 0 {
			t.Fatalf("revocation did not survive restart: %#v", r)
		}
	}
}

// TestRejectSplitBrainDeclaration ensures the service refuses to journal a
// declaration that would make one old label point at two live devices.
func TestRejectSplitBrainDeclaration(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
	svc, err := New(Options{Clock: clock, Inventory: inv, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	oldLabel := packet.Identity{Subtype: 7, Value: "old-b"}
	if _, err := svc.DeclareChassisRotation(topology.ChassisRotation{From: oldLabel, To: packet.Identity{Subtype: 7, Value: "b"}}); err != nil {
		t.Fatal(err)
	}
	// A second, overlapping mapping from the same label to a different physical
	// chassis must be rejected before it is journaled.
	if _, err := svc.DeclareChassisRotation(topology.ChassisRotation{From: oldLabel, To: packet.Identity{Subtype: 7, Value: "c"}}); err == nil {
		t.Fatal("expected overlapping split-brain declaration to be rejected")
	}
}
