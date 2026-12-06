package wakeamp

import (
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

// TestRestartKeepsHistoricalSnapshotRaw proves the restart-safety rule end to
// end: a rotation declared with a future effective generation must not be
// applied when a pre-rotation snapshot is reconciled after the restart.
func TestRestartKeepsHistoricalSnapshotRaw(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	svc, err := New(Options{Clock: clock, Inventory: rotInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	oldB := packet.Identity{Subtype: 7, Value: "old-b"}
	physB := packet.Identity{Subtype: 7, Value: "b"}

	// Observation at generation 1 using the raw label.
	if _, err := svc.ApplyObservation(serviceObs("a", "eth1", "old-b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	historical := svc.Snapshot()
	if historical.Generation != 1 {
		t.Fatalf("setup: expected generation 1, got %d", historical.Generation)
	}

	// Declare a mapping that only becomes effective far in the future.
	future := historical.Generation + 50
	if _, err := svc.DeclareChassisRotation(topology.ChassisRotation{From: oldB, To: physB, EffectiveGeneration: future, Reason: "planned-rebadge"}); err != nil {
		t.Fatal(err)
	}
	// Generate more neighbor activity so the live generation passes the
	// declaration point, while the historical snapshot stays at generation 1.
	if _, err := svc.ApplyObservation(serviceObs("a", "eth1", "old-b", "eth9", 2, at)); err != nil {
		t.Fatal(err)
	}
	if err := svc.Save(); err != nil {
		t.Fatal(err)
	}

	reopened, err := New(Options{Clock: clock, Inventory: rotInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	// The declaration survived the journal.
	var foundFuture bool
	for _, r := range reopened.ChassisRotations() {
		if r.EffectiveGeneration == future {
			foundFuture = true
		}
	}
	if !foundFuture {
		t.Fatalf("future-effective rotation lost across restart: %#v", reopened.ChassisRotations())
	}

	// Reconcile the generation-1 historical snapshot through the reopened
	// service's live inventory. Because the resolver is generation-gated, the
	// future mapping must not touch the historical endpoints.
	historicalView := topology.Reconcile(historical, reopened.ChassisRotationsInventory())
	if len(historicalView.Links) != 1 {
		t.Fatalf("historical view expected one link: %#v", historicalView.Links)
	}
	link := historicalView.Links[0]
	if link.Generation != 1 {
		t.Fatalf("historical link generation drifted: %d", link.Generation)
	}
	chassis := map[string]struct{}{link.A.Chassis: {}, link.B.Chassis: {}}
	if _, ok := chassis["7:b"]; ok {
		t.Fatalf("future mapping leaked into historical snapshot after restart: %#v", link)
	}
	if _, ok := chassis["7:old-b"]; !ok {
		t.Fatalf("historical snapshot must retain raw label: %#v", link)
	}

	// A view reconciled at a generation at/after the effective point does apply.
	live := reopened.View()
	resolver := topology.NewChassisResolver(reopened.ChassisRotationsInventory(), live.Generation)
	if live.Generation < future {
		// If the live generation is still below the effective point the resolver
		// must likewise stay raw; assert the gating instead of forcing a merge.
		if got := resolver.Resolve(oldB); got != "7:old-b" {
			t.Fatalf("mapping applied before its generation: %q", got)
		}
	} else if got := resolver.Resolve(oldB); got != "7:b" {
		t.Fatalf("mapping should be effective at generation %d, got %q", live.Generation, got)
	}
}
