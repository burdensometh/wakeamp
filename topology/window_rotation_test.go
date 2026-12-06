package topology

import (
	"testing"
	"wakeamp/packet"
)

func TestSequentialRotationsAfterRevokeAreValid(t *testing.T) {
	inv := Inventory{
		Agents: map[string]Agent{
			"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
			"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
		},
		ChassisRotations: []ChassisRotation{
			{From: packet.Identity{Subtype: 7, Value: "old"}, To: packet.Identity{Subtype: 7, Value: "b"}, EffectiveGeneration: 2, RevokedAtGeneration: 6},
			{From: packet.Identity{Subtype: 7, Value: "old"}, To: packet.Identity{Subtype: 7, Value: "c"}, EffectiveGeneration: 6},
		},
	}
	if err := ValidateSnapshotInventory(inv); err != nil {
		t.Fatalf("non-overlapping sequential windows should be valid: %v", err)
	}
	// At generation 5 only b is active; at generation 6 the switch to c happens.
	r5 := NewChassisResolver(inv, 5)
	if got := r5.Resolve(packet.Identity{Subtype: 7, Value: "old"}); got != "7:b" {
		t.Fatalf("gen5 should resolve to b, got %q", got)
	}
	r6 := NewChassisResolver(inv, 6)
	if got := r6.Resolve(packet.Identity{Subtype: 7, Value: "old"}); got != "7:c" {
		t.Fatalf("gen6 should resolve to c, got %q", got)
	}
}
