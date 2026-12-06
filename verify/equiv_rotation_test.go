package verify

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/topology"
)

// TestOnlineColdEquivalenceWithRotations pins the two independent reconciliation
// paths to identical output across the before/effective/future generation cases.
func TestOnlineColdEquivalenceWithRotations(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	obs := func(agent, local, remoteChassis, remotePort string, seq uint64) packet.Observation {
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
	for _, eff := range []uint64{1, 5, 100} {
		table := neighbor.NewTable()
		inv := topology.Inventory{
			Agents: map[string]topology.Agent{
				"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
				"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
			},
			ChassisRotations: []topology.ChassisRotation{{
				From: packet.Identity{Subtype: 7, Value: "old-b"},
				To:   packet.Identity{Subtype: 7, Value: "b"}, EffectiveGeneration: eff,
			}},
		}
		if _, err := table.Apply(obs("a", "eth1", "old-b", "eth9", 1)); err != nil {
			t.Fatal(err)
		}
		if _, err := table.Apply(obs("b", "eth9", "a", "eth1", 1)); err != nil {
			t.Fatal(err)
		}
		snap := table.Snapshot(at.Add(time.Second))
		online := topology.Reconcile(snap, inv)
		cold := ColdReconcile(snap, inv)
		if diffs := Compare(online, cold); len(diffs) != 0 {
			t.Fatalf("eff=%d online/cold mismatch: %#v", eff, diffs)
		}
		if err := Check(snap, online, inv); err != nil {
			t.Fatalf("eff=%d check: %v", eff, err)
		}
		// Audit must also be clean, including the bilateral direction invariant
		// that now reads the physical evidence projection.
		if report := Audit(snap, online, inv); report.Error() != nil {
			t.Fatalf("eff=%d audit: %v violations=%#v", eff, report.Error(), report.Violations)
		}
	}
}
