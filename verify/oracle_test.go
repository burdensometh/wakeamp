package verify

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/topology"
)

func TestOracleMatchesOnline(t *testing.T) {
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	rows := []packet.Observation{{Agent: "a", LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: "b"}, Port: packet.Identity{Subtype: 5, Value: "eth9"}, TTL: 30 * time.Second, Sequence: 1, ReceivedAt: at}, {Agent: "b", LocalPort: "eth9", Chassis: packet.Identity{Subtype: 7, Value: "a"}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: 30 * time.Second, Sequence: 1, ReceivedAt: at}}
	for _, o := range rows {
		if _, err := table.Apply(o); err != nil {
			t.Fatal(err)
		}
	}
	inv := topology.Inventory{Agents: map[string]topology.Agent{"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}}, "b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}}}}
	snap := table.Snapshot(at.Add(time.Second))
	online := topology.Reconcile(snap, inv)
	if diff := Compare(online, ColdReconcile(snap, inv)); len(diff) != 0 {
		t.Fatalf("oracle differs %#v", diff)
	}
}

func BenchmarkLargeFabricReconcile(b *testing.B) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := topology.Inventory{Agents: map[string]topology.Agent{}}
	for i := 0; i < 2048; i++ {
		left := string(rune(0x400 + i))
		right := string(rune(0x1400 + i))
		inv.Agents[left] = topology.Agent{Chassis: packet.Identity{Subtype: 7, Value: left}}
		inv.Agents[right] = topology.Agent{Chassis: packet.Identity{Subtype: 7, Value: right}}
		table.Apply(packet.Observation{Agent: left, LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: right}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: 1, ReceivedAt: at})
		table.Apply(packet.Observation{Agent: right, LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: left}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: 1, ReceivedAt: at})
	}
	snap := table.Snapshot(at)
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		_ = topology.Reconcile(snap, inv)
	}
}

func TestOracleMatchesPendingAndSuperseded(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
	apply := func(agent, local, remote, rport string, at time.Time) {
		t.Helper()
		if _, err := table.Apply(packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: rport}, TTL: time.Hour, Sequence: 1, ReceivedAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	apply("a", "eth1", "b", "eth9", at)
	apply("b", "eth9", "a", "eth1", at)
	apply("c", "eth2", "b", "eth9", at.Add(time.Second))

	snap := table.Snapshot(at.Add(2 * time.Second))
	online := topology.Reconcile(snap, inv)
	if diff := Compare(online, ColdReconcile(snap, inv)); len(diff) != 0 {
		t.Fatalf("oracle differs on pending view %#v", diff)
	}

	// Stale-refresh: c/eth2 departed, so its later claim is superseded via the
	// predicate and must not make b/eth9's new authority pending.
	stale := func(remote, local string) bool { return remote == "7:b/eth9" && local == "7:c/eth2" }
	onlineStale := topology.ReconcileWith(snap, inv, stale)
	if diff := Compare(onlineStale, ColdReconcileWith(snap, inv, stale)); len(diff) != 0 {
		t.Fatalf("oracle differs with staleness %#v", diff)
	}
}
