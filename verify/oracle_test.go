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

func TestOracleMatchesOnlineWithMirrors(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"a":        {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b":        {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"a-mirror": {Authority: topology.AuthorityMirror, MirrorOf: "a"},
		"b-mirror": {Authority: topology.AuthorityMirror, MirrorOf: "b"},
	}}
	table := neighbor.NewTable()
	apply := func(agent, local, chassis, port string, authority packet.Authority, seq uint64) {
		_, err := table.Apply(packet.Observation{
			Agent: agent, LocalPort: local,
			Chassis: packet.Identity{Subtype: 7, Value: chassis},
			Port:    packet.Identity{Subtype: 5, Value: port},
			TTL:     30 * time.Second, Sequence: seq, ReceivedAt: at, Authority: authority,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	apply("a", "eth1", "b", "eth9", packet.AuthorityPrimary, 1)
	apply("b", "eth9", "a", "eth1", packet.AuthorityPrimary, 1)
	apply("a-mirror", "eth1", "b", "eth8", packet.AuthorityMirror, 1) // contradicting
	apply("b-mirror", "eth9", "a", "eth1", packet.AuthorityMirror, 1) // agreeing

	snap := table.Snapshot(at.Add(time.Second))
	online := topology.Reconcile(snap, inv)
	reference := ColdReconcile(snap, inv)
	if diff := Compare(online, reference); len(diff) != 0 {
		t.Fatalf("oracle differs with mirrors %#v", diff)
	}
	if len(online.Suppressed) != 1 || len(reference.Suppressed) != 1 {
		t.Fatalf("suppression not reproduced by reference: online=%d reference=%d",
			len(online.Suppressed), len(reference.Suppressed))
	}
}

func TestOraclePendingAfterPrimaryLoss(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"a":        {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b":        {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"a-mirror": {Authority: topology.AuthorityMirror, MirrorOf: "a"},
		"b-mirror": {Authority: topology.AuthorityMirror, MirrorOf: "b"},
	}}
	table := neighbor.NewTable()
	add := func(agent, local, chassis, port string, authority packet.Authority, ttl time.Duration) {
		_, err := table.Apply(packet.Observation{
			Agent: agent, LocalPort: local,
			Chassis: packet.Identity{Subtype: 7, Value: chassis},
			Port:    packet.Identity{Subtype: 5, Value: port},
			TTL:     ttl, Sequence: 1, ReceivedAt: at, Authority: authority,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	add("a", "eth1", "b", "eth9", packet.AuthorityPrimary, 10*time.Second)
	add("b", "eth9", "a", "eth1", packet.AuthorityPrimary, 10*time.Second)
	add("a-mirror", "eth1", "b", "eth9", packet.AuthorityMirror, 40*time.Second)
	add("b-mirror", "eth9", "a", "eth1", packet.AuthorityMirror, 40*time.Second)
	now := at.Add(11 * time.Second)
	snap := table.Snapshot(now)
	online := topology.Reconcile(snap, inv)
	reference := ColdReconcile(snap, inv)
	if diff := Compare(online, reference); len(diff) != 0 {
		t.Fatalf("oracle differs after primary loss %#v", diff)
	}
	if online.Links[0].State != topology.PendingConfirmation {
		t.Fatalf("online state %q", online.Links[0].State)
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
