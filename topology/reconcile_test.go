package topology

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func inventory() Inventory {
	return Inventory{Agents: map[string]Agent{"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}, PortAliases: map[string][]string{"eth1": {"ethernet1"}}}, "b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}, PortAliases: map[string][]string{"eth9": {"ethernet9"}}}}}
}
func add(t *testing.T, table *neighbor.Table, agent, local, remoteChassis, remotePort string, seq uint64) {
	t.Helper()
	_, err := table.Apply(packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remoteChassis}, Port: packet.Identity{Subtype: 5, Value: remotePort}, TTL: 30 * time.Second, Sequence: seq, ReceivedAt: time.Unix(100, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
}
func TestSingleThenBilateral(t *testing.T) {
	table := neighbor.NewTable()
	add(t, table, "a", "ethernet1", "b", "eth9", 1)
	v := Reconcile(table.Snapshot(time.Unix(101, 0).UTC()), inventory(), nil)
	if len(v.Links) != 1 || v.Links[0].State != SingleSided {
		t.Fatalf("unexpected single view %#v", v)
	}
	add(t, table, "b", "ethernet9", "a", "eth1", 1)
	v = Reconcile(table.Snapshot(time.Unix(101, 0).UTC()), inventory(), nil)
	if len(v.Links) != 1 || v.Links[0].State != Bilateral || len(v.Links[0].Evidence) != 2 {
		t.Fatalf("unexpected bilateral view %#v", v)
	}
}
func TestDualHomeConflict(t *testing.T) {
	inv := inventory()
	inv.Agents["c"] = Agent{Chassis: packet.Identity{Subtype: 7, Value: "c"}}
	table := neighbor.NewTable()
	add(t, table, "a", "eth1", "b", "eth9", 1)
	add(t, table, "c", "eth7", "b", "eth9", 1)
	v := Reconcile(table.Snapshot(time.Unix(101, 0).UTC()), inv, nil)
	for _, l := range v.Links {
		if l.State != Conflicted {
			t.Fatalf("expected conflict: %#v", l)
		}
	}
}
