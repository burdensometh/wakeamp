package topology

import (
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func randInventory() Inventory {
	return Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}, PortAliases: map[string][]string{"eth1": {"ethernet1"}}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}, PortAliases: map[string][]string{"eth9": {"ethernet9"}}},
		"d": {Chassis: packet.Identity{Subtype: 7, Value: "d"}},
	}}
}

// TestReconcilerMatchesFullReconcile drives a neighbor table through random
// observations, withdrawals, expirations and silent deadline passages. After
// every step the incrementally maintained view must equal a full Reconcile of
// the same snapshot.
func TestReconcilerMatchesFullReconcile(t *testing.T) {
	for _, seed := range []int64{20261206, 1, 999983} {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			reconcilerMatchesFullReconcile(t, seed)
		})
	}
}

func reconcilerMatchesFullReconcile(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	inventory := randInventory()
	agents := []string{"a", "b", "c", "d", "ghost"}
	ports := []string{"eth1", "ethernet1", "eth2", "eth9", "ethernet9", "eth3"}
	remotes := []string{"a", "b", "c", "d", "z"}
	remotePorts := []string{"eth1", "eth2", "eth9", "eth3"}
	aggs := []string{"", "", "agg-1", "agg-2"}
	ttls := []time.Duration{0, 5 * time.Second, 30 * time.Second, 5 * time.Minute}

	table := neighbor.NewTable()
	now := time.Unix(1_000_000, 0).UTC()
	seqs := map[string]uint64{}
	reconciler := NewReconciler(table.Snapshot(now), inventory)

	assertEqual := func(step int) {
		t.Helper()
		snap := table.Snapshot(now)
		changes := table.ChangesAfter(reconciler.Generation())
		view, ok := reconciler.Apply(snap, changes)
		if !ok {
			t.Fatalf("step %d: reconciler rejected a complete change record", step)
		}
		want := Reconcile(snap, inventory)
		if !reflect.DeepEqual(view, want) {
			t.Fatalf("step %d: incremental view differs from full reconcile\n got: %#v\nwant: %#v", step, view, want)
		}
		if step%37 == 0 {
			rebuilt := NewReconciler(snap, inventory)
			if !reflect.DeepEqual(rebuilt.View(), want) {
				t.Fatalf("step %d: rebuilt reconciler differs from full reconcile", step)
			}
		}
	}

	for step := 0; step < 1000; step++ {
		switch rng.Intn(10) {
		case 0, 1, 2, 3, 4, 5: // observe or refresh one port
			o := packet.Observation{
				Agent:         agents[rng.Intn(len(agents))],
				LocalPort:     ports[rng.Intn(len(ports))],
				Chassis:       packet.Identity{Subtype: 7, Value: remotes[rng.Intn(len(remotes))]},
				Port:          packet.Identity{Subtype: 5, Value: remotePorts[rng.Intn(len(remotePorts))]},
				TTL:           ttls[rng.Intn(len(ttls))],
				ReceivedAt:    now,
				AggregationID: aggs[rng.Intn(len(aggs))],
			}
			key := o.SourceKey()
			seqs[key]++
			o.Sequence = seqs[key]
			if _, err := table.Apply(o); err != nil {
				t.Fatalf("step %d: apply: %v", step, err)
			}
		case 6, 7: // withdraw a previously observed port
			keys := make([]string, 0, len(seqs))
			for key := range seqs {
				keys = append(keys, key)
			}
			if len(keys) == 0 {
				continue
			}
			key := keys[rng.Intn(len(keys))]
			parts := strings.SplitN(key, "/", 2)
			seqs[key]++
			if _, err := table.Withdraw(parts[0], parts[1], "test", seqs[key], now); err != nil {
				t.Fatalf("step %d: withdraw: %v", step, err)
			}
		case 8: // advance time without expiring: deadlines pass silently
			now = now.Add(time.Duration(rng.Intn(20)) * time.Second)
		case 9: // advance time and expire due entries
			now = now.Add(time.Duration(rng.Intn(20)) * time.Second)
			table.Expire(now)
		}
		assertEqual(step)
	}
}

// TestReconcilerRejectsGappedChanges makes sure an incomplete change record is
// refused without mutating the reconciler, so the caller can fall back to a
// full rebuild.
func TestReconcilerRejectsGappedChanges(t *testing.T) {
	inventory := randInventory()
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	add := func(agent, local, remote, remotePort string, seq uint64) {
		t.Helper()
		_, err := table.Apply(packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: remotePort}, TTL: time.Hour, Sequence: seq, ReceivedAt: at})
		if err != nil {
			t.Fatal(err)
		}
	}
	add("a", "eth1", "b", "eth9", 1)
	add("b", "eth9", "a", "eth1", 1)
	reconciler := NewReconciler(table.Snapshot(at), inventory)
	if reconciler.Generation() != 2 {
		t.Fatalf("unexpected start generation %d", reconciler.Generation())
	}
	add("a", "eth1", "b", "eth9", 2) // generation 3
	snap := table.Snapshot(at)

	// No records at all for a generation that moved.
	if _, ok := reconciler.Apply(snap, nil); ok {
		t.Fatal("accepted a missing change record")
	}
	// A record that skips a generation.
	gap := []neighbor.Change{{Generation: 3, Kind: "apply", Key: "a/eth1"}, {Generation: 5, Kind: "apply", Key: "b/eth9"}}
	skipped := neighbor.Snapshot{Generation: 5, At: at}
	if _, ok := reconciler.Apply(skipped, gap); ok {
		t.Fatal("accepted a gapped change record")
	}
	// A record from the future must not rewind the reconciler either.
	if _, ok := reconciler.Apply(neighbor.Snapshot{Generation: 1, At: at}, nil); ok {
		t.Fatal("accepted a snapshot behind the reconciler")
	}
	if reconciler.Generation() != 2 {
		t.Fatalf("reconciler mutated by rejected applies: generation %d", reconciler.Generation())
	}
	// The trustworthy record still applies cleanly afterwards.
	view, ok := reconciler.Apply(snap, table.ChangesAfter(2))
	if !ok {
		t.Fatal("rejected the trustworthy change record")
	}
	if want := Reconcile(snap, inventory); !reflect.DeepEqual(view, want) {
		t.Fatalf("view after fallback path differs\n got: %#v\nwant: %#v", view, want)
	}
}

// TestReconcilerDerivesOnlyAffectedLinks builds a 4096-port fabric and checks
// that refreshing one port recomputes only the links touching it while the
// published view stays identical to a full Reconcile.
func TestReconcilerDerivesOnlyAffectedLinks(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inventory := Inventory{Agents: map[string]Agent{}}
	pairs := 2048
	agentName := func(i int) string { return fmt.Sprintf("sw-%05d", i) }
	for i := 0; i < pairs; i++ {
		left := agentName(2 * i)
		right := agentName(2*i + 1)
		inventory.Agents[left] = Agent{Chassis: packet.Identity{Subtype: 7, Value: left}}
		inventory.Agents[right] = Agent{Chassis: packet.Identity{Subtype: 7, Value: right}}
		for _, o := range []packet.Observation{
			{Agent: left, LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: right}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: 1, ReceivedAt: at},
			{Agent: right, LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: left}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: 1, ReceivedAt: at},
		} {
			if _, err := table.Apply(o); err != nil {
				t.Fatal(err)
			}
		}
	}
	snap := table.Snapshot(at)
	reconciler := NewReconciler(snap, inventory)
	if reconciler.LastDerived() != pairs {
		t.Fatalf("full build derived %d links, want %d", reconciler.LastDerived(), pairs)
	}
	if got := len(reconciler.View().Links); got != pairs {
		t.Fatalf("full build produced %d links, want %d", got, pairs)
	}

	// Refresh a single port with a newer sequence.
	before := reconciler.Generation()
	refresh := packet.Observation{Agent: agentName(0), LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: agentName(1)}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: 2, ReceivedAt: at}
	if _, err := table.Apply(refresh); err != nil {
		t.Fatal(err)
	}
	next := table.Snapshot(at)
	view, ok := reconciler.Apply(next, table.ChangesAfter(before))
	if !ok {
		t.Fatal("rejected trustworthy refresh record")
	}
	if reconciler.LastDerived() == 0 || reconciler.LastDerived() > 4 {
		t.Fatalf("single-port refresh recomputed %d of %d links", reconciler.LastDerived(), pairs)
	}
	if want := Reconcile(next, inventory); !reflect.DeepEqual(view, want) {
		t.Fatal("incremental refresh differs from full reconcile")
	}
}

// BenchmarkSinglePortRefresh contrasts a full Reconcile with an incremental
// Reconciler.Apply for one refreshed port in a 4096-port fabric.
func BenchmarkSinglePortRefresh(b *testing.B) {
	at := time.Unix(100, 0).UTC()
	build := func(b *testing.B) (*neighbor.Table, Inventory) {
		b.Helper()
		table := neighbor.NewTable()
		inventory := Inventory{Agents: map[string]Agent{}}
		for i := 0; i < 2048; i++ {
			left := fmt.Sprintf("sw-%05d", 2*i)
			right := fmt.Sprintf("sw-%05d", 2*i+1)
			inventory.Agents[left] = Agent{Chassis: packet.Identity{Subtype: 7, Value: left}}
			inventory.Agents[right] = Agent{Chassis: packet.Identity{Subtype: 7, Value: right}}
			for _, o := range []packet.Observation{
				{Agent: left, LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: right}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: 1, ReceivedAt: at},
				{Agent: right, LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: left}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: 1, ReceivedAt: at},
			} {
				if _, err := table.Apply(o); err != nil {
					b.Fatal(err)
				}
			}
		}
		return table, inventory
	}
	refresh := func(table *neighbor.Table, seq uint64) neighbor.Snapshot {
		o := packet.Observation{Agent: "sw-00000", LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: "sw-00001"}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: seq, ReceivedAt: at}
		if _, err := table.Apply(o); err != nil {
			b.Fatal(err)
		}
		return table.Snapshot(at)
	}
	b.Run("full-reconcile", func(b *testing.B) {
		table, inventory := build(b)
		b.ResetTimer()
		for n := 0; n < b.N; n++ {
			b.StopTimer()
			snap := refresh(table, uint64(n+2))
			b.StartTimer()
			_ = Reconcile(snap, inventory)
		}
	})
	b.Run("incremental-apply", func(b *testing.B) {
		table, inventory := build(b)
		reconciler := NewReconciler(table.Snapshot(at), inventory)
		b.ResetTimer()
		for n := 0; n < b.N; n++ {
			b.StopTimer()
			snap := refresh(table, uint64(n+2))
			changes := table.ChangesAfter(reconciler.Generation())
			b.StartTimer()
			if _, ok := reconciler.Apply(snap, changes); !ok {
				b.Fatal("reconciler rejected a complete change record")
			}
		}
	})
}
