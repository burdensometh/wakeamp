package wakeamp

import (
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

func inv() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}}, "b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}}}}
}
func serviceObs(agent, local, remote, rport string, seq uint64, at time.Time) packet.Observation {
	return packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: rport}, TTL: 10 * time.Second, Sequence: seq, ReceivedAt: at}
}
func TestEndToEndMoveExpiryAndReopen(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	svc, err := New(Options{Clock: clock, Inventory: inv(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyObservation(serviceObs("a", "eth1", "b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyObservation(serviceObs("b", "eth9", "a", "eth1", 1, at)); err != nil {
		t.Fatal(err)
	}
	v := svc.View()
	if len(v.Links) != 1 || v.Links[0].State != topology.Bilateral {
		t.Fatalf("bad link %#v", v)
	}
	base := v.Generation
	if _, err := svc.Advance(11 * time.Second); err != nil {
		t.Fatal(err)
	}
	if len(svc.View().Links) != 0 {
		t.Fatalf("expired links remain")
	}
	changes, err := svc.Diff(base)
	if err != nil || len(changes) != 1 || changes[0].Kind != "removed" {
		t.Fatalf("bad diff %#v %v", changes, err)
	}
	if err := svc.Save(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(Options{Clock: clock, Inventory: inv(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if len(reopened.View().Links) != 0 {
		t.Fatalf("reopen resurrected expired link")
	}
	if err := reopened.Verify(); err != nil {
		t.Fatal(err)
	}
}

func moveInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
}

func linkBetween(view topology.View, x, y string) (topology.Link, bool) {
	for _, link := range view.Links {
		if (link.A.Key() == x && link.B.Key() == y) || (link.A.Key() == y && link.B.Key() == x) {
			return link, true
		}
	}
	return topology.Link{}, false
}

func TestMoveLifecyclePendingConfirmAndStaleRefresh(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	svc, err := New(Options{Clock: clock, Inventory: moveInventory(), StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	apply := func(agent, local, remote, rport string, seq uint64) {
		t.Helper()
		if _, err := svc.ApplyObservation(packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: rport}, TTL: 60 * time.Second, Sequence: seq, ReceivedAt: clock.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	// Establish old bilateral a/eth1 <-> b/eth9.
	apply("a", "eth1", "b", "eth9", 1)
	apply("b", "eth9", "a", "eth1", 1)
	if link, ok := linkBetween(svc.View(), "7:a/eth1", "7:b/eth9"); !ok || link.State != topology.Bilateral || link.Pending {
		t.Fatalf("expected stable bilateral, got %#v", link)
	}

	// New single-sided claim appears at c/eth2. Old link stays, pending.
	if _, err := svc.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	apply("c", "eth2", "b", "eth9", 1)
	view := svc.View()
	oldLink, ok := linkBetween(view, "7:a/eth1", "7:b/eth9")
	if !ok || !oldLink.Pending {
		t.Fatalf("old link not retained pending: %#v", oldLink)
	}
	newLink, ok := linkBetween(view, "7:c/eth2", "7:b/eth9")
	if !ok || !newLink.Superseded {
		t.Fatalf("new claim should be superseded: %#v", newLink)
	}
	_, moves := svc.Moves()
	if len(moves) == 0 || moves[len(moves)-1].State != topology.MoveCandidate {
		t.Fatalf("expected candidate move, got %#v", moves)
	}

	// Reverse evidence from b completes the move.
	if _, err := svc.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	apply("b", "eth9", "c", "eth2", 2)
	view = svc.View()
	confirmed, ok := linkBetween(view, "7:c/eth2", "7:b/eth9")
	if !ok || confirmed.State != topology.Bilateral || confirmed.Pending {
		t.Fatalf("move not confirmed: %#v", confirmed)
	}
	_, moves = svc.Moves()
	if len(moves) == 0 || moves[len(moves)-1].State != topology.MoveConfirmed {
		t.Fatalf("expected confirmed move, got %#v", moves)
	}

	// A delayed refresh arrives from the old port. It must not reopen the move.
	if _, err := svc.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	apply("a", "eth1", "b", "eth9", 2)
	view = svc.View()
	after, ok := linkBetween(view, "7:c/eth2", "7:b/eth9")
	if !ok || after.State != topology.Bilateral || after.Pending {
		t.Fatalf("stale refresh disturbed confirmed move: %#v", after)
	}
	if stale, ok := linkBetween(view, "7:a/eth1", "7:b/eth9"); ok && stale.State == topology.Bilateral {
		t.Fatalf("stale refresh restored a bilateral old link: %#v", stale)
	}
	if _, ok := linkBetween(view, "7:a/eth1", "7:b/eth9"); ok {
		// The stale claim is retained as evidence but superseded.
		stale, _ := linkBetween(view, "7:a/eth1", "7:b/eth9")
		if !stale.Superseded {
			t.Fatalf("stale claim should be superseded: %#v", stale)
		}
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("verify after stale refresh: %v", err)
	}
	report := svc.Audit()
	if err := report.Error(); err != nil {
		t.Fatalf("audit after stale refresh: %v", err)
	}
}

func TestMoveExplainsExpiryAndWithdrawal(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	svc, err := New(Options{Clock: clock, Inventory: moveInventory(), StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	apply := func(agent, local, remote, rport string, seq uint64) {
		t.Helper()
		if _, err := svc.ApplyObservation(packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: rport}, TTL: 10 * time.Second, Sequence: seq, ReceivedAt: clock.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	apply("a", "eth1", "b", "eth9", 1)
	apply("b", "eth9", "a", "eth1", 1)
	if _, err := svc.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	// Explicit withdrawal of the old local direction.
	if _, err := svc.Withdraw("a", "eth1", "operator", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Advance(time.Second); err != nil {
		t.Fatal(err)
	}

	// A fresh bilateral link appears at c/eth2. The old direction is withdrawn.
	apply("c", "eth2", "b", "eth9", 1)
	apply("b", "eth9", "c", "eth2", 2)
	_, moves := svc.Moves()
	if len(moves) == 0 {
		t.Fatal("no move detected after withdrawal and replacement")
	}
	last := moves[len(moves)-1]
	if last.State != topology.MoveConfirmed {
		t.Fatalf("expected confirmed move, got %#v", last)
	}
	if last.OldEnded != topology.EndWithdrawn {
		t.Fatalf("old end should be withdrawal, got %q (reasons %v)", last.OldEnded, last.Reasons)
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("verify: %v", err)
	}
}
