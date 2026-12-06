package topology

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func trackInventory() Inventory {
	return Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
}

func observe(t *testing.T, table *neighbor.Table, agent, local, remoteChassis, remotePort string, seq uint64, at time.Time) {
	t.Helper()
	_, err := table.Apply(packet.Observation{
		Agent: agent, LocalPort: local,
		Chassis: packet.Identity{Subtype: 7, Value: remoteChassis},
		Port:    packet.Identity{Subtype: 5, Value: remotePort},
		TTL:     30 * time.Second, Sequence: seq, ReceivedAt: at,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func viewOf(t *testing.T, table *neighbor.Table, inv Inventory, at time.Time) View {
	t.Helper()
	return Reconcile(table.Snapshot(at), inv)
}

func linkFor(view View, a, b string) (Link, bool) {
	for _, link := range view.Links {
		if (link.A.Key() == a && link.B.Key() == b) || (link.A.Key() == b && link.B.Key() == a) {
			return link, true
		}
	}
	return Link{}, false
}

func hasReasons(link Link, reason string) bool {
	for _, r := range link.Reasons {
		if r == reason {
			return true
		}
	}
	return false
}

func TestSingleSidedNewLocationKeepsOldBilateralPending(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := trackInventory()
	observe(t, table, "a", "eth1", "b", "eth9", 1, at)
	observe(t, table, "b", "eth9", "a", "eth1", 1, at)
	old, ok := linkFor(viewOf(t, table, inv, at), "7:a/eth1", "7:b/eth9")
	if !ok || old.State != Bilateral || old.Pending {
		t.Fatalf("expected stable bilateral, got %#v", old)
	}

	// The remote endpoint now appears on a new local port, single-sided.
	observe(t, table, "c", "eth2", "b", "eth9", 1, at.Add(time.Second))
	view := viewOf(t, table, inv, at.Add(time.Second))
	oldAfter, ok := linkFor(view, "7:a/eth1", "7:b/eth9")
	if !ok {
		t.Fatal("old bilateral link was deleted")
	}
	if oldAfter.State != Bilateral || !oldAfter.Pending {
		t.Fatalf("old link should be bilateral and pending, got %#v", oldAfter)
	}
	if !hasReasons(oldAfter, "awaiting-reverse-observation") {
		t.Fatalf("pending reason missing: %#v", oldAfter.Reasons)
	}
	newClaim, ok := linkFor(view, "7:c/eth2", "7:b/eth9")
	if !ok || newClaim.State != SingleSided || !newClaim.Superseded {
		t.Fatalf("new claim should be single-sided and superseded, got %#v", newClaim)
	}
}

func TestNewLocationBilateralCompletesMove(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := trackInventory()
	observe(t, table, "a", "eth1", "b", "eth9", 1, at)
	observe(t, table, "b", "eth9", "a", "eth1", 1, at)
	old := viewOf(t, table, inv, at)

	observe(t, table, "c", "eth2", "b", "eth9", 1, at.Add(time.Second))
	candidate := viewOf(t, table, inv, at.Add(time.Second))
	moves := DetectMoves(old, candidate)
	if len(moves) != 1 || moves[0].State != MoveCandidate {
		t.Fatalf("expected candidate move, got %#v", moves)
	}
	if moves[0].FromLink == "" || moves[0].ToLink == "" {
		t.Fatalf("candidate should name both links: %#v", moves[0])
	}

	// Reverse observation from b on the new port completes the move.
	observe(t, table, "b", "eth9", "c", "eth2", 2, at.Add(2*time.Second))
	confirmed := viewOf(t, table, inv, at.Add(2*time.Second))
	moves = DetectMoves(candidate, confirmed)
	if len(moves) != 1 || moves[0].State != MoveConfirmed {
		t.Fatalf("expected confirmed move, got %#v", moves)
	}
	newLink, ok := linkFor(confirmed, "7:c/eth2", "7:b/eth9")
	if !ok || newLink.State != Bilateral || newLink.Pending || newLink.Superseded {
		t.Fatalf("new link should be clean bilateral, got %#v", newLink)
	}
	// The old link should survive only as evidence of a departed location.
	if oldLink, ok := linkFor(confirmed, "7:a/eth1", "7:b/eth9"); ok {
		if oldLink.State == Bilateral {
			t.Fatalf("old location is still bilateral: %#v", oldLink)
		}
	}
}

func TestCompletedMoveNotPulledBackByStaleRefresh(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := trackInventory()
	observe(t, table, "a", "eth1", "b", "eth9", 1, at)
	observe(t, table, "b", "eth9", "a", "eth1", 1, at)
	observe(t, table, "c", "eth2", "b", "eth9", 1, at.Add(time.Second))
	observe(t, table, "b", "eth9", "c", "eth2", 2, at.Add(2*time.Second))
	confirmed := viewOf(t, table, inv, at.Add(2*time.Second))
	tracker := NewMoveTracker()
	primer := NewMoveTracker()
	_ = primer
	tracker.Detect(oldView(t), confirmed, TerminalEnds(table.Snapshot(at.Add(2*time.Second))))

	// A delayed refresh arrives from the old port after the move completed.
	observe(t, table, "a", "eth1", "b", "eth9", 2, at.Add(3*time.Second))
	refreshed := viewOf(t, table, inv, at.Add(3*time.Second))

	// The tracker knows a/eth1 departed, so a refresh cannot reopen a move.
	moves := tracker.Detect(confirmed, refreshed, nil)
	if len(moves) != 0 {
		t.Fatalf("stale refresh produced a move: %#v", moves)
	}
	// The completed move remains: b/eth9 still shows exactly one bilateral
	// owner, the new location.
	if link, ok := linkFor(refreshed, "7:c/eth2", "7:b/eth9"); !ok || link.State != Bilateral {
		t.Fatalf("new bilateral link lost authority: %#v", link)
	}
	if link, ok := linkFor(refreshed, "7:a/eth1", "7:b/eth9"); ok && link.State == Bilateral {
		t.Fatalf("stale refresh restored a bilateral old link: %#v", link)
	}
}

func oldView(t *testing.T) View {
	t.Helper()
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := trackInventory()
	observe(t, table, "a", "eth1", "b", "eth9", 1, at)
	observe(t, table, "b", "eth9", "a", "eth1", 1, at)
	return viewOf(t, table, inv, at)
}

func TestTrackerExplainsExpiryAndWithdrawal(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	inv := trackInventory()

	// Expiry path: the old direction expires before the new location confirms.
	expired := neighbor.NewTable()
	observe(t, expired, "a", "eth1", "b", "eth9", 1, at)
	observe(t, expired, "b", "eth9", "a", "eth1", 1, at)
	tracker := NewMoveTracker()
	tracker.Observe(viewOf(t, expired, inv, at), nil)
	expired.Expire(at.Add(31 * time.Second))
	// New location confirms after the old link expired.
	observe(t, expired, "c", "eth2", "b", "eth9", 1, at.Add(40*time.Second))
	observe(t, expired, "b", "eth9", "c", "eth2", 2, at.Add(41*time.Second))
	snap := expired.Snapshot(at.Add(42 * time.Second))
	moves := tracker.Observe(Reconcile(snap, inv), TerminalEnds(snap))
	if len(moves) != 1 || moves[0].State != MoveConfirmed {
		t.Fatalf("expected one confirmed expiry move, got %#v", moves)
	}
	if moves[0].OldEnded != EndExpired {
		t.Fatalf("old end should be expiry, got %q reasons %v", moves[0].OldEnded, moves[0].Reasons)
	}

	// Withdrawal path.
	withdrawn := neighbor.NewTable()
	observe(t, withdrawn, "a", "eth1", "b", "eth9", 1, at)
	observe(t, withdrawn, "b", "eth9", "a", "eth1", 1, at)
	tracker2 := NewMoveTracker()
	tracker2.Observe(viewOf(t, withdrawn, inv, at), nil)
	withdraw := at.Add(time.Second)
	withdrawn.Withdraw("a", "eth1", "operator", 2, withdraw)
	observe(t, withdrawn, "c", "eth2", "b", "eth9", 1, withdraw)
	observe(t, withdrawn, "b", "eth9", "c", "eth2", 2, withdraw.Add(time.Second))
	snap = withdrawn.Snapshot(withdraw.Add(2 * time.Second))
	moves = tracker2.Observe(Reconcile(snap, inv), TerminalEnds(snap))
	if len(moves) != 1 || moves[0].State != MoveConfirmed || moves[0].OldEnded != EndWithdrawn {
		t.Fatalf("expected confirmed withdrawal move, got %#v", moves)
	}
}

func TestTwoFreshClaimsConflict(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := trackInventory()
	observe(t, table, "a", "eth1", "b", "eth9", 1, at)
	observe(t, table, "b", "eth9", "a", "eth1", 1, at)
	before := viewOf(t, table, inv, at)

	// Both new locations claim b/eth9 single-sided at once.
	observe(t, table, "c", "eth2", "b", "eth9", 1, at.Add(time.Second))
	observe(t, table, "a", "eth3", "b", "eth9", 2, at.Add(time.Second))
	after := viewOf(t, table, inv, at.Add(time.Second))

	moves := DetectMoves(before, after)
	var found bool
	for _, move := range moves {
		if move.RemoteEndpoint == "7:b/eth9" && move.State == MoveConflict {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected conflict for two claims, got %#v", moves)
	}
	// No bilateral link may be chosen from ambiguous single-sided claims.
	for _, link := range after.Links {
		if link.State == Bilateral && hasReasons(link, "awaiting-reverse-observation") && !link.Pending {
			t.Fatalf("inconsistent pending link %#v", link)
		}
	}
}

func TestTrackerReportsCandidateOnce(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := trackInventory()
	observe(t, table, "a", "eth1", "b", "eth9", 1, at)
	observe(t, table, "b", "eth9", "a", "eth1", 1, at)
	tracker := NewMoveTracker()
	v0 := viewOf(t, table, inv, at)
	tracker.Observe(v0, nil)

	observe(t, table, "c", "eth2", "b", "eth9", 1, at.Add(time.Second))
	v1 := viewOf(t, table, inv, at.Add(time.Second))
	if moves := tracker.Observe(v1, nil); len(moves) != 1 || moves[0].State != MoveCandidate {
		t.Fatalf("first observation should report candidate: %#v", moves)
	}
	// A refresh of the new claim's deadline while still pending is not a new
	// transition.
	observe(t, table, "c", "eth2", "b", "eth9", 2, at.Add(2*time.Second))
	v2 := viewOf(t, table, inv, at.Add(2*time.Second))
	if moves := tracker.Observe(v2, nil); len(moves) != 0 {
		t.Fatalf("persistent candidate should not repeat: %#v", moves)
	}
}
