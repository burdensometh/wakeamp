package topology

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

// Local unit tests for the maintenance retention projection and move
// continuity rules. Names carry the MaintLocal prefix to avoid collisions.

func maintLocalInventory() Inventory {
	return Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
}

func maintLocalExpiredPair(t0 time.Time, ttl time.Duration) neighbor.Snapshot {
	deadline := t0.Add(ttl)
	mk := func(agent, port, remote, rport string, seq uint64, status neighbor.Status, updatedAt time.Time) neighbor.Entry {
		return neighbor.Entry{
			Observation: packet.Observation{
				Agent:      agent,
				LocalPort:  port,
				Chassis:    packet.Identity{Subtype: 7, Value: remote},
				Port:       packet.Identity{Subtype: 5, Value: rport},
				TTL:        ttl,
				Sequence:   seq,
				ReceivedAt: t0,
			},
			Status:           status,
			Deadline:         deadline,
			UpdatedAt:        updatedAt,
			Generation:       seq,
			WithdrawalReason: map[neighbor.Status]string{neighbor.Expired: "ttl-expired", neighbor.Withdrawn: "ttl-zero"}[status],
		}
	}
	return neighbor.Snapshot{
		Generation: 4,
		At:         t0.Add(11 * time.Second),
		Entries: []neighbor.Entry{
			mk("a", "eth1", "b", "eth9", 1, neighbor.Expired, t0.Add(11*time.Second)),
			mk("b", "eth9", "a", "eth1", 1, neighbor.Expired, t0.Add(11*time.Second)),
		},
	}
}

func TestMaintLocal_ProjectionStatesAndDeadline(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0).UTC()
	ttl := 10 * time.Second
	retention := time.Minute
	snap := maintLocalExpiredPair(t0, ttl)
	inv := maintLocalInventory()

	v := ReconcileWithOptions(snap, inv, ReconcileOptions{MaintenanceRetention: retention})
	if len(v.Links) != 1 {
		t.Fatalf("want 1 retained link, got %#v", v.Links)
	}
	l := v.Links[0]
	if l.State != Maintenance {
		t.Fatalf("state=%q want %q", l.State, Maintenance)
	}
	if len(l.Evidence) != 2 {
		t.Fatalf("evidence=%d want 2", len(l.Evidence))
	}
	wantUntil := t0.Add(ttl + retention)
	if l.MaintenanceUntil == nil || !l.MaintenanceUntil.Equal(wantUntil) {
		t.Fatalf("until=%v want %v", l.MaintenanceUntil, wantUntil)
	}

	// Every option-packaging style must enable the same window.
	styles := []View{
		Reconcile(snap, inv, ReconcileOptions{MaintenanceRetention: retention}),
		Reconcile(snap, inv, &ReconcileOptions{MaintenanceRetention: retention}),
		Reconcile(snap, inv, WithMaintenanceRetention(retention)),
		Reconcile(snap, inv, retention),
	}
	for i, sv := range styles {
		if len(sv.Links) != 1 || sv.Links[0].State != Maintenance {
			t.Fatalf("option style %d produced %#v", i, sv.Links)
		}
	}

	// Default two-argument call keeps legacy immediate-expiry behavior.
	if legacy := Reconcile(snap, inv); len(legacy.Links) != 0 {
		t.Fatalf("default reconcile retained expired link: %#v", legacy.Links)
	}

	// Boundary: the window is [deadline, deadline+retention); at the exact
	// outer deadline the link is deleted ("届满").
	boundary := snap
	boundary.At = wantUntil
	if v := ReconcileWithOptions(boundary, inv, ReconcileOptions{MaintenanceRetention: retention}); len(v.Links) != 0 {
		t.Fatalf("at exact window end link should be gone: %#v", v.Links)
	}
	inside := snap
	inside.At = wantUntil.Add(-time.Second)
	if v := ReconcileWithOptions(inside, inv, ReconcileOptions{MaintenanceRetention: retention}); len(v.Links) != 1 || v.Links[0].State != Maintenance {
		t.Fatalf("one second before window end should retain: %#v", v.Links)
	}
}

func TestMaintLocal_ExplicitWithdrawalNotHeld(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0).UTC()
	snap := maintLocalExpiredPair(t0, 10*time.Second)
	// Direction a was explicitly withdrawn with TTL=0: its deadline is the
	// withdrawal instant and status is Withdrawn.
	snap.Entries[0].Status = neighbor.Withdrawn
	snap.Entries[0].WithdrawalReason = "ttl-zero"
	snap.Entries[0].Deadline = snap.At
	v := ReconcileWithOptions(snap, maintLocalInventory(), ReconcileOptions{MaintenanceRetention: time.Minute})
	if len(v.Links) != 0 {
		t.Fatalf("TTL=0 withdrawal must end retention: %#v", v.Links)
	}
}

func TestMaintLocal_DetectMovesSkipsMaintenanceContinuation(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0).UTC()
	inv := maintLocalInventory()
	live := maintLocalExpiredPair(t0, 10*time.Second)
	live.At = t0.Add(time.Second)
	for i := range live.Entries {
		live.Entries[i].Status = neighbor.Active
		live.Entries[i].UpdatedAt = t0
	}
	before := Reconcile(live, inv)
	if len(before.Links) != 1 || before.Links[0].State != Bilateral {
		t.Fatalf("before not bilateral: %#v", before.Links)
	}
	after := ReconcileWithOptions(maintLocalExpiredPair(t0, 10*time.Second), inv, ReconcileOptions{MaintenanceRetention: time.Minute})
	moves := DetectMoves(before, after)
	if len(moves) != 0 {
		t.Fatalf("maintenance continuation must not be a move: %#v", moves)
	}
}

// A genuinely new unique bilateral link claiming the same remote while the old
// link sits in maintenance must still be detected as a confirmed move; the
// continuation suppression must not swallow it.
func TestMaintLocal_DetectMovesStillDetectsRealMove(t *testing.T) {
	bEndpoint := Endpoint{Chassis: "7:b", Port: "eth9"}
	aEndpoint := Endpoint{Chassis: "7:a", Port: "eth1"}
	cEndpoint := Endpoint{Chassis: "7:c", Port: "eth7"}
	bToC := Endpoint{Chassis: "7:b", Port: "eth9"}

	oldLink := Link{
		ID:    "lnk-ab-old",
		A:     aEndpoint,
		B:     bEndpoint,
		State: Bilateral,
		Evidence: []Evidence{
			{Source: "a/eth1", Local: aEndpoint, Remote: bEndpoint},
			{Source: "b/eth9", Local: bEndpoint, Remote: aEndpoint},
		},
	}
	retained := oldLink
	retained.State = Maintenance
	retained.Evidence = append([]Evidence(nil), oldLink.Evidence...)

	newLink := Link{
		ID:    "lnk-cb-new",
		A:     cEndpoint,
		B:     bEndpoint,
		State: Bilateral,
		Evidence: []Evidence{
			{Source: "c/eth7", Local: cEndpoint, Remote: bEndpoint},
			{Source: "b/eth9", Local: bToC, Remote: cEndpoint},
		},
	}
	before := View{Generation: 1, At: time.Unix(1, 0), Links: []Link{oldLink}}
	after := View{Generation: 2, At: time.Unix(2, 0), Links: []Link{retained, newLink}}
	moves := DetectMoves(before, after)
	if len(moves) != 1 {
		t.Fatalf("want exactly one confirmed move, got %#v", moves)
	}
	m := moves[0]
	if m.State != MoveConfirmed || m.FromLink != "lnk-ab-old" || m.ToLink != "lnk-cb-new" {
		t.Fatalf("unexpected move: %#v", m)
	}
}

func TestMaintLocal_ValidateAcceptsMaintenance(t *testing.T) {
	until := time.Unix(100, 0)
	l := Link{ID: "lnk-x", A: Endpoint{Chassis: "7:a", Port: "e1"}, B: Endpoint{Chassis: "7:b", Port: "e9"}, State: Maintenance, Evidence: []Evidence{{Source: "a/e1"}, {Source: "b/e9"}}, MaintenanceUntil: &until}
	v := View{Links: []Link{l}}
	if err := v.Validate(); err != nil {
		t.Fatalf("maintenance view invalid: %v", err)
	}
	l.Evidence = l.Evidence[:1]
	v = View{Links: []Link{l}}
	if err := v.Validate(); err == nil {
		t.Fatal("maintenance link with one evidence should be invalid")
	}
}
