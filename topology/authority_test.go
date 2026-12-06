package topology

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func authorityInventory() Inventory {
	return Inventory{Agents: map[string]Agent{
		"a":        {Chassis: packet.Identity{Subtype: 7, Value: "a"}, PortAliases: map[string][]string{"eth1": {"ethernet1"}}},
		"b":        {Chassis: packet.Identity{Subtype: 7, Value: "b"}, PortAliases: map[string][]string{"eth9": {"ethernet9"}}},
		"a-mirror": {Authority: AuthorityMirror, MirrorOf: "a"},
		"b-mirror": {Authority: AuthorityMirror, MirrorOf: "b"},
	}}
}

func applyAuthority(t *testing.T, table *neighbor.Table, agent, local, remoteChassis, remotePort string, authority packet.Authority, seq uint64, at time.Time) {
	t.Helper()
	o := packet.Observation{
		Agent: agent, LocalPort: local,
		Chassis: packet.Identity{Subtype: 7, Value: remoteChassis},
		Port:    packet.Identity{Subtype: 5, Value: remotePort},
		TTL:     30 * time.Second, Sequence: seq, ReceivedAt: at, Authority: authority,
	}
	if _, err := table.Apply(o); err != nil {
		t.Fatal(err)
	}
}

func TestMirrorCannotOverridePrimaryPortAttribution(t *testing.T) {
	inv := authorityInventory()
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	// Primary says a:eth1 -> b:eth9.
	applyAuthority(t, table, "a", "ethernet1", "b", "eth9", packet.AuthorityPrimary, 5, at)
	// A read-only mirror of the same switch disagrees and claims a:eth1 -> b:eth7.
	applyAuthority(t, table, "a-mirror", "ethernet1", "b", "eth7", packet.AuthorityMirror, 900, at.Add(time.Second))

	view := Reconcile(table.Snapshot(at.Add(2*time.Second)), inv)
	if len(view.Suppressed) != 1 {
		t.Fatalf("expected one suppressed mirror claim, got %#v", view.Suppressed)
	}
	if got := view.Suppressed[0].Evidence.Source; got != "a-mirror/ethernet1" {
		t.Fatalf("unexpected suppressed source %q", got)
	}
	if len(view.Links) != 1 || view.Links[0].State != SingleSided {
		t.Fatalf("mirror displaced primary attribution: %#v", view.Links)
	}
	if view.Links[0].Basis != BasisPrimary {
		t.Fatalf("link basis should be primary, got %q", view.Links[0].Basis)
	}
	for _, evidence := range view.Links[0].Evidence {
		if evidence.Authority != AuthorityPrimary {
			t.Fatalf("suppressed mirror evidence leaked into the link: %#v", evidence)
		}
	}
}

func TestMirrorSupplementsAgreeingPrimary(t *testing.T) {
	inv := authorityInventory()
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	applyAuthority(t, table, "a", "ethernet1", "b", "eth9", packet.AuthorityPrimary, 1, at)
	applyAuthority(t, table, "b", "ethernet9", "a", "eth1", packet.AuthorityPrimary, 1, at)
	applyAuthority(t, table, "a-mirror", "ethernet1", "b", "eth9", packet.AuthorityMirror, 1, at)

	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if len(view.Links) != 1 || view.Links[0].State != Bilateral {
		t.Fatalf("expected bilateral, got %#v", view.Links)
	}
	if view.Links[0].Basis != BasisMixed {
		t.Fatalf("expected mixed basis, got %q", view.Links[0].Basis)
	}
}

func TestUnexpiredMirrorKeepsLinkPendingWhenPrimaryLost(t *testing.T) {
	inv := authorityInventory()
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	// Both physical directions are first confirmed by primary agents at t0.
	applyAuthority(t, table, "a", "ethernet1", "b", "eth9", packet.AuthorityPrimary, 1, at)
	applyAuthority(t, table, "b", "ethernet9", "a", "eth1", packet.AuthorityPrimary, 1, at)
	// Mirrors keep reporting later, so their deadlines outlive the primaries.
	applyAuthority(t, table, "a-mirror", "ethernet1", "b", "eth9", packet.AuthorityMirror, 1, at.Add(10*time.Second))
	applyAuthority(t, table, "b-mirror", "ethernet9", "a", "eth1", packet.AuthorityMirror, 1, at.Add(10*time.Second))
	if v := Reconcile(table.Snapshot(at.Add(11*time.Second)), inv); v.Links[0].State != Bilateral {
		t.Fatalf("setup not bilateral: %#v", v.Links)
	}

	// Primary agents go silent; their TTLs expire while the mirrors stay live.
	table.Expire(at.Add(31 * time.Second))
	view := Reconcile(table.Snapshot(at.Add(31*time.Second)), inv)
	if len(view.Links) != 1 {
		t.Fatalf("link disappeared with live mirror evidence: %#v", view)
	}
	link := view.Links[0]
	if link.State != PendingConfirmation {
		t.Fatalf("state=%q, want %q", link.State, PendingConfirmation)
	}
	if link.Basis != BasisMirror {
		t.Fatalf("basis=%q, want %q", link.Basis, BasisMirror)
	}
	found := false
	for _, reason := range link.Reasons {
		if reason == "awaiting-primary-confirmation" {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing pending reason: %#v", link.Reasons)
	}
	if view.Suppressed == nil {
		// no contradiction here; mirrors agree with the lost primary.
	}
}

func TestPendingLinkIsNotTrustedAsMoveTarget(t *testing.T) {
	inv := authorityInventory()
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	applyAuthority(t, table, "a", "ethernet1", "b", "eth9", packet.AuthorityPrimary, 1, at)
	applyAuthority(t, table, "b", "ethernet9", "a", "eth1", packet.AuthorityPrimary, 1, at)
	before := Reconcile(table.Snapshot(at.Add(time.Second)), inv)

	table2 := neighbor.NewTable()
	applyAuthority(t, table2, "a-mirror", "ethernet2", "b", "eth9", packet.AuthorityMirror, 1, at)
	applyAuthority(t, table2, "b-mirror", "ethernet9", "a", "ethernet2", packet.AuthorityMirror, 1, at)
	after := Reconcile(table2.Snapshot(at.Add(time.Second)), inv)
	moves := DetectMoves(before, after)
	if len(moves) != 1 {
		t.Fatalf("expected one candidate move, got %#v", moves)
	}
	if moves[0].State != MoveCandidate {
		t.Fatalf("mirror-only move must remain a candidate, got %q", moves[0].State)
	}
}

func TestQueryReportsEvidenceBasis(t *testing.T) {
	inv := authorityInventory()
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	applyAuthority(t, table, "a", "ethernet1", "b", "eth9", packet.AuthorityPrimary, 1, at)
	applyAuthority(t, table, "b", "ethernet9", "a", "eth1", packet.AuthorityPrimary, 1, at)
	applyAuthority(t, table, "a-mirror", "ethernet1", "b", "eth9", packet.AuthorityMirror, 1, at)
	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if links := view.Query(LinkQuery{Basis: BasisMixed}); len(links) != 1 {
		t.Fatalf("basis filter missed mixed link: %#v", links)
	}
	if links := view.Query(LinkQuery{Basis: BasisPrimary}); len(links) != 0 {
		t.Fatalf("basis filter admitted mixed link as primary: %#v", links)
	}
	if links := view.Query(LinkQuery{Authority: AuthorityMirror}); len(links) != 1 {
		t.Fatalf("authority filter should find mirror-backed link: %#v", links)
	}
	if links := view.Query(LinkQuery{State: PendingConfirmation}); len(links) != 0 {
		t.Fatalf("no pending links expected: %#v", links)
	}
	if stats := view.Statistics(); stats.EvidenceBySource[AuthorityPrimary] != 2 || stats.EvidenceBySource[AuthorityMirror] != 1 {
		t.Fatalf("unexpected evidence stats %#v", stats)
	}
}

func TestExplainStatesEvidenceBasis(t *testing.T) {
	inv := authorityInventory()
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	applyAuthority(t, table, "a", "ethernet1", "b", "eth9", packet.AuthorityPrimary, 1, at)
	applyAuthority(t, table, "b", "ethernet9", "a", "eth1", packet.AuthorityPrimary, 1, at)
	applyAuthority(t, table, "a-mirror", "ethernet1", "b", "eth7", packet.AuthorityMirror, 1, at)
	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	explanation, ok := view.Explain(view.Links[0].ID)
	if !ok {
		t.Fatal("missing explanation")
	}
	if explanation.Basis != BasisPrimary {
		t.Fatalf("explanation basis %q", explanation.Basis)
	}
	if len(explanation.Suppressed) != 1 {
		t.Fatalf("explanation should retain suppressed mirror claim: %#v", explanation)
	}
}

func TestMirrorCannotRehomePrimaryRemoteEndpoint(t *testing.T) {
	inv := authorityInventory()
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	// Primary assigns b:eth9 to a:eth1.
	applyAuthority(t, table, "a", "ethernet1", "b", "eth9", packet.AuthorityPrimary, 1, at)
	// The mirror of a claims the same remote endpoint on a different local port.
	applyAuthority(t, table, "a-mirror", "ethernet2", "b", "eth9", packet.AuthorityMirror, 1, at)

	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if len(view.Suppressed) != 1 {
		t.Fatalf("expected mirror re-homing to be suppressed, got %#v", view.Suppressed)
	}
	if len(view.Links) != 1 || view.Links[0].A.Port != "eth1" {
		t.Fatalf("mirror moved the primary assignment: %#v", view.Links)
	}
	if view.Links[0].State == Conflicted {
		t.Fatalf("suppression should prevent a false multi-port conflict")
	}
}

func TestValidateInventoryAuthority(t *testing.T) {
	cases := []struct {
		name string
		inv  Inventory
		ok   bool
	}{
		{"default primary", Inventory{Agents: map[string]Agent{"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}}}}, true},
		{"mirror inherits chassis", authorityInventory(), true},
		{"mirror of unknown", Inventory{Agents: map[string]Agent{"m": {Authority: AuthorityMirror, MirrorOf: "missing"}}}, false},
		{"mirror of mirror", Inventory{Agents: map[string]Agent{
			"a":  {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
			"m1": {Authority: AuthorityMirror, MirrorOf: "a"},
			"m2": {Authority: AuthorityMirror, MirrorOf: "m1"},
		}}, false},
		{"unknown authority", Inventory{Agents: map[string]Agent{"x": {Chassis: packet.Identity{Subtype: 7, Value: "x"}, Authority: "root"}}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateSnapshotInventory(tc.inv)
			if tc.ok && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("expected validation failure")
			}
		})
	}
}
