package verify

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/topology"
)

func adjudicatedFabric(t *testing.T) (neighbor.Snapshot, topology.Inventory, topology.Adjudication) {
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	rows := []packet.Observation{
		{Agent: "a", LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: "b"}, Port: packet.Identity{Subtype: 5, Value: "eth9"}, TTL: 30 * time.Second, Sequence: 1, ReceivedAt: at},
		{Agent: "c", LocalPort: "eth7", Chassis: packet.Identity{Subtype: 7, Value: "b"}, Port: packet.Identity{Subtype: 5, Value: "eth9"}, TTL: 30 * time.Second, Sequence: 1, ReceivedAt: at},
	}
	for _, o := range rows {
		if _, err := table.Apply(o); err != nil {
			t.Fatal(err)
		}
	}
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
	snap := table.Snapshot(at.Add(time.Second))
	claims := topology.RemoteClaimants(snap, inv)["7:b/eth9"]
	var winner, loser topology.RemoteClaim
	for _, claim := range claims {
		switch claim.Source {
		case "a/eth1":
			winner = claim
		case "c/eth7":
			loser = claim
		}
	}
	ruling := topology.Adjudication{
		ID:     topology.AdjudicationID("7:b/eth9", "a/eth1", "c/eth7", 1, 1),
		Remote: winner.Remote, WinnerSource: "a/eth1", WinnerSeq: winner.Sequence,
		LoserSource: "c/eth7", LoserSeq: loser.Sequence, Operator: "op-1",
		RecordedAt: at.Add(2 * time.Second), Generation: snap.Generation,
	}
	return snap, inv, ruling
}

func TestColdAndOnlineAgreeUnderAdjudication(t *testing.T) {
	snap, inv, ruling := adjudicatedFabric(t)
	online := topology.Reconcile(snap, inv, []topology.Adjudication{ruling})
	cold := ColdReconcile(snap, inv, []topology.Adjudication{ruling})
	if diff := Compare(online, cold); len(diff) != 0 {
		t.Fatalf("oracle mismatch under adjudication: %#v", diff)
	}
	suppressed := 0
	for _, link := range online.Links {
		if link.State == topology.Suppressed {
			suppressed++
		}
	}
	if suppressed != 1 {
		t.Fatalf("expected one suppressed link in both implementations, got %d", suppressed)
	}
	if err := Check(snap, online, inv, []topology.Adjudication{ruling}); err != nil {
		t.Fatalf("verify check failed under adjudication: %v", err)
	}
}

func TestAuditCleanUnderAdjudication(t *testing.T) {
	snap, inv, ruling := adjudicatedFabric(t)
	online := topology.Reconcile(snap, inv, []topology.Adjudication{ruling})
	report := Audit(snap, online, inv, []topology.Adjudication{ruling})
	if err := report.Error(); err != nil {
		t.Fatalf("audit reported violations under a valid adjudication: %v\n%#v", err, report.Violations)
	}
}

func TestAuditFlagsSuppressedWithoutAdjudication(t *testing.T) {
	snap, inv, ruling := adjudicatedFabric(t)
	online := topology.Reconcile(snap, inv, []topology.Adjudication{ruling})
	// Hand the auditor a view containing suppressed evidence but no ruling.
	for i := range online.Links {
		if online.Links[i].State == topology.Suppressed {
			online.Links[i].Adjudication = nil
		}
	}
	report := Audit(snap, online, inv, nil)
	codes := map[string]bool{}
	for _, v := range report.Violations {
		codes[v.Code] = true
	}
	if !codes["suppressed-link-unadjudicated"] && !codes["suppressed-without-adjudication"] {
		t.Fatalf("expected an unadjudicated-suppression violation, got %#v", report.Violations)
	}
}
