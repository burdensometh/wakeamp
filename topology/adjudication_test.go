package topology

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func conflictTable(t *testing.T, aSeq, cSeq uint64) (*neighbor.Table, neighbor.Snapshot) {
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	addAt(t, table, "a", "eth1", "b", "eth9", aSeq, at)
	addAt(t, table, "c", "eth7", "b", "eth9", cSeq, at)
	return table, table.Snapshot(at.Add(time.Second))
}

func addAt(t *testing.T, table *neighbor.Table, agent, local, remoteChassis, remotePort string, seq uint64, at time.Time) {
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

func conflictInventory() Inventory {
	inv := inventory()
	inv.Agents["c"] = Agent{Chassis: packet.Identity{Subtype: 7, Value: "c"}}
	return inv
}

func rulingFor(snap neighbor.Snapshot, inv Inventory, winnerSource, loserSource string) Adjudication {
	claims := RemoteClaimants(snap, inv)["7:b/eth9"]
	var winner, loser RemoteClaim
	for _, claim := range claims {
		switch claim.Source {
		case winnerSource:
			winner = claim
		case loserSource:
			loser = claim
		}
	}
	return Adjudication{
		ID:           AdjudicationID("7:b/eth9", winnerSource, loserSource, winner.Sequence, loser.Sequence),
		Remote:       winner.Remote,
		WinnerSource: winnerSource, WinnerSeq: winner.Sequence,
		LoserSource: loserSource, LoserSeq: loser.Sequence,
		Operator: "op-1", RecordedAt: time.Unix(102, 0).UTC(), Generation: snap.Generation,
	}
}

// A ruling picks one side of the conflict evidence. The winner link loses the
// multi-port conflict state while the loser link is retained as suppressed
// evidence rather than deleted.
func TestAdjudicationResolvesConflictAndSuppressesLoser(t *testing.T) {
	_, snap := conflictTable(t, 1, 1)
	inv := conflictInventory()
	ruling := rulingFor(snap, inv, "a/eth1", "c/eth7")
	view := Reconcile(snap, inv, []Adjudication{ruling})

	states := map[LinkState]int{}
	var suppressed, winner *Link
	for i := range view.Links {
		link := &view.Links[i]
		states[link.State]++
		if link.State == Suppressed {
			suppressed = link
		}
		if link.Adjudication != nil && link.State != Suppressed {
			winner = link
		}
	}
	if states[Suppressed] != 1 {
		t.Fatalf("expected exactly one suppressed link, got %#v", states)
	}
	if winner == nil {
		t.Fatalf("expected a winner link carrying the adjudication: %#v", view.Links)
	}
	if winner.State == Conflicted {
		t.Fatalf("winner link still conflicted: %#v", winner)
	}
	if suppressed == nil || len(suppressed.Evidence) == 0 {
		t.Fatalf("suppressed link must retain its evidence: %#v", suppressed)
	}
	for _, ev := range suppressed.Evidence {
		if !ev.Suppressed {
			t.Fatalf("suppressed link evidence not marked: %#v", ev)
		}
		if ev.Source != "c/eth7" {
			t.Fatalf("unexpected suppressed source %s", ev.Source)
		}
	}
	if suppressed.Adjudication == nil || suppressed.Adjudication.ID != ruling.ID {
		t.Fatalf("suppressed link missing adjudication reference: %#v", suppressed)
	}
	if err := view.Validate(); err != nil {
		t.Fatalf("adjudicated view invalid: %v", err)
	}
}

// A higher-sequence observation on either side invalidates the ruling, which
// reopens the conflict automatically.
func TestAdjudicationInvalidatesOnNewerSequence(t *testing.T) {
	table, snap := conflictTable(t, 1, 1)
	inv := conflictInventory()
	ruling := rulingFor(snap, inv, "a/eth1", "c/eth7")

	// New higher-sequence wiring arrives on the winner's local endpoint.
	addAt(t, table, "a", "eth1", "b", "eth9", 2, time.Unix(120, 0).UTC())
	newSnap := table.Snapshot(time.Unix(121, 0).UTC())
	view := Reconcile(newSnap, inv, []Adjudication{ruling})

	statuses := EvaluateAdjudications([]Adjudication{ruling}, newSnap, inv)
	status := statuses[ruling.ID]
	if status.State != AdjudicationInvalidated || status.Reason != ReasonNewerEvidence {
		t.Fatalf("ruling should be invalidated by newer evidence: %#v", status)
	}
	for _, link := range view.Links {
		if link.State != Conflicted {
			t.Fatalf("conflict should be reopened, link %s is %s", link.ID, link.State)
		}
		if link.Adjudication != nil {
			t.Fatalf("invalidated ruling must not be projected onto links: %#v", link)
		}
		for _, ev := range link.Evidence {
			if ev.Suppressed {
				t.Fatalf("evidence must not stay suppressed after invalidation: %#v", ev)
			}
		}
	}
	if len(view.Adjudications) != 1 || view.Adjudications[0].State != AdjudicationInvalidated {
		t.Fatalf("invalidated ruling must still be listed: %#v", view.Adjudications)
	}
}

// Expiry or withdrawal of either pinned side invalidates the ruling but keeps
// the ruling record visible.
func TestAdjudicationInvalidatesWhenEvidenceExpires(t *testing.T) {
	table, snap := conflictTable(t, 1, 1)
	inv := conflictInventory()
	ruling := rulingFor(snap, inv, "a/eth1", "c/eth7")

	changes := table.Expire(time.Unix(200, 0).UTC())
	if len(changes) == 0 {
		t.Fatal("expected expiry changes")
	}
	expiredSnap := table.Snapshot(time.Unix(200, 0).UTC())
	statuses := EvaluateAdjudications([]Adjudication{ruling}, expiredSnap, inv)
	status := statuses[ruling.ID]
	if status.State != AdjudicationInvalidated || status.Reason != ReasonEvidenceGone {
		t.Fatalf("expected evidence-unavailable invalidation: %#v", status)
	}
	view := Reconcile(expiredSnap, inv, []Adjudication{ruling})
	if len(view.Adjudications) != 1 {
		t.Fatalf("ruling record must remain after evidence expiry: %#v", view.Adjudications)
	}
}

// A ruling between two of three claimants suppresses only the ruled loser; the
// unnamed third claimant keeps the remote conflicted instead of being hidden.
func TestAdjudicationWithThirdClaimantKeepsConflict(t *testing.T) {
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	inv := conflictInventory()
	inv.Agents["d"] = Agent{Chassis: packet.Identity{Subtype: 7, Value: "d"}}
	addAt(t, table, "a", "eth1", "b", "eth9", 1, at)
	addAt(t, table, "c", "eth7", "b", "eth9", 1, at)
	addAt(t, table, "d", "eth3", "b", "eth9", 1, at)
	snap := table.Snapshot(at.Add(time.Second))

	claims := RemoteClaimants(snap, inv)["7:b/eth9"]
	if len(claims) != 3 {
		t.Fatalf("expected three claimants, got %#v", claims)
	}
	ruling := rulingFor(snap, inv, "a/eth1", "c/eth7")
	view := Reconcile(snap, inv, []Adjudication{ruling})

	var suppressed, winner, third int
	for _, link := range view.Links {
		for _, ev := range link.Evidence {
			if ev.Remote.Key() != "7:b/eth9" {
				continue
			}
			switch ev.Source {
			case "c/eth7":
				suppressed++
				if link.State != Suppressed {
					t.Fatalf("ruled loser must be suppressed, got %s", link.State)
				}
			case "a/eth1":
				winner++
				if link.State != Conflicted {
					t.Fatalf("winner with an unnamed third claimant must stay conflicted, got %s", link.State)
				}
			case "d/eth3":
				third++
				if link.State != Conflicted {
					t.Fatalf("unnamed claimant must stay conflicted, got %s", link.State)
				}
			}
		}
	}
	if suppressed == 0 || winner == 0 || third == 0 {
		t.Fatalf("expected one suppressed, one winner, one third claimant: %#v", view.Links)
	}
	if err := view.Validate(); err != nil {
		t.Fatalf("partial adjudication produced an invalid view: %v", err)
	}
}

// A ruling evaluation is a pure function of the snapshot, so identical snapshots
// before and after a restart yield identical derived statuses.
func TestAdjudicationEvaluationIsDeterministicAcrossSnapshots(t *testing.T) {
	_, snap := conflictTable(t, 1, 1)
	inv := conflictInventory()
	ruling := rulingFor(snap, inv, "a/eth1", "c/eth7")
	first := EvaluateAdjudications([]Adjudication{ruling}, snap, inv)
	second := EvaluateAdjudications([]Adjudication{ruling}, snap, inv)
	if first[ruling.ID].State != AdjudicationActive || second[ruling.ID].State != AdjudicationActive {
		t.Fatalf("expected active ruling: %#v %#v", first, second)
	}
	stored := ruling.Stored()
	rebuilt := FromStored(stored)
	if rebuilt.Remote.Key() != ruling.Remote.Key() {
		t.Fatalf("remote key not preserved across storage: %q != %q", rebuilt.Remote.Key(), ruling.Remote.Key())
	}
	again := EvaluateAdjudications([]Adjudication{rebuilt}, snap, inv)
	if again[ruling.ID].State != AdjudicationActive {
		t.Fatalf("rebuilt ruling must evaluate identically: %#v", again)
	}
}

// A ruling can only choose a side that is part of the current conflict
// evidence; adjudication IDs are content-based and stable.
func TestAdjudicationIDStable(t *testing.T) {
	id1 := AdjudicationID("7:b/eth9", "a/eth1", "c/eth7", 1, 1)
	id2 := AdjudicationID("7:b/eth9", "a/eth1", "c/eth7", 1, 1)
	id3 := AdjudicationID("7:b/eth9", "a/eth1", "c/eth7", 2, 1)
	if id1 != id2 || id1 == "" {
		t.Fatalf("identical rulings must share an id: %q %q", id1, id2)
	}
	if id1 == id3 {
		t.Fatalf("a changed sequence must produce a different ruling id")
	}
}
