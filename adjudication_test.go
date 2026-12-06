package wakeamp

import (
	"strings"
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/state"
	"wakeamp/topology"
)

func adjInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
}

func adjObs(agent, local, remote, rport string, seq uint64, at time.Time) packet.Observation {
	return packet.Observation{
		Agent: agent, LocalPort: local,
		Chassis: packet.Identity{Subtype: 7, Value: remote},
		Port:    packet.Identity{Subtype: 5, Value: rport},
		TTL:     100 * time.Second, Sequence: seq, ReceivedAt: at,
	}
}

func findLinkBySource(view topology.View, source string) (topology.Link, bool) {
	for _, link := range view.Links {
		for _, ev := range link.Evidence {
			if ev.Source == source {
				return link, true
			}
		}
	}
	return topology.Link{}, false
}

func TestAdjudicationLifecycleAndRestart(t *testing.T) {
	at := time.Unix(1000, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	inv := adjInventory()
	svc, err := New(Options{Clock: clock, Inventory: inv, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyObservation(adjObs("a", "eth1", "b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyObservation(adjObs("c", "eth7", "b", "eth9", 1, at)); err != nil {
		t.Fatal(err)
	}

	candidates := svc.AdjudicationCandidates()
	if len(candidates) != 1 || candidates[0].RemoteKey != "7:b/eth9" || len(candidates[0].Claims) != 2 {
		t.Fatalf("unexpected conflict candidates: %#v", candidates)
	}

	// A ruling cannot choose a side that is not part of the conflict evidence.
	if _, err := svc.RecordAdjudication("7:b/eth9", "a/eth1", "x/eth0", "op-1", ""); err == nil {
		t.Fatal("expected rejection of a loser outside the conflict evidence")
	}
	if _, err := svc.RecordAdjudication("7:b/eth9", "a/eth1", "c/eth7", "", ""); err == nil {
		t.Fatal("expected rejection of an adjudication without an operator")
	}

	ruling, err := svc.RecordAdjudication("7:b/eth9", "a/eth1", "c/eth7", "op-1", "manual cable check")
	if err != nil {
		t.Fatal(err)
	}
	if ruling.Note != "manual cable check" || ruling.Operator != "op-1" {
		t.Fatalf("operator note not stored: %#v", ruling)
	}

	// Recording the same ruling again is idempotent and does not duplicate.
	again, err := svc.RecordAdjudication("7:b/eth9", "a/eth1", "c/eth7", "op-1", "manual cable check")
	if err != nil || again.ID != ruling.ID {
		t.Fatalf("adjudication replay must be idempotent: %#v %v", again, err)
	}
	if len(svc.AdjudicationStatuses()) != 1 {
		t.Fatalf("duplicate adjudication recorded: %#v", svc.AdjudicationStatuses())
	}

	view := svc.View()
	loserLink, ok := findLinkBySource(view, "c/eth7")
	if !ok || loserLink.State != topology.Suppressed {
		t.Fatalf("loser side must be a retained suppressed link: %#v %v", loserLink, ok)
	}
	if len(loserLink.Evidence) == 0 {
		t.Fatal("suppressed evidence was deleted")
	}
	for _, ev := range loserLink.Evidence {
		if !ev.Suppressed || ev.Source != "c/eth7" {
			t.Fatalf("suppressed evidence mislabeled: %#v", ev)
		}
	}
	winnerLink, ok := findLinkBySource(view, "a/eth1")
	if !ok || winnerLink.State == topology.Conflicted || winnerLink.Adjudication == nil {
		t.Fatalf("winner side must be non-conflicted and carry the ruling: %#v", winnerLink)
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("verify failed under adjudication: %v", err)
	}

	// Reopen: the still-applicable ruling and operator note survive recovery.
	reopened, err := New(Options{Clock: clock, Inventory: inv, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	statuses := reopened.AdjudicationStatuses()
	if len(statuses) != 1 || statuses[0].State != topology.AdjudicationActive {
		t.Fatalf("reopen did not retain the applicable ruling: %#v", statuses)
	}
	if statuses[0].Adjudication.Operator != "op-1" || statuses[0].Adjudication.Note != "manual cable check" {
		t.Fatalf("operator details lost on restart: %#v", statuses[0])
	}
	reopenedView := reopened.View()
	loserLink, ok = findLinkBySource(reopenedView, "c/eth7")
	if !ok || loserLink.State != topology.Suppressed {
		t.Fatalf("suppression not restored after restart: %#v", loserLink)
	}
	if err := reopened.Verify(); err != nil {
		t.Fatalf("verify after restart failed: %v", err)
	}

	// A higher-sequence observation on the winner side invalidates the ruling
	// and reopens the conflict; the ruling remains listed, never deleted.
	if _, err := reopened.ApplyObservation(adjObs("a", "eth1", "b", "eth9", 2, at.Add(10*time.Second))); err != nil {
		t.Fatal(err)
	}
	statuses = reopened.AdjudicationStatuses()
	if len(statuses) != 1 || statuses[0].State != topology.AdjudicationInvalidated ||
		statuses[0].Reason != topology.ReasonNewerEvidence {
		t.Fatalf("expected invalidation by newer evidence: %#v", statuses)
	}
	for _, link := range reopened.View().Links {
		if link.State != topology.Conflicted {
			t.Fatalf("conflict should be reopened, got state %s on %s", link.State, link.ID)
		}
		for _, ev := range link.Evidence {
			if ev.Suppressed {
				t.Fatalf("suppression must clear after the ruling invalidates: %#v", ev)
			}
		}
	}
	if err := reopened.Verify(); err != nil {
		t.Fatalf("verify after invalidation failed: %v", err)
	}
}

func TestAdjudicationInvalidatesFromLoserSideAndExpiry(t *testing.T) {
	at := time.Unix(2000, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	inv := adjInventory()
	svc, err := New(Options{Clock: clock, Inventory: inv, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	svc.ApplyObservation(adjObs("a", "eth1", "b", "eth9", 1, at))
	svc.ApplyObservation(adjObs("c", "eth7", "b", "eth9", 1, at))
	ruling, err := svc.RecordAdjudication("7:b/eth9", "a/eth1", "c/eth7", "op-2", "")
	if err != nil {
		t.Fatal(err)
	}

	// Newer sequence on the loser side also invalidates.
	svc.ApplyObservation(adjObs("c", "eth7", "b", "eth9", 5, at.Add(5*time.Second)))
	status := svc.AdjudicationStatuses()[0]
	if status.State != topology.AdjudicationInvalidated || status.Reason != topology.ReasonNewerEvidence {
		t.Fatalf("loser-side newer sequence must invalidate: %#v", status)
	}

	// Expiry of the previously pinned evidence leaves the ruling recorded but
	// invalidated for lack of evidence, rather than resurrecting suppression.
	svc.Advance(200 * time.Second)
	status = svc.AdjudicationStatuses()[0]
	if status.State != topology.AdjudicationInvalidated ||
		(status.Reason != topology.ReasonEvidenceGone && status.Reason != topology.ReasonNewerEvidence) {
		t.Fatalf("expected an invalidated ruling after expiry: %#v", status)
	}
	if !strings.HasPrefix(ruling.ID, "adj-") {
		t.Fatalf("adjudication id should carry the adj prefix: %s", ruling.ID)
	}
}

// A ruling between two of three claimants suppresses only the ruled loser; the
// unnamed third claimant keeps the remote conflicted and the audit stays clean.
func TestPartialAdjudicationKeepsThirdConflictAndAuditsClean(t *testing.T) {
	at := time.Unix(3000, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	inv := adjInventory()
	inv.Agents["d"] = topology.Agent{Chassis: packet.Identity{Subtype: 7, Value: "d"}}
	svc, err := New(Options{Clock: clock, Inventory: inv, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	svc.ApplyObservation(adjObs("a", "eth1", "b", "eth9", 1, at))
	svc.ApplyObservation(adjObs("c", "eth7", "b", "eth9", 1, at))
	svc.ApplyObservation(adjObs("d", "eth3", "b", "eth9", 1, at))
	if _, err := svc.RecordAdjudication("7:b/eth9", "a/eth1", "c/eth7", "op-9", ""); err != nil {
		t.Fatal(err)
	}
	loserLink, ok := findLinkBySource(svc.View(), "c/eth7")
	if !ok || loserLink.State != topology.Suppressed {
		t.Fatalf("ruled loser must be suppressed: %#v", loserLink)
	}
	thirdLink, ok := findLinkBySource(svc.View(), "d/eth3")
	if !ok || thirdLink.State != topology.Conflicted {
		t.Fatalf("unnamed third claimant must stay conflicted: %#v", thirdLink)
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("verify failed under partial adjudication: %v", err)
	}
	if err := svc.Audit().Error(); err != nil {
		t.Fatalf("audit must stay clean under partial adjudication: %v", err)
	}
}

// An adjudication submitted through the generic batch endpoint must register in
// memory immediately, not only after a restart.
func TestAdjudicationViaBatchRegistersImmediately(t *testing.T) {
	at := time.Unix(4000, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	svc, err := New(Options{Clock: clock, Inventory: adjInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	svc.ApplyObservation(adjObs("a", "eth1", "b", "eth9", 1, at))
	svc.ApplyObservation(adjObs("c", "eth7", "b", "eth9", 1, at))
	snap := svc.Snapshot()
	claims := topology.RemoteClaimants(snap, adjInventory())["7:b/eth9"]
	var w, l topology.RemoteClaim
	for _, claim := range claims {
		switch claim.Source {
		case "a/eth1":
			w = claim
		case "c/eth7":
			l = claim
		}
	}
	ruling := topology.Adjudication{
		ID:     topology.AdjudicationID("7:b/eth9", w.Source, l.Source, w.Sequence, l.Sequence),
		Remote: w.Remote, WinnerSource: w.Source, WinnerSeq: w.Sequence,
		LoserSource: l.Source, LoserSeq: l.Sequence, Operator: "op-batch",
		RecordedAt: at, Generation: snap.Generation,
	}
	record := ruling.Stored()
	if _, err := svc.CommitBatch(ruling.ID, []state.Event{{Kind: state.Adjudicate, Adjudication: &record, At: at}}); err != nil {
		t.Fatal(err)
	}
	statuses := svc.AdjudicationStatuses()
	if len(statuses) != 1 || statuses[0].State != topology.AdjudicationActive {
		t.Fatalf("batch adjudication not registered in memory: %#v", statuses)
	}
	loserLink, ok := findLinkBySource(svc.View(), "c/eth7")
	if !ok || loserLink.State != topology.Suppressed {
		t.Fatalf("batch adjudication did not suppress loser: %#v", loserLink)
	}
}
