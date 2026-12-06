package wakeamp

import (
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

func shortObs(agent, local, remote, rport string, ttl time.Duration, seq uint64, at time.Time) packet.Observation {
	return packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: rport}, TTL: ttl, Sequence: seq, ReceivedAt: at}
}

func TestCriticalLinksGenerationBinding(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	svc, err := New(Options{Clock: clock, Inventory: inv(), StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	// One bilateral member between chassis a and b: it is the unique path.
	if _, err := svc.ApplyObservation(serviceObs("a", "eth1", "b", "eth1", 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyObservation(serviceObs("b", "eth1", "a", "eth1", 1, at)); err != nil {
		t.Fatal(err)
	}
	r1, err := svc.CriticalLinks("a", "b")
	if err != nil {
		t.Fatal(err)
	}
	if r1.Status != topology.PathConnected || len(r1.Links) != 1 {
		t.Fatalf("single member must be the unique path, got %s %#v", r1.Status, r1.Links)
	}
	if len(r1.Links[0].Evidence) != 2 {
		t.Fatalf("critical link must carry its evidence, got %#v", r1.Links[0].Evidence)
	}
	// A second, shorter-lived member makes the pair redundant.
	if _, err := svc.ApplyObservation(shortObs("a", "eth2", "b", "eth2", 5*time.Second, 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyObservation(shortObs("b", "eth2", "a", "eth2", 5*time.Second, 1, at)); err != nil {
		t.Fatal(err)
	}
	r2, err := svc.CriticalLinks("a", "b")
	if err != nil {
		t.Fatal(err)
	}
	if r2.Status != topology.PathConnected || len(r2.Links) != 0 {
		t.Fatalf("redundant pair must have no unique link, got %s %#v", r2.Status, r2.Links)
	}
	if r2.Generation <= r1.Generation {
		t.Fatalf("new observations must bind to a new generation: %d then %d", r1.Generation, r2.Generation)
	}
	// The earlier generation still answers exactly as it did when queried.
	retained, ok := svc.ViewAt(r1.Generation)
	if !ok {
		t.Fatalf("generation %d not retained", r1.Generation)
	}
	again, err := retained.CriticalLinks("a", "b")
	if err != nil {
		t.Fatal(err)
	}
	if again.Generation != r1.Generation || len(again.Links) != 1 || again.Links[0].ID != r1.Links[0].ID {
		t.Fatalf("retained generation changed its answer: %#v vs %#v", again, r1)
	}
	// Expiry of the redundant member only appears in the next analysis.
	if _, err := svc.Advance(6 * time.Second); err != nil {
		t.Fatal(err)
	}
	r3, err := svc.CriticalLinks("a", "b")
	if err != nil {
		t.Fatal(err)
	}
	if r3.Status != topology.PathConnected || len(r3.Links) != 1 || r3.Links[0].ID != r1.Links[0].ID {
		t.Fatalf("after expiry the surviving member is unique again, got %s %#v", r3.Status, r3.Links)
	}
	if r3.Generation <= r2.Generation {
		t.Fatalf("expiry must advance the generation: %d then %d", r2.Generation, r3.Generation)
	}
	// Withdrawing one direction downgrades the only remaining edge.
	if _, err := svc.Withdraw("b", "eth1", "maintenance", 2); err != nil {
		t.Fatal(err)
	}
	r4, err := svc.CriticalLinks("a", "b")
	if err != nil {
		t.Fatal(err)
	}
	if r4.Status != topology.PathInsufficientEvidence || len(r4.Links) != 0 {
		t.Fatalf("single-sided remainder must report insufficient evidence, got %s %#v", r4.Status, r4.Links)
	}
}
