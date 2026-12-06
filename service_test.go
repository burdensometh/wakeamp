package wakeamp

import (
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/state"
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

func TestServiceCompactAndBatchStatus(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	dir := t.TempDir()
	svc, err := New(Options{Clock: clock, Inventory: inv(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	obsA := serviceObs("a", "eth1", "b", "eth9", 1, at)
	obsB := serviceObs("b", "eth9", "a", "eth1", 1, at)
	events := []state.Event{
		{Kind: state.Observe, Observation: &obsA, At: at},
		{Kind: state.Observe, Observation: &obsB, At: at},
	}
	if _, err := svc.CommitBatch("link-up", events); err != nil {
		t.Fatal(err)
	}
	if got := len(svc.View().Links); got != 1 {
		t.Fatalf("expected one link, got %d", got)
	}
	status := svc.BatchStatus("link-up")
	if !status.Committed || status.Source != "v3" || status.Checksum == "" {
		t.Fatalf("batch status %#v", status)
	}
	if svc.BatchStatus("missing").Committed {
		t.Fatal("unknown batch reported committed")
	}
	if err := svc.Compact(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(Options{Clock: clock, Inventory: inv(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(reopened.View().Links); got != 1 {
		t.Fatalf("link lost across compaction: %d", got)
	}
	after := reopened.BatchStatus("link-up")
	if !after.Committed || after.Checksum != status.Checksum {
		t.Fatalf("commit status lost across compaction: %#v", after)
	}
	if _, err := reopened.CommitBatch("link-up", events); err != nil {
		t.Fatalf("identical retry rejected: %v", err)
	}
	obsX := serviceObs("a", "eth2", "b", "eth8", 1, at)
	if _, err := reopened.CommitBatch("link-up", []state.Event{{Kind: state.Observe, Observation: &obsX, At: at}}); err == nil {
		t.Fatal("same id with different content accepted")
	}
	if err := reopened.Verify(); err != nil {
		t.Fatal(err)
	}
}
