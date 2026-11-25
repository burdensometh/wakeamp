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
