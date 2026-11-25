package neighbor

import (
	"errors"
	"testing"
	"time"
	"wakeamp/packet"
)

func obs(seq uint64, at time.Time) packet.Observation {
	return packet.Observation{Agent: "a", LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: "b"}, Port: packet.Identity{Subtype: 5, Value: "eth9"}, TTL: 10 * time.Second, Sequence: seq, ReceivedAt: at}
}
func TestRefreshAndExpire(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := NewTable()
	if _, err := table.Apply(obs(1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Apply(obs(2, at.Add(9*time.Second))); err != nil {
		t.Fatal(err)
	}
	if changes := table.Expire(at.Add(10 * time.Second)); len(changes) != 0 {
		t.Fatalf("old deadline expired refreshed row")
	}
	if changes := table.Expire(at.Add(19 * time.Second)); len(changes) != 1 {
		t.Fatalf("expected one expiry, got %d", len(changes))
	}
}
func TestStaleCannotReviveWithdrawn(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := NewTable()
	table.Apply(obs(5, at))
	table.Withdraw("a", "eth1", "operator", 6, at.Add(time.Second))
	if _, err := table.Apply(obs(5, at.Add(2*time.Second))); !errors.Is(err, ErrStaleSequence) {
		t.Fatalf("expected stale, got %v", err)
	}
	e, _ := table.Snapshot(at.Add(2*time.Second)).Find("a", "eth1")
	if e.Status != Withdrawn {
		t.Fatalf("stale frame revived entry")
	}
}
