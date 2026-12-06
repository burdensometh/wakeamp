package state

import (
	"os"
	"path/filepath"
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func observation(agent, local, remote, rport string, seq uint64, at time.Time) packet.Observation {
	return packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: rport}, TTL: 30 * time.Second, Sequence: seq, ReceivedAt: at}
}
func TestAtomicBatchAndRecovery(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	b := observation("b", "eth9", "a", "eth1", 1, at)
	snap, changes, err := store.Commit(table, Batch{ID: "pair-1", CommittedAt: at, Events: []Event{{Kind: Observe, Observation: &a, At: at}, {Kind: Observe, Observation: &b, At: at}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Entries) != 2 {
		t.Fatalf("batch not complete")
	}
	if len(changes) != 2 || changes[0].Generation != 1 || changes[1].Generation != 2 {
		t.Fatalf("bad change records %#v", changes)
	}
	fresh := neighbor.NewTable()
	store2, _ := Open(dir, nil)
	receipt, err := store2.Recover(fresh, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if receipt.EventsApplied != 2 || len(fresh.Snapshot(at.Add(time.Second)).Entries) != 2 {
		t.Fatalf("bad recovery %#v", receipt)
	}
}
func TestIgnoresPartialTail(t *testing.T) {
	dir := t.TempDir()
	store, _ := Open(dir, nil)
	table := neighbor.NewTable()
	at := time.Unix(100, 0).UTC()
	a := observation("a", "eth1", "b", "eth9", 1, at)
	if _, _, err := store.Commit(table, Batch{ID: "one", CommittedAt: at, Events: []Event{{Kind: Observe, Observation: &a, At: at}}}); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "events-v2.jsonl"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString("{partial")
	f.Close()
	fresh := neighbor.NewTable()
	store2, _ := Open(dir, nil)
	r, err := store2.Recover(fresh, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if r.IgnoredTailBytes == 0 || len(fresh.Snapshot(at).Entries) != 1 {
		t.Fatalf("tail handling %#v", r)
	}
}
