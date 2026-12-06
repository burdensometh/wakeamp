package api

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
	"wakeamp"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/state"
	"wakeamp/topology"
)

func TestBatchStatusAndCompactEndpoints(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	inventory := topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: inventory, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(svc).Handler())
	defer server.Close()
	client := NewClient(server.URL)
	ctx := context.Background()

	obsA := packet.Observation{Agent: "a", LocalPort: "eth1", Chassis: packet.Identity{Subtype: 7, Value: "b"}, Port: packet.Identity{Subtype: 5, Value: "Ethernet9"}, TTL: 10 * time.Second, Sequence: 1, ReceivedAt: at}
	obsB := packet.Observation{Agent: "b", LocalPort: "Ethernet9", Chassis: packet.Identity{Subtype: 7, Value: "a"}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: 10 * time.Second, Sequence: 1, ReceivedAt: at}
	events := []state.Event{
		{Kind: state.Observe, Observation: &obsA, At: at},
		{Kind: state.Observe, Observation: &obsB, At: at},
	}
	if _, err := client.Batch(ctx, "batch-1", events); err != nil {
		t.Fatal(err)
	}
	status, err := client.BatchStatus(ctx, "batch-1")
	if err != nil {
		t.Fatal(err)
	}
	if !status.Committed || status.Checksum == "" {
		t.Fatalf("batch not committed: %#v", status)
	}
	if err := client.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := client.BatchStatus(ctx, "batch-1")
	if err != nil {
		t.Fatal(err)
	}
	if !after.Committed || after.Checksum != status.Checksum {
		t.Fatalf("commit status lost after compaction: %#v", after)
	}
	missing, err := client.BatchStatus(ctx, "missing")
	if err != nil {
		t.Fatal(err)
	}
	if missing.Committed {
		t.Fatal("unknown batch reported committed")
	}
	if _, err := client.Batch(ctx, "batch-1", events); err != nil {
		t.Fatalf("identical retry rejected: %v", err)
	}
	obsX := packet.Observation{Agent: "a", LocalPort: "eth2", Chassis: packet.Identity{Subtype: 7, Value: "b"}, Port: packet.Identity{Subtype: 5, Value: "Ethernet8"}, TTL: 10 * time.Second, Sequence: 1, ReceivedAt: at}
	if _, err := client.Batch(ctx, "batch-1", []state.Event{{Kind: state.Observe, Observation: &obsX, At: at}}); err == nil {
		t.Fatal("same id with different content accepted")
	}
	links, err := client.Links(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(links.Links) != 1 {
		t.Fatalf("expected one link, got %d", len(links.Links))
	}
}
