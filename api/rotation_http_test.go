package api

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"
	"wakeamp"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

func httpService(t *testing.T) (*httptest.Server, *wakeamp.Service, *Client) {
	t.Helper()
	at := time.Unix(100, 0).UTC()
	clock := expiry.NewManualClock(at)
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: inv, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(New(svc).Handler())
	t.Cleanup(server.Close)
	return server, svc, NewClient(server.URL)
}

func TestChassisRotationHTTPWorkflow(t *testing.T) {
	ctx := context.Background()
	_, _, client := httpService(t)
	oldB := packet.Identity{Subtype: 7, Value: "old-b"}
	physB := packet.Identity{Subtype: 7, Value: "b"}

	rotations, err := client.ChassisRotations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rotations) != 0 {
		t.Fatalf("expected no rotations initially, got %#v", rotations)
	}

	declared, err := client.DeclareChassisRotation(ctx, topology.ChassisRotation{From: oldB, To: physB, Reason: "re-badge"})
	if err != nil {
		t.Fatal(err)
	}
	if len(declared) != 1 || declared[0].From.Value != "old-b" {
		t.Fatalf("declaration not returned: %#v", declared)
	}

	// Observations on both sides reconcile into one bilateral link once the
	// rotation attributes the old label to the physical chassis.
	if _, err := client.Observe(ctx, packet.Observation{Agent: "a", LocalPort: "eth1", Chassis: oldB, Port: packet.Identity{Subtype: 5, Value: "eth9"}, TTL: time.Hour, Sequence: 1, ReceivedAt: time.Unix(100, 0).UTC()}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Observe(ctx, packet.Observation{Agent: "b", LocalPort: "eth9", Chassis: packet.Identity{Subtype: 7, Value: "a"}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Hour, Sequence: 1, ReceivedAt: time.Unix(100, 0).UTC()}); err != nil {
		t.Fatal(err)
	}
	links, err := client.Links(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(links.Links) != 1 || links.Links[0].State != topology.Bilateral {
		t.Fatalf("expected one bilateral link, got %#v", links.Links)
	}

	// Revoke and confirm the declaration reports its revocation generation.
	revoked, err := client.RevokeChassisRotation(ctx, oldB, physB, "wrong-mapping")
	if err != nil {
		t.Fatal(err)
	}
	if len(revoked) != 1 || revoked[0].RevokedAtGeneration == 0 {
		t.Fatalf("revocation not recorded: %#v", revoked)
	}
}

func TestChassisRotationHTTPRejectsInvalid(t *testing.T) {
	ctx := context.Background()
	_, _, client := httpService(t)
	// Target chassis "ghost" is not a known inventory chassis.
	bad := topology.ChassisRotation{
		From: packet.Identity{Subtype: 7, Value: "old-b"},
		To:   packet.Identity{Subtype: 7, Value: "ghost"},
	}
	if _, err := client.DeclareChassisRotation(ctx, bad); err == nil {
		t.Fatal("expected invalid rotation to be rejected")
	}
}
