package wakeamp_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"wakeamp"
	"wakeamp/api"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

func logicalAPIInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
}

func logicalAPIObs(agent, local, remote, rport, agg string, seq uint64, at time.Time) packet.Observation {
	return packet.Observation{
		Agent:         agent,
		LocalPort:     local,
		Chassis:       packet.Identity{Subtype: 7, Value: remote},
		Port:          packet.Identity{Subtype: 5, Value: rport},
		TTL:           30 * time.Second,
		Sequence:      seq,
		ReceivedAt:    at,
		AggregationID: agg,
	}
}

// memberForPorts returns the logical member whose canonical endpoints use the
// given local-side ports on agents a and b.
func memberForPorts(l *topology.LogicalLink, portA, portB string) (topology.LogicalMember, bool) {
	for _, m := range l.Members {
		ports := map[string]struct{}{m.A.Port: {}, m.B.Port: {}}
		if _, ok := ports[portA]; !ok {
			continue
		}
		if _, ok := ports[portB]; !ok {
			continue
		}
		return m, true
	}
	return topology.LogicalMember{}, false
}

func TestServiceLogicalLinksHTTPAndRemovalStability(t *testing.T) {
	at := time.Unix(1_700_000_000, 0).UTC()
	clock := expiry.NewManualClock(at)
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: logicalAPIInventory(), StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	rows := []packet.Observation{
		logicalAPIObs("a", "eth1", "b", "eth9", "po1", 1, at),
		logicalAPIObs("b", "eth9", "a", "eth1", "po1", 1, at),
		logicalAPIObs("a", "eth2", "b", "eth10", "po1", 1, at),
		logicalAPIObs("b", "eth10", "a", "eth2", "po1", 1, at),
	}
	for _, o := range rows {
		if _, err := svc.ApplyObservation(o); err != nil {
			t.Fatal(err)
		}
	}

	direct := svc.LogicalLinks()
	if len(direct) != 1 || direct[0].State != topology.Bilateral || len(direct[0].Members) != 2 || len(direct[0].Evidence) != 4 {
		t.Fatalf("service logical projection wrong: %#v", direct)
	}
	groupID := direct[0].ID
	survivor, ok := memberForPorts(&direct[0], "eth1", "eth9")
	if !ok {
		t.Fatalf("surviving eth1/eth9 member not found: %#v", direct[0].Members)
	}
	removed, ok := memberForPorts(&direct[0], "eth2", "eth10")
	if !ok {
		t.Fatalf("removed eth2/eth10 member not found: %#v", direct[0].Members)
	}

	server := httptest.NewServer(api.New(svc).Handler())
	defer server.Close()

	client := api.NewClient(server.URL)
	viaClient, err := client.LogicalLinks(context.Background())
	if err != nil {
		t.Fatalf("client LogicalLinks: %v", err)
	}
	if len(viaClient) != 1 || viaClient[0].ID != groupID || len(viaClient[0].Members) != 2 {
		t.Fatalf("HTTP client projection mismatch: %#v", viaClient)
	}

	resp, err := http.Get(server.URL + "/v1/logical-links")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("unexpected content type %q", ct)
	}

	// Remove the eth2/eth10 member through the service withdrawal path.
	if _, err := svc.Withdraw("a", "eth2", "member-removed", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Withdraw("b", "eth10", "member-removed", 2); err != nil {
		t.Fatal(err)
	}
	after := svc.LogicalLinks()
	if len(after) != 1 {
		t.Fatalf("logical group should survive with one member: %#v", after)
	}
	if after[0].ID != groupID {
		t.Fatalf("logical identity changed via service removal: %s -> %s", groupID, after[0].ID)
	}
	if len(after[0].Members) != 1 || after[0].Members[0].LinkID != survivor.LinkID {
		t.Fatalf("healthy member changed identity after removal: %#v (survivor %s)", after[0].Members, survivor.LinkID)
	}
	if after[0].Members[0].LinkID == removed.LinkID {
		t.Fatal("removed member still projected")
	}
	if after[0].State != topology.Bilateral {
		t.Fatalf("surviving healthy member should keep bilateral rollup, got %s", after[0].State)
	}

	// The authoritative physical view keeps exactly the surviving link with
	// its original content-addressed identity.
	view := svc.View()
	if len(view.Links) != 1 || view.Links[0].ID != survivor.LinkID || view.Links[0].State != topology.Bilateral {
		t.Fatalf("physical view after removal unexpected: %#v", view.Links)
	}
}
