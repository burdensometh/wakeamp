package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"wakeamp"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

func TestCriticalEndpoint(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	inventory := topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
	svc, err := wakeamp.New(wakeamp.Options{Clock: expiry.NewManualClock(at), Inventory: inventory, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	observe := func(agent, local, remote string) {
		_, err := svc.ApplyObservation(packet.Observation{Agent: agent, LocalPort: local, Chassis: packet.Identity{Subtype: 7, Value: remote}, Port: packet.Identity{Subtype: 5, Value: "eth1"}, TTL: time.Minute, Sequence: 1, ReceivedAt: at})
		if err != nil {
			t.Fatal(err)
		}
	}
	observe("a", "eth1", "b")
	observe("b", "eth1", "a")
	server := httptest.NewServer(New(svc).Handler())
	defer server.Close()

	resp, err := http.Get(server.URL + "/v1/critical?from=a&to=b")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}
	var envelope struct {
		OK         bool                    `json:"ok"`
		Generation uint64                  `json:"generation"`
		Data       topology.CriticalReport `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	if !envelope.OK || envelope.Generation != envelope.Data.Generation {
		t.Fatalf("envelope generation must match the report generation: %#v", envelope)
	}
	if envelope.Data.Status != topology.PathConnected || len(envelope.Data.Links) != 1 {
		t.Fatalf("expected one critical link, got %#v", envelope.Data)
	}
	if len(envelope.Data.Links[0].Evidence) != 2 {
		t.Fatalf("critical link must carry its evidence, got %#v", envelope.Data.Links[0])
	}

	bad, err := http.Get(server.URL + "/v1/critical?from=a")
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing to chassis must be rejected, got %d", bad.StatusCode)
	}
}
