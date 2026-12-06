package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"wakeamp"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

func newAdjServer(t *testing.T) (*httptest.Server, *wakeamp.Service) {
	t.Helper()
	at := time.Unix(5000, 0).UTC()
	clock := expiry.NewManualClock(at)
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: inv, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	observe := func(agent, local string, seq uint64) {
		t.Helper()
		o := packet.Observation{
			Agent: agent, LocalPort: local,
			Chassis: packet.Identity{Subtype: 7, Value: "b"},
			Port:    packet.Identity{Subtype: 5, Value: "eth9"},
			TTL:     100 * time.Second, Sequence: seq, ReceivedAt: at,
		}
		if _, err := svc.ApplyObservation(o); err != nil {
			t.Fatal(err)
		}
	}
	observe("a", "eth1", 1)
	observe("c", "eth7", 1)
	server := httptest.NewServer(New(svc).Handler())
	t.Cleanup(server.Close)
	return server, svc
}

func getJSON(t *testing.T, url string, dst any) {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status %d", url, res.StatusCode)
	}
	var envelope response
	if err := json.NewDecoder(res.Body).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	if !envelope.OK {
		t.Fatalf("envelope not ok: %s", envelope.Error)
	}
	raw, _ := json.Marshal(envelope.Data)
	if err := json.Unmarshal(raw, dst); err != nil {
		t.Fatal(err)
	}
}

func TestAdjudicationHTTPWorkflow(t *testing.T) {
	server, _ := newAdjServer(t)
	base := server.URL

	// The conflict is exposed for an operator to rule on.
	var candidates []ConflictCandidate
	getJSON(t, base+"/v1/conflicts", &candidates)
	if len(candidates) != 1 || candidates[0].RemoteKey != "7:b/eth9" || len(candidates[0].Claims) != 2 {
		t.Fatalf("unexpected conflicts: %#v", candidates)
	}

	// Ruling for a side outside the conflict evidence is rejected.
	badBody := `{"remote_key":"7:b/eth9","winner_source":"a/eth1","loser_source":"z/eth0","operator":"op"}`
	res, err := http.Post(base+"/v1/adjudications", "application/json", strings.NewReader(badBody))
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for an invalid loser, got %d", res.StatusCode)
	}
	res.Body.Close()

	// A valid ruling is accepted and stored.
	goodBody := `{"remote_key":"7:b/eth9","winner_source":"a/eth1","loser_source":"c/eth7","operator":"op-7","note":"rack B re-cable"}`
	res, err = http.Post(base+"/v1/adjudications", "application/json", strings.NewReader(goodBody))
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", res.StatusCode)
	}
	var created struct {
		OK   bool                  `json:"ok"`
		Data topology.Adjudication `json:"data"`
	}
	json.NewDecoder(res.Body).Decode(&created)
	res.Body.Close()
	if !created.OK || created.Data.Operator != "op-7" || created.Data.Note != "rack B re-cable" {
		t.Fatalf("ruling not stored correctly: %#v", created)
	}

	// The links view now carries one suppressed link with retained evidence.
	var view topology.View
	getJSON(t, base+"/v1/links", &view)
	suppressed := 0
	for _, link := range view.Links {
		if link.State == topology.Suppressed {
			suppressed++
			if len(link.Evidence) == 0 {
				t.Fatal("suppressed link lost its evidence")
			}
			if link.Adjudication == nil {
				t.Fatal("suppressed link missing adjudication reference")
			}
		}
	}
	if suppressed != 1 {
		t.Fatalf("expected one suppressed link, got %d", suppressed)
	}

	// The adjudication list shows the active ruling with operator details.
	var statuses []topology.AdjudicationStatus
	getJSON(t, base+"/v1/adjudications", &statuses)
	if len(statuses) != 1 || statuses[0].State != topology.AdjudicationActive {
		t.Fatalf("unexpected adjudication statuses: %#v", statuses)
	}
}

func TestAdjudicationHTTPClient(t *testing.T) {
	server, _ := newAdjServer(t)
	client := NewClient(server.URL)
	ctx := context.Background()

	conflicts, err := client.Conflicts(ctx)
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("client conflicts: %#v %v", conflicts, err)
	}
	ruling, err := client.RecordAdjudication(ctx, "7:b/eth9", "a/eth1", "c/eth7", "op-client", "via client")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(ruling.ID, "adj-") {
		t.Fatalf("unexpected ruling id %s", ruling.ID)
	}
	statuses, err := client.Adjudications(ctx)
	if err != nil || len(statuses) != 1 {
		t.Fatalf("client adjudications: %#v %v", statuses, err)
	}
	// Re-recording the same ruling through the client is idempotent.
	again, err := client.RecordAdjudication(ctx, "7:b/eth9", "a/eth1", "c/eth7", "op-client", "via client")
	if err != nil || again.ID != ruling.ID {
		t.Fatalf("idempotent replay failed: %#v %v", again, err)
	}
	if list, _ := client.Adjudications(ctx); len(list) != 1 {
		t.Fatalf("duplicate ruling created: %#v", list)
	}
}
