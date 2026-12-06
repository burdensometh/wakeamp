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

func testService(t *testing.T) *wakeamp.Service {
	t.Helper()
	clock := expiry.NewManualClock(time.Unix(100, 0).UTC())
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
	}}
	svc, err := wakeamp.New(wakeamp.Options{Clock: clock, Inventory: inv, StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func postObservation(t *testing.T, svc *wakeamp.Service, agent, local, remote, rport string, seq uint64, at time.Time) {
	t.Helper()
	if _, err := svc.ApplyObservation(packet.Observation{
		Agent: agent, LocalPort: local,
		Chassis: packet.Identity{Subtype: 7, Value: remote},
		Port:    packet.Identity{Subtype: 5, Value: rport},
		TTL:     time.Minute, Sequence: seq, ReceivedAt: at,
	}); err != nil {
		t.Fatal(err)
	}
}

func getData(t *testing.T, handler http.Handler, path string, into any) {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
	if rec.Code != 200 {
		t.Fatalf("%s: status %d body %s", path, rec.Code, rec.Body.String())
	}
	var env response
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(env.Data)
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatal(err)
	}
}

func TestMovesEndpointTracksLifecycle(t *testing.T) {
	svc := testService(t)
	handler := New(svc).Handler()
	at := time.Unix(100, 0).UTC()

	postObservation(t, svc, "a", "eth1", "b", "eth9", 1, at)
	postObservation(t, svc, "b", "eth9", "a", "eth1", 1, at)
	postObservation(t, svc, "c", "eth2", "b", "eth9", 1, at.Add(time.Second))

	var view topology.View
	getData(t, handler, "/v1/links", &view)
	var pending bool
	for _, link := range view.Links {
		if link.State == topology.Bilateral && link.Pending {
			pending = true
		}
	}
	if !pending {
		t.Fatalf("expected a pending bilateral link, got %#v", view.Links)
	}

	var report MoveReport
	getData(t, handler, "/v1/moves", &report)
	if len(report.Moves) == 0 || report.Moves[len(report.Moves)-1].State != topology.MoveCandidate {
		t.Fatalf("expected candidate move via API, got %#v", report)
	}

	postObservation(t, svc, "b", "eth9", "c", "eth2", 2, at.Add(2*time.Second))
	getData(t, handler, "/v1/moves", &report)
	if len(report.Moves) == 0 || report.Moves[len(report.Moves)-1].State != topology.MoveConfirmed {
		t.Fatalf("expected confirmed move via API, got %#v", report)
	}
}
