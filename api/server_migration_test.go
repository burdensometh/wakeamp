package api

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
	"wakeamp"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

const apiLegacyFixture = `{
  "confirmed": 1,
  "saved_at": 1796025600,
  "observations": [
    {"agent":"leaf-a","local":"Ethernet1","remote_chassis":"leaf-b","remote_port":"Ethernet9","ttl_seconds":30,"sequence":4,"received_unix":1796025600}
  ]
}`

func TestMigrationHTTPEndpoints(t *testing.T) {
	at := time.Unix(1_796_025_600, 0).UTC()
	dir := t.TempDir()
	inv := topology.Inventory{Agents: map[string]topology.Agent{
		"leaf-a": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-a"}},
		"leaf-b": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-b"}},
	}}
	svc, err := wakeamp.New(wakeamp.Options{Clock: expiry.NewManualClock(at), Inventory: inv, StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	// Seed typed evidence for the legacy row (same canonical local port text).
	if _, err := svc.ApplyObservation(packet.Observation{
		Agent: "leaf-a", LocalPort: "Ethernet1",
		Chassis: packet.Identity{Subtype: 7, Value: "leaf-b"},
		Port:    packet.Identity{Subtype: 5, Value: "Ethernet9"},
		TTL:     time.Hour, Sequence: 1, ReceivedAt: at,
	}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "legacy-v1.json")
	if err := os.WriteFile(path, []byte(apiLegacyFixture), 0o644); err != nil {
		t.Fatal(err)
	}

	srv := New(svc)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	client := NewClient(ts.URL)
	ctx := context.Background()

	report, err := client.MigrateLegacy(ctx, path)
	if err != nil {
		t.Fatalf("MigrateLegacy HTTP failed: %v", err)
	}
	if report.Admitted != 1 || len(report.Resolutions) != 1 {
		t.Fatalf("unexpected report: %#v", report)
	}
	if report.Resolutions[0].Status != topology.MigrationMapped || report.Resolutions[0].Port.Subtype != 5 {
		t.Fatalf("legacy row not mapped: %#v", report.Resolutions[0])
	}
	got, err := client.LastMigration(ctx)
	if err != nil {
		t.Fatalf("LastMigration HTTP failed: %v", err)
	}
	if got.Path != path || got.Admitted != 1 {
		t.Fatalf("last migration mismatch: %#v", got)
	}

	// Links served over HTTP carry the subtype-qualified endpoint fields.
	view, err := client.Links(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Links) != 1 {
		t.Fatalf("expected one link, got %#v", view.Links)
	}
	var foundSubtype bool
	for _, ep := range []topology.Endpoint{view.Links[0].A, view.Links[0].B} {
		if ep.PortSubtype == 5 {
			foundSubtype = true
		}
	}
	if !foundSubtype {
		t.Fatalf("HTTP link endpoints missing port subtype: %#v", view.Links[0])
	}
}
