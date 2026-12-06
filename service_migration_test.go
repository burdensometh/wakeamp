package wakeamp

import (
	"os"
	"path/filepath"
	"testing"
	"time"
	"wakeamp/expiry"
	"wakeamp/packet"
	"wakeamp/topology"
)

const serviceLegacyFixture = `{
  "confirmed": 2,
  "saved_at": 1796025600,
  "observations": [
    {"agent":"leaf-a","local":"Ethernet1","remote_chassis":"leaf-b","remote_port":"Ethernet9","ttl_seconds":30,"sequence":4,"received_unix":1796025600},
    {"agent":"leaf-b","local":"Ethernet9","remote_chassis":"leaf-a","remote_port":"Ethernet1","ttl_seconds":30,"sequence":7,"received_unix":1796025600},
    {"agent":"leaf-a","local":"Ethernet2","remote_chassis":"unknown-tail","remote_port":"Ethernet5","ttl_seconds":30,"sequence":1,"received_unix":1796025600}
  ]
}`

func migrationInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"leaf-a": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-a"}, PortAliases: map[string][]string{
			"ethernet1": {"eth1", "Et1", "Interface Ethernet1"},
		}},
		"leaf-b": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-b"}, PortAliases: map[string][]string{
			"ethernet9": {"eth9", "Et9"},
		}},
	}}
}

func newMigrationService(t *testing.T, at time.Time) (*Service, string) {
	t.Helper()
	dir := t.TempDir()
	clock := expiry.NewManualClock(at)
	svc, err := New(Options{Clock: clock, Inventory: migrationInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	return svc, dir
}

func writeMigrationFixture(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "legacy-v1.json")
	if err := os.WriteFile(path, []byte(serviceLegacyFixture), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// A bare legacy snapshot with no subtype evidence opens successfully but every
// confirmed record is marked pending-confirmation; nothing is guessed or
// admitted as a typed link.
func TestServiceMigrationBareSnapshotPending(t *testing.T) {
	at := time.Unix(1_796_025_600, 0).UTC()
	svc, dir := newMigrationService(t, at)
	path := writeMigrationFixture(t, dir)

	report, err := svc.MigrateLegacyFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if report.Confirmed != 2 || report.Admitted != 0 {
		t.Fatalf("unexpected admission: %#v", report)
	}
	pending := 0
	for _, r := range report.Resolutions {
		if r.Status == topology.MigrationPending {
			pending++
			if r.Port.Subtype != 0 {
				t.Fatalf("pending record carries guessed subtype: %#v", r)
			}
		}
	}
	if pending != 3 { // two confirmed pair rows plus the unconfirmed tail row
		t.Fatalf("expected 3 pending resolutions, got %d: %#v", pending, report.Resolutions)
	}
	if len(report.Plan.Mappings) != 0 {
		t.Fatalf("no evidence means no identity mapping: %#v", report.Plan.Mappings)
	}
	got, ok := svc.LastMigration()
	if !ok || got.Path != path {
		t.Fatalf("last migration not retained: ok=%v report=%#v", ok, got)
	}
	// The service remains healthy and its independent oracle agrees.
	if err := svc.Verify(); err != nil {
		t.Fatal(err)
	}
}

// When the same chains already exist as subtype-qualified observations, the
// legacy rows map to the new identity, are admitted durably, and the migration
// diff keeps the real same links continuous (one changed entry with a mapping
// annotation instead of removed+added).
func TestServiceMigrationWithEvidenceContinuity(t *testing.T) {
	at := time.Unix(1_796_025_600, 0).UTC()
	svc, dir := newMigrationService(t, at)
	path := writeMigrationFixture(t, dir)

	seed := func(agent, local, remote, rport string) {
		t.Helper()
		o := packet.Observation{
			Agent: agent, LocalPort: local,
			Chassis: packet.Identity{Subtype: 7, Value: remote},
			Port:    packet.Identity{Subtype: 5, Value: rport},
			TTL:     time.Hour, Sequence: 1, ReceivedAt: at,
		}
		if _, err := svc.ApplyObservation(o); err != nil {
			t.Fatal(err)
		}
	}
	seed("leaf-a", "Et1", "leaf-b", "Ethernet9")
	seed("leaf-b", "Et9", "leaf-a", "Ethernet1")

	report, err := svc.MigrateLegacy(path)
	if err != nil {
		t.Fatal(err)
	}
	if report.Admitted != 2 {
		t.Fatalf("expected both confirmed rows admitted, report=%#v", report)
	}
	for _, r := range report.Resolutions[:2] {
		if r.Status != topology.MigrationMapped || r.Port.Subtype != 5 {
			t.Fatalf("legacy row not mapped to evidenced subtype 5: %#v", r)
		}
	}
	if len(report.Plan.Mappings) != 1 || report.Plan.Mappings[0].Status != topology.MigrationMapped {
		t.Fatalf("expected one continuity mapping: %#v", report.Plan.Mappings)
	}
	if len(report.Changes) != 1 || report.Changes[0].Kind != "changed" {
		t.Fatalf("expected exactly one continuity change, got %#v", report.Changes)
	}
	ch := report.Changes[0]
	if ch.Migration == nil || ch.Migration.NewID != report.Plan.Aliases[ch.Migration.LegacyID] {
		t.Fatalf("change missing migration annotation: %#v", ch.Migration)
	}
	// Current view is one bilateral subtype-aware link and the oracle/audit
	// agree with the online projection.
	view := svc.View()
	if len(view.Links) != 1 || view.Links[0].State != topology.Bilateral {
		t.Fatalf("post-migration view unexpected: %#v", view.Links)
	}
	if err := svc.Verify(); err != nil {
		t.Fatalf("oracle mismatch after migration: %v", err)
	}
	if audit := svc.Audit(); audit.Error() != nil {
		t.Fatalf("audit violations after migration: %v", audit.Error())
	}

	// Reopening the state directory replays the journal including the migrated
	// batches; the resolved subtype identity survives restart.
	reopened, err := New(Options{Clock: expiry.NewManualClock(at), Inventory: migrationInventory(), StateDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	rview := reopened.View()
	if len(rview.Links) != 1 || rview.Links[0].State != topology.Bilateral {
		t.Fatalf("reopened view unexpected: %#v", rview.Links)
	}
	if err := reopened.Verify(); err != nil {
		t.Fatalf("reopened oracle mismatch: %v", err)
	}
}
