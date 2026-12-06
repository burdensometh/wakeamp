package state

import (
	"os"
	"path/filepath"
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
	"wakeamp/topology"
)

const legacyFixture = `{
  "confirmed": 2,
  "saved_at": 1796025600,
  "observations": [
    {"agent":"leaf-a","local":"Ethernet1","remote_chassis":"leaf-b","remote_port":"Ethernet9","ttl_seconds":30,"sequence":4,"received_unix":1796025600},
    {"agent":"leaf-b","local":"Ethernet9","remote_chassis":"leaf-a","remote_port":"Ethernet1","ttl_seconds":30,"sequence":7,"received_unix":1796025600},
    {"agent":"leaf-a","local":"Ethernet2","remote_chassis":"unknown-tail","remote_port":"Ethernet5","ttl_seconds":30,"sequence":1,"received_unix":1796025600}
  ]
}`

func legacyInventory() topology.Inventory {
	return topology.Inventory{Agents: map[string]topology.Agent{
		"leaf-a": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-a"}, PortAliases: map[string][]string{"ethernet1": {"eth1", "Et1"}}},
		"leaf-b": {Chassis: packet.Identity{Subtype: 7, Value: "leaf-b"}, PortAliases: map[string][]string{"ethernet9": {"eth9", "Et9"}}},
	}}
}

func writeLegacy(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "legacy-v1.json")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadLegacyExampleFixture(t *testing.T) {
	doc, records, err := LoadLegacyV1("../examples/legacy-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if doc.Confirmed != 2 || len(records) != 3 {
		t.Fatalf("bad fixture parse: confirmed=%d records=%d", doc.Confirmed, len(records))
	}
	for _, r := range records {
		if r.RemotePortSubtype != 0 || r.RemoteChassisSubtype != 0 {
			t.Fatalf("old fixture must carry unknown subtypes, got %#v", r)
		}
	}
}

func TestImportV1BareRecordsStayPending(t *testing.T) {
	at := time.Unix(1_796_025_600, 0).UTC()
	path := writeLegacy(t, legacyFixture)
	table := neighbor.NewTable()
	report, err := ImportV1Detailed(path, table, at, legacyInventory())
	if err != nil {
		t.Fatal(err)
	}
	if report.Confirmed != 2 || report.Total != 3 {
		t.Fatalf("bad report counts: %#v", report)
	}
	if report.Admitted != 0 {
		t.Fatalf("no subtype evidence must admit nothing, admitted=%d", report.Admitted)
	}
	if len(report.Pending) != 2 {
		t.Fatalf("confirmed rows should be pending, got %#v", report.Pending)
	}
	for _, r := range report.Pending {
		if r.Status != topology.MigrationPending || r.Port.Subtype != 0 {
			t.Fatalf("pending row must not be typed: %#v", r)
		}
	}
	if len(table.Snapshot(at).Entries) != 0 {
		t.Fatalf("pending rows must not enter authoritative table")
	}
	// The historical-signature entry point still opens the file and reports
	// the confirmed watermark without error.
	table2 := neighbor.NewTable()
	n, err := ImportV1(path, table2, at)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("ImportV1 returned watermark %d", n)
	}
}

func TestImportV1MapsCorrelatedEvidence(t *testing.T) {
	at := time.Unix(1_796_025_600, 0).UTC()
	path := writeLegacy(t, legacyFixture)
	table := neighbor.NewTable()
	// Existing typed evidence for the same chains uses port subtype 7.
	seed := func(agent, local, remote, rport string, seq uint64) {
		t.Helper()
		if _, err := table.Apply(packet.Observation{
			Agent: agent, LocalPort: local,
			Chassis: packet.Identity{Subtype: 7, Value: remote},
			Port:    packet.Identity{Subtype: 7, Value: rport},
			TTL:     time.Hour, Sequence: seq, ReceivedAt: at,
		}); err != nil {
			t.Fatal(err)
		}
	}
	seed("leaf-a", "Et1", "leaf-b", "Ethernet9", 1)
	seed("leaf-b", "Et9", "leaf-a", "Ethernet1", 1)

	report, err := ImportV1Detailed(path, table, at, legacyInventory())
	if err != nil {
		t.Fatal(err)
	}
	if report.Admitted != 2 || len(report.Pending) != 0 {
		t.Fatalf("expected both confirmed rows mapped: %#v", report)
	}
	for _, r := range report.Resolutions[:2] {
		if r.Status != topology.MigrationMapped || r.Port.Subtype != 7 {
			t.Fatalf("expected subtype 7 mapping: %#v", r)
		}
	}
	snap := table.Snapshot(at.Add(time.Second))
	entry, ok := snap.Find("leaf-a", "Ethernet1")
	if !ok {
		t.Fatalf("legacy source entry missing: %#v", snap.Entries)
	}
	if entry.Observation.Port.Subtype != 7 {
		t.Fatalf("imported observation lost resolved subtype: %#v", entry.Observation.Port)
	}
	view := topology.Reconcile(snap, legacyInventory())
	if len(view.Links) != 1 || view.Links[0].State != topology.Bilateral {
		t.Fatalf("expected continuous bilateral link after import: %#v", view.Links)
	}
}

func TestImportV1RejectsBadWatermark(t *testing.T) {
	bad := `{"confirmed": 9, "saved_at": 1, "observations": []}`
	path := writeLegacy(t, bad)
	table := neighbor.NewTable()
	if _, err := ImportV1Detailed(path, table, time.Now(), legacyInventory()); err == nil {
		t.Fatal("expected invalid watermark error")
	}
}
