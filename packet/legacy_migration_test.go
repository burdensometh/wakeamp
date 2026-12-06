package packet

import (
	"encoding/json"
	"testing"
)

func TestDecodeLegacyRecordsKeepsUnknownSubtypes(t *testing.T) {
	raw := []byte(`[
		{"agent":"a","local":"Eth1","remote_chassis":"b","remote_port":"Eth9","ttl_seconds":30,"sequence":1,"received_unix":100},
		{"agent":"b","local":"Eth9","remote_chassis":"a","remote_port":"MacPort","remote_port_subtype":3,"remote_chassis_subtype":7,"ttl_seconds":30,"sequence":2,"received_unix":100}
	]`)
	records, err := DecodeLegacyRecords(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(records))
	}
	if records[0].RemotePortSubtype != 0 || records[0].PortIdentity().Subtype != 0 {
		t.Fatalf("missing subtype must stay unknown: %#v", records[0])
	}
	if records[1].RemotePortSubtype != 3 || records[1].RemoteChassisSubtype != 7 {
		t.Fatalf("explicit subtypes not decoded: %#v", records[1])
	}
	if got := records[1].PortIdentity(); got.Subtype != 3 || got.Value != "MacPort" {
		t.Fatalf("bad port identity %#v", got)
	}
}

func TestEncodeLegacyV1PreservesSubtypes(t *testing.T) {
	o := sampleObservation() // chassis 7, port 5
	raw, err := EncodeLegacyV1([]Observation{o})
	if err != nil {
		t.Fatal(err)
	}
	var rows []LegacyObservationV1
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].RemotePortSubtype != 5 || rows[0].RemoteChassisSubtype != 7 {
		t.Fatalf("subtypes not preserved in legacy encoding: %#v", rows[0])
	}
	// The historical decoder round-trips the typed row through the defaults path.
	got, err := DecodeLegacyV1(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Port.Subtype != 5 || got[0].Chassis.Subtype != 7 {
		t.Fatalf("round trip lost subtypes: %#v", got[0])
	}
}
