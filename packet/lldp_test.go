package packet

import (
	"errors"
	"testing"
	"time"
)

func sampleObservation() Observation {
	return Observation{Agent: "leaf-a", LocalPort: "Interface Ethernet1", Chassis: Identity{Subtype: 7, Value: "leaf-b"}, Port: Identity{Subtype: 5, Value: "Ethernet9"}, TTL: 30 * time.Second, Sequence: 7, ReceivedAt: time.Unix(100, 0).UTC(), SystemName: "leaf-b", PortDescription: "uplink", AggregationID: "bond-17"}
}
func TestRoundTripFrame(t *testing.T) {
	want := sampleObservation()
	frame, err := Encode(want, [6]byte{2, 0, 0, 0, 0, 1})
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(frame, DecodeOptions{Agent: want.Agent, LocalPort: want.LocalPort, Sequence: want.Sequence, ReceivedAt: want.ReceivedAt, StrictOrder: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.RemoteKey() != want.RemoteKey() || got.TTL != want.TTL || got.AggregationID != want.AggregationID {
		t.Fatalf("round trip mismatch: %#v", got)
	}
	if got.LocalPort != "ethernet1" {
		t.Fatalf("alias not normalized: %q", got.LocalPort)
	}
}
func TestMandatoryTLVFailures(t *testing.T) {
	o := sampleObservation()
	frame, err := Encode(o, [6]byte{})
	if err != nil {
		t.Fatal(err)
	}
	truncated := frame[:len(frame)-3]
	if _, err := Decode(truncated, DecodeOptions{Agent: o.Agent, LocalPort: o.LocalPort}); !errors.Is(err, ErrTruncated) {
		t.Fatalf("expected truncated, got %v", err)
	}
}
func TestLegacyRoundTrip(t *testing.T) {
	rows := []Observation{sampleObservation()}
	raw, err := EncodeLegacyV1(rows)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeLegacyV1(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].SourceKey() != "leaf-a/ethernet1" {
		t.Fatalf("unexpected legacy result %#v", got)
	}
}
