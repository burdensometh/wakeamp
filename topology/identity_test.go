package topology

import (
	"testing"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

func typedObs(agent, local, rchassis, rport string, rsubtype uint8, seq uint64, at time.Time) packet.Observation {
	return packet.Observation{
		Agent:      agent,
		LocalPort:  local,
		Chassis:    packet.Identity{Subtype: 7, Value: rchassis},
		Port:       packet.Identity{Subtype: rsubtype, Value: rport},
		TTL:        30 * time.Second,
		Sequence:   seq,
		ReceivedAt: at,
	}
}

func TestEndpointKeyIncludesPortSubtype(t *testing.T) {
	a := Endpoint{Chassis: "7:b", Port: "Eth1", PortSubtype: 5}
	b := Endpoint{Chassis: "7:b", Port: "Eth1", PortSubtype: 7}
	if a.Key() == b.Key() {
		t.Fatalf("same text different subtype collided: %q == %q", a.Key(), b.Key())
	}
	if got, want := a.Key(), "7:b/5:eth1"; got != want {
		t.Fatalf("key = %q, want %q", got, want)
	}
	// Unknown subtype keeps the historical text key shape.
	legacy := Endpoint{Chassis: "7:b", Port: "Eth1"}
	if got, want := legacy.Key(), "7:b/eth1"; got != want {
		t.Fatalf("legacy key = %q, want %q", got, want)
	}
	if legacy.LegacyKey() != a.LegacyKey() {
		t.Fatalf("text projections must agree: %q vs %q", legacy.LegacyKey(), a.LegacyKey())
	}
}

// Same port text reported under two LLDP port subtypes by two observers must
// produce distinct links and distinct endpoint counts.
func TestSamePortTextDifferentSubtypeNoCollision(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"c": {Chassis: packet.Identity{Subtype: 7, Value: "c"}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}},
	}}
	// a sees b's port "Eth1" as interface-name subtype 5.
	if _, err := table.Apply(typedObs("a", "eth1", "b", "Eth1", 5, 1, at)); err != nil {
		t.Fatal(err)
	}
	// c sees the SAME text "Eth1" on b but as locally-assigned subtype 7.
	if _, err := table.Apply(typedObs("c", "eth7", "b", "Eth1", 7, 1, at)); err != nil {
		t.Fatal(err)
	}
	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if len(view.Links) != 2 {
		t.Fatalf("expected two subtype-distinct links, got %d: %#v", len(view.Links), view.Links)
	}
	keys := map[string]struct{}{}
	for _, l := range view.Links {
		keys[l.ID] = struct{}{}
	}
	if len(keys) != 2 {
		t.Fatalf("link ids collided: %v", keys)
	}
	stats := view.Statistics()
	if stats.UniqueEndpoints < 4 {
		t.Fatalf("subtype endpoints counted as one: unique=%d", stats.UniqueEndpoints)
	}
	// The two b/Eth1 identities must appear with distinct keys.
	endpointKeys := map[string]struct{}{}
	for _, l := range view.Links {
		endpointKeys[l.A.Key()] = struct{}{}
		endpointKeys[l.B.Key()] = struct{}{}
	}
	if _, ok := endpointKeys["7:b/5:eth1"]; !ok {
		t.Fatalf("subtype-5 endpoint missing from %v", endpointKeys)
	}
	if _, ok := endpointKeys["7:b/7:eth1"]; !ok {
		t.Fatalf("subtype-7 endpoint missing from %v", endpointKeys)
	}
}

// A reciprocal pair whose peer-reported port subtypes are all 5 must still
// reconcile to one bilateral link with subtype-qualified identity.
func TestSubtypeAwareReciprocalStillBilateral(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}, PortAliases: map[string][]string{"eth1": {"ethernet1"}}},
		"b": {Chassis: packet.Identity{Subtype: 7, Value: "b"}, PortAliases: map[string][]string{"eth9": {"ethernet9"}}},
	}}
	if _, err := table.Apply(typedObs("a", "ethernet1", "b", "eth9", 5, 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Apply(typedObs("b", "ethernet9", "a", "eth1", 5, 1, at)); err != nil {
		t.Fatal(err)
	}
	view := Reconcile(table.Snapshot(at.Add(time.Second)), inv)
	if len(view.Links) != 1 || view.Links[0].State != Bilateral {
		t.Fatalf("expected one bilateral link, got %#v", view.Links)
	}
	l := view.Links[0]
	if l.A.Key() != "7:a/5:eth1" && l.A.Key() != "7:b/5:eth9" {
		t.Fatalf("unexpected A key %q", l.A.Key())
	}
	if l.B.Key() != "7:a/5:eth1" && l.B.Key() != "7:b/5:eth9" {
		t.Fatalf("unexpected B key %q", l.B.Key())
	}
	if l.A.Key() == l.B.Key() {
		t.Fatalf("link endpoints identical: %s", l.A.Key())
	}
	if err := view.Validate(); err != nil {
		t.Fatal(err)
	}
}

// Contradictory subtype evidence for one local source must bind nothing: the
// endpoint stays text-only and the ambiguity is reported, never guessed.
func TestAmbiguousBindingRemainsUnresolved(t *testing.T) {
	at := time.Unix(100, 0).UTC()
	table := neighbor.NewTable()
	inv := Inventory{Agents: map[string]Agent{
		"a": {Chassis: packet.Identity{Subtype: 7, Value: "a"}},
		"x": {Chassis: packet.Identity{Subtype: 7, Value: "x"}},
		"y": {Chassis: packet.Identity{Subtype: 7, Value: "y"}},
	}}
	// a itself has a source endpoint on eth1; x and y both report that port
	// under different LLDP subtypes.
	if _, err := table.Apply(typedObs("a", "eth1", "z", "eth0", 5, 1, at)); err != nil {
		t.Fatal(err)
	}
	// x and y both report agent a's port "eth1" but under different subtypes.
	if _, err := table.Apply(typedObs("x", "ethx", "a", "eth1", 5, 1, at)); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Apply(typedObs("y", "ethy", "a", "eth1", 7, 1, at)); err != nil {
		t.Fatal(err)
	}
	snap := table.Snapshot(at)
	bindings := ResolvePortBindings(snap, inv)
	b, ok := bindings["a/eth1"]
	if !ok {
		t.Fatalf("expected binding key for a/eth1, got %#v", bindings)
	}
	if !b.Ambiguous || b.Subtype != 0 || len(b.Candidates) != 2 {
		t.Fatalf("expected ambiguous unresolved binding, got %#v", b)
	}
	view := Reconcile(snap, inv)
	for _, l := range view.Links {
		for _, ep := range []Endpoint{l.A, l.B} {
			if ep.Agent == "a" && ep.PortSubtype != 0 {
				t.Fatalf("ambiguous local endpoint got a guessed subtype: %#v", ep)
			}
		}
	}
}
