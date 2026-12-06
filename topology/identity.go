package topology

import (
	"sort"
	"strings"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

// PortBinding is the evidence-backed LLDP port subtype for one inventory-known
// local source endpoint ("agent/canonical-local-port").
type PortBinding struct {
	// Subtype is the uniquely evidenced port-id subtype. It is zero when the
	// evidence is missing or contradictory; callers must leave the endpoint in
	// the text namespace in that case.
	Subtype uint8 `json:"subtype"`
	// CanonicalValue is the canonical port text the evidence agrees on.
	CanonicalValue string `json:"canonical_value"`
	// Sources are the neighbor entry keys that reported this identity.
	Sources []string `json:"sources,omitempty"`
	// Ambiguous is true when reports for the same port text disagree on subtype.
	Ambiguous bool `json:"ambiguous,omitempty"`
	// Candidates lists every distinct port identity seen when Ambiguous.
	Candidates []packet.Identity `json:"candidates,omitempty"`
}

func bindingKey(agent, canonicalLocalPort string) string {
	return strings.ToLower(strings.TrimSpace(agent)) + "/" + packet.CanonicalPort(canonicalLocalPort)
}

func uniqueIdentities(ids []packet.Identity) []packet.Identity {
	seen := map[string]struct{}{}
	out := make([]packet.Identity, 0, len(ids))
	for _, id := range ids {
		key := id.Canonical()
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Subtype != out[j].Subtype {
			return out[i].Subtype < out[j].Subtype
		}
		return out[i].Value < out[j].Value
	})
	return out
}

// inventoryAgentKey resolves the inventory map key that owns a reported chassis
// identity. It accepts either the canonical "<subtype>:<value>" identity or a
// bare chassis value matching a declared agent chassis/name.
func inventoryAgentKey(inv Inventory, chassis packet.Identity) (string, Agent, bool) {
	if a, ok := inv.Agent(chassis.Value); ok {
		if a.Chassis.Canonical() == chassis.Canonical() ||
			strings.EqualFold(strings.TrimSpace(a.Chassis.Value), strings.TrimSpace(chassis.Value)) {
			return strings.ToLower(strings.TrimSpace(chassis.Value)), a, true
		}
	}
	for name, a := range inv.Agents {
		if a.Chassis.Canonical() == chassis.Canonical() {
			return strings.ToLower(strings.TrimSpace(name)), a, true
		}
	}
	return "", Agent{}, false
}

// ResolvePortBindings correlates active LLDP reports with inventory local
// ports. A report naming inventory agent T's chassis and a port text that
// canonical-matches one of T's local ports is evidence for that local port's
// LLDP port subtype. The decision is strict: exactly one distinct subtype is
// required; zero reports leave the endpoint text-only and conflicting subtypes
// mark it ambiguous. Nothing is defaulted or guessed.
func ResolvePortBindings(snap neighbor.Snapshot, inv Inventory) map[string]PortBinding {
	return resolvePortBindings(append([]neighbor.Entry(nil), snap.ActiveEntries()...), inv)
}

func sortedUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func resolvePortBindings(active []neighbor.Entry, inv Inventory) map[string]PortBinding {
	sourcesByAgent := map[string][]neighbor.Entry{}
	for _, e := range active {
		key := strings.ToLower(strings.TrimSpace(e.Observation.Agent))
		sourcesByAgent[key] = append(sourcesByAgent[key], e)
	}

	rawPorts := map[string][]packet.Identity{}
	rawSources := map[string][]string{}
	for _, entry := range active {
		o := entry.Observation
		targetKey, target, ok := inventoryAgentKey(inv, o.Chassis)
		if !ok {
			continue
		}
		reportedPort := packet.CanonicalPort(o.Port.Value)
		for _, se := range sourcesByAgent[targetKey] {
			localCanon := target.CanonicalLocalPort(se.Observation.LocalPort)
			if packet.CanonicalPort(localCanon) != reportedPort {
				continue
			}
			key := bindingKey(se.Observation.Agent, localCanon)
			rawPorts[key] = append(rawPorts[key], o.Port)
			rawSources[key] = append(rawSources[key], entry.Key())
		}
	}

	bindings := make(map[string]PortBinding, len(rawPorts))
	for key, ports := range rawPorts {
		sources := sortedUniqueStrings(rawSources[key])
		// Common case: exactly one report evidences the binding. Its subtype is
		// the unique answer without dedup/sort allocations.
		if len(ports) == 1 {
			bindings[key] = PortBinding{
				Subtype:        ports[0].Subtype,
				CanonicalValue: packet.CanonicalPort(ports[0].Value),
				Sources:        sources,
			}
			continue
		}
		distinct := uniqueIdentities(ports)
		b := PortBinding{CanonicalValue: packet.CanonicalPort(distinct[0].Value), Sources: sources}
		subtypes := map[uint8]struct{}{}
		for _, id := range distinct {
			subtypes[id.Subtype] = struct{}{}
		}
		if len(subtypes) == 1 {
			b.Subtype = distinct[0].Subtype
		} else {
			b.Ambiguous = true
			b.Candidates = distinct
		}
		bindings[key] = b
	}
	return bindings
}

// NewLocalEndpoint builds the observer-side endpoint for one observation. The
// port subtype is applied only from a resolved binding; otherwise the endpoint
// stays in the historical text namespace (PortSubtype == 0).
func NewLocalEndpoint(agentName string, agent Agent, rawLocalPort string, bindings map[string]PortBinding) Endpoint {
	localCanon := agent.CanonicalLocalPort(rawLocalPort)
	e := Endpoint{
		Chassis:        agent.Chassis.Canonical(),
		ChassisSubtype: agent.Chassis.Subtype,
		Port:           localCanon,
		Agent:          agentName,
	}
	if b, ok := bindings[bindingKey(agentName, localCanon)]; ok && !b.Ambiguous && b.Subtype != 0 {
		e.PortSubtype = b.Subtype
	}
	return e
}

// NewRemoteEndpoint builds the peer-reported endpoint of an observation. The
// LLDP port subtype is always part of the identity because it came from the
// port-id TLV.
func NewRemoteEndpoint(o packet.Observation) Endpoint {
	return Endpoint{
		Chassis:        o.Chassis.Canonical(),
		ChassisSubtype: o.Chassis.Subtype,
		Port:           packetPort(o.Port.Value),
		PortSubtype:    o.Port.Subtype,
	}
}
