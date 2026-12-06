package topology

import (
	"sort"
	"strconv"
	"sync"
	"wakeamp/packet"
)

// ChassisRegistry holds every chassis alias rotation declaration known to a
// running service: the static inventory baseline plus declarations and
// revocations replayed from (or written to) the durable journal. It produces
// the ChassisRotations slice fed into Reconcile and is safe for concurrent use.
type ChassisRegistry struct {
	mu sync.RWMutex
	// declaration key (from->to@effective) -> rotation.
	declarations map[string]ChassisRotation
	// revocations keyed by from->to, recording the generation that invalidates
	// the matching declaration.
	revocations map[string]uint64
}

func rotationDeclKey(r ChassisRotation) string {
	return r.From.Canonical() + "->" + r.To.Canonical() + "@" +
		strconv.FormatUint(r.EffectiveGeneration, 10)
}
func rotationPairKey(from, to packet.Identity) string {
	return from.Canonical() + "->" + to.Canonical()
}

func NewChassisRegistry(baseline []ChassisRotation) *ChassisRegistry {
	r := &ChassisRegistry{
		declarations: map[string]ChassisRotation{},
		revocations:  map[string]uint64{},
	}
	for _, rot := range baseline {
		// Baseline declarations are static config; keep them verbatim.
		r.declarations[rotationDeclKey(rot)] = rot
	}
	return r
}

// Declare records a rotation. Re-declaring the same from/to/effective window is
// idempotent so a replayed journal cannot fail on a duplicate.
func (r *ChassisRegistry) Declare(rot ChassisRotation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := rotationDeclKey(rot)
	if existing, ok := r.declarations[key]; ok {
		// Preserve a richer reason if the incoming one is empty.
		if rot.Reason == "" {
			rot.Reason = existing.Reason
		}
	}
	r.declarations[key] = rot
}

// Revoke marks every declaration for the from->to pair invalid at generation g.
// It never deletes history: declarations stay on record with their revocation
// generation so historical views remain reconstructible.
func (r *ChassisRegistry) Revoke(from, to packet.Identity, atGeneration uint64, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	pair := rotationPairKey(from, to)
	if prior, ok := r.revocations[pair]; !ok || atGeneration < prior {
		r.revocations[pair] = atGeneration
	}
	for key, rot := range r.declarations {
		if rotationPairKey(rot.From, rot.To) != pair {
			continue
		}
		if rot.RevokedAtGeneration == 0 || atGeneration < rot.RevokedAtGeneration {
			rot.RevokedAtGeneration = atGeneration
			if reason != "" {
				rot.Reason = reason
			}
			r.declarations[key] = rot
		}
	}
}

// Rotations returns the effective declaration set in a stable order, with any
// recorded revocation applied. The result is what Inventory.ChassisRotations
// should carry.
func (r *ChassisRegistry) Rotations() []ChassisRotation {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ChassisRotation, 0, len(r.declarations))
	for _, rot := range r.declarations {
		if g, ok := r.revocations[rotationPairKey(rot.From, rot.To)]; ok {
			if rot.RevokedAtGeneration == 0 || g < rot.RevokedAtGeneration {
				rot.RevokedAtGeneration = g
			}
		}
		out = append(out, rot)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].From.Canonical() != out[j].From.Canonical() {
			return out[i].From.Canonical() < out[j].From.Canonical()
		}
		if out[i].To.Canonical() != out[j].To.Canonical() {
			return out[i].To.Canonical() < out[j].To.Canonical()
		}
		return out[i].EffectiveGeneration < out[j].EffectiveGeneration
	})
	return out
}

// Inventory returns a copy of the supplied agents paired with the current
// rotation declarations, ready to hand to Reconcile.
func (r *ChassisRegistry) Inventory(agents map[string]Agent) Inventory {
	return Inventory{Agents: agents, ChassisRotations: r.Rotations()}
}

// Validate checks the current declaration set against the inventory rules.
func (r *ChassisRegistry) Validate(agents map[string]Agent) error {
	return ValidateSnapshotInventory(r.Inventory(agents))
}

// ApplyRotation satisfies state.RotationApplier so the store can feed durable
// journal events straight into the registry without state importing topology.
func (r *ChassisRegistry) ApplyRotation(from, to packet.Identity, effectiveGeneration uint64, reason string) {
	r.Declare(ChassisRotation{From: from, To: to, EffectiveGeneration: effectiveGeneration, Reason: reason})
}

// RevokeRotation satisfies state.RotationApplier.
func (r *ChassisRegistry) RevokeRotation(from, to packet.Identity, atGeneration uint64, reason string) {
	r.Revoke(from, to, atGeneration, reason)
}
