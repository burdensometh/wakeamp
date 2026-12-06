package topology

import (
	"fmt"
	"sort"
	"wakeamp/packet"
)

// ChassisRotation declares that the management identity of one physical chassis
// changed while the box itself stayed in place. From is the identity observed in
// LLDP frames (an old management label), To is the stable physical chassis
// identity. The declaration becomes effective at EffectiveGeneration: evidence
// observed at earlier generations keeps the raw From identity, while evidence at
// or after that generation is attributed to To so both halves of the same device
// reconcile as one.
type ChassisRotation struct {
	From packet.Identity `json:"from"`
	To   packet.Identity `json:"to"`
	// EffectiveGeneration is the first neighbor generation on which From is
	// attributed to To. A generation-bound projection never applies a declaration
	// whose effective generation lies in its future.
	EffectiveGeneration uint64 `json:"effective_generation"`
	// RevokedAtGeneration, when non-zero, marks the declaration invalid from that
	// generation on. Revocation never rewrites history: it only stops the mapping
	// being applied so any real underlying conflict surfaces again.
	RevokedAtGeneration uint64 `json:"revoked_at_generation,omitempty"`
	Reason              string `json:"reason,omitempty"`
}

func (r ChassisRotation) fromKey() string { return r.From.Canonical() }

// activeAt reports whether the rotation is in force for the given neighbor
// generation. A declaration with a future effective generation must never be
// applied to a historical snapshot, and a revoked declaration stops applying at
// its revocation generation.
func (r ChassisRotation) activeAt(generation uint64) bool {
	if generation < r.EffectiveGeneration {
		return false
	}
	if r.RevokedAtGeneration != 0 && generation >= r.RevokedAtGeneration {
		return false
	}
	return true
}

// chassisResolver attributes a raw observed chassis identity to the stable
// physical chassis identity for one specific neighbor generation. It is built
// once per Reconcile call so a historical view can never see a mapping whose
// effective generation lies in its future.
type chassisResolver struct {
	generation uint64
	// alias -> physical identity for rotations active at this generation.
	active map[string]string
	// raw alias -> distinct physical identities that are live behind it at this
	// generation. More than one entry is the forbidden split-brain condition
	// where one old label points at two active devices.
	targets map[string]map[string]struct{}
}

func newChassisResolver(inventory Inventory, generation uint64) chassisResolver {
	r := chassisResolver{
		generation: generation,
		active:     map[string]string{},
		targets:    map[string]map[string]struct{}{},
	}
	for _, rot := range inventory.ChassisRotations {
		if !rot.activeAt(generation) {
			continue
		}
		from := rot.fromKey()
		to := rot.To.Canonical()
		if r.targets[from] == nil {
			r.targets[from] = map[string]struct{}{}
		}
		r.targets[from][to] = struct{}{}
		// ValidateSnapshotInventory rejects overlapping live mappings, but keep a
		// deterministic winner so an invalid-but-loaded inventory cannot make
		// reconciliation nondeterministic.
		if existing, taken := r.active[from]; !taken || to < existing {
			r.active[from] = to
		}
	}
	return r
}

// resolve maps a raw chassis identity to the physical chassis identity in force
// at this generation. Identities without an active rotation pass through
// unchanged, which is what preserves pre-rotation evidence verbatim.
func (r chassisResolver) resolve(chassis packet.Identity) string {
	key := chassis.Canonical()
	if physical, ok := r.active[key]; ok {
		return physical
	}
	return key
}

// splitBrain reports the physical identities live behind one raw alias when more
// than one device is simultaneously reachable under that old label.
func (r chassisResolver) splitBrain(rawChassis string) (map[string]struct{}, bool) {
	targets, ok := r.targets[rawChassis]
	if !ok || len(targets) < 2 {
		return nil, false
	}
	return targets, true
}

// validateChassisRotations extends ValidateSnapshotInventory with the rules that
// keep a rotation declaration from ever naming two active devices at once.
func validateChassisRotations(inventory Inventory) error {
	physical := map[string]struct{}{}
	for name, agent := range inventory.Agents {
		if err := agent.Chassis.Validate(); err != nil {
			return fmt.Errorf("agent %s: %w", name, err)
		}
		physical[agent.Chassis.Canonical()] = struct{}{}
	}
	// from -> rotation windows, used to reject overlapping live windows.
	windows := map[string][]ChassisRotation{}
	for idx, rot := range inventory.ChassisRotations {
		if err := rot.From.Validate(); err != nil {
			return fmt.Errorf("chassis rotation %d: invalid from identity: %w", idx, err)
		}
		if err := rot.To.Validate(); err != nil {
			return fmt.Errorf("chassis rotation %d: invalid to identity: %w", idx, err)
		}
		if rot.From.Canonical() == rot.To.Canonical() {
			return fmt.Errorf("chassis rotation %d: from and to must differ", idx)
		}
		// Revocation takes effect at its own generation, so it must not precede
		// the declaration's effective generation.
		if rot.RevokedAtGeneration != 0 && rot.RevokedAtGeneration < rot.EffectiveGeneration {
			return fmt.Errorf("chassis rotation %d: revocation generation must not precede effective generation", idx)
		}
		// A rotation target names a physical chassis. Requiring it to exist in the
		// inventory keeps declarations from silently pointing at a device the
		// service does not know about.
		if _, ok := physical[rot.To.Canonical()]; !ok {
			return fmt.Errorf("chassis rotation %d: target %s is not a known inventory chassis", idx, rot.To.Canonical())
		}
		// The stable physical chassis must not itself be re-aliased away; chains
		// would make evidence attribution ambiguous.
		if _, ok := physical[rot.From.Canonical()]; ok {
			return fmt.Errorf("chassis rotation %d: source %s is itself an inventory chassis", idx, rot.From.Canonical())
		}
		windows[rot.From.Canonical()] = append(windows[rot.From.Canonical()], rot)
	}
	for from, rots := range windows {
		sorted := append([]ChassisRotation(nil), rots...)
		sort.Slice(sorted, func(i, j int) bool {
			if sorted[i].EffectiveGeneration != sorted[j].EffectiveGeneration {
				return sorted[i].EffectiveGeneration < sorted[j].EffectiveGeneration
			}
			return sorted[i].To.Canonical() < sorted[j].To.Canonical()
		})
		// Two different physical chassis may never be simultaneously live behind
		// one old label. Windows overlap unless the earlier one was revoked before
		// the later one takes effect.
		for i := 0; i < len(sorted); i++ {
			for j := i + 1; j < len(sorted); j++ {
				earlier, later := sorted[i], sorted[j]
				if earlier.To.Canonical() == later.To.Canonical() {
					continue
				}
				end := earlier.RevokedAtGeneration
				if end == 0 || end > later.EffectiveGeneration {
					return fmt.Errorf("chassis alias %s simultaneously maps to %s and %s at generation %d",
						from, earlier.To.Canonical(), later.To.Canonical(), later.EffectiveGeneration)
				}
			}
		}
	}
	return nil
}

// reasonChassisAliasConflict marks links whose raw remote chassis identity is
// declared to denote more than one physical chassis while both are live.
const reasonChassisAliasConflict = "chassis-alias-claims-multiple-devices"

// ReasonChassisAliasConflict is the exported reason code used by link views and
// the independent cold reconciliation when one raw chassis label points at two
// simultaneously active physical devices.
const ReasonChassisAliasConflict = reasonChassisAliasConflict

// ChassisResolver is the exported, generation-bound alias resolver used by the
// independent cold reconciliation so it shares exactly one mapping rule with
// the online projection.
type ChassisResolver struct {
	inner chassisResolver
}

func NewChassisResolver(inventory Inventory, generation uint64) ChassisResolver {
	return ChassisResolver{inner: newChassisResolver(inventory, generation)}
}

// Resolve maps a raw observed chassis identity to the physical chassis identity
// in force for the resolver's generation.
func (c ChassisResolver) Resolve(chassis packet.Identity) string {
	return c.inner.resolve(chassis)
}

// SplitBrain reports the physical identities live behind one raw alias when more
// than one device is simultaneously reachable under that label.
func (c ChassisResolver) SplitBrain(rawChassis string) (map[string]struct{}, bool) {
	return c.inner.splitBrain(rawChassis)
}
