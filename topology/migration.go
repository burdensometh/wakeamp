package topology

import (
	"fmt"
	"sort"
	"strings"
	"time"
	"wakeamp/neighbor"
	"wakeamp/packet"
)

// Migration status vocabulary. The pending status mirrors the API state used
// for records whose LLDP port subtype cannot be evidenced.
const (
	MigrationMapped             = "mapped"
	MigrationPending            = string(PendingConfirmation)
	ReasonPortSubtypeUnknown    = "legacy-port-subtype-unknown"
	ReasonPortSubtypeAmbiguous  = "legacy-port-subtype-ambiguous"
	ReasonChassisSubtypeUnknown = "legacy-chassis-subtype-unknown"
	ReasonIdentityIncomplete    = "legacy-identity-incomplete"
)

// LegacyResolution is the evidence review of one text-only legacy record.
type LegacyResolution struct {
	Index         int               `json:"index"`
	Agent         string            `json:"agent"`
	LocalPort     string            `json:"local_port"`
	RemoteChassis string            `json:"remote_chassis"`
	RemotePort    string            `json:"remote_port"`
	Status        string            `json:"status"` // MigrationMapped | MigrationPending
	Chassis       packet.Identity   `json:"chassis"`
	Port          packet.Identity   `json:"port"`
	Evidence      []string          `json:"evidence,omitempty"`
	Candidates    []packet.Identity `json:"candidates,omitempty"`
	Reason        string            `json:"reason,omitempty"`
}

func canonicalTextMatch(a, b string) bool {
	return packet.CanonicalPort(a) == packet.CanonicalPort(b)
}

// recordMatchesEntry reports whether a legacy text row and a current typed
// neighbor entry describe the same directed observation (same observer and
// same remote endpoint text). Subtypes are intentionally ignored here: they
// are exactly what the correlation is trying to recover.
func recordMatchesEntry(r packet.LegacyRecord, e neighbor.Entry, inv Inventory) bool {
	eo := e.Observation
	agentSame := strings.EqualFold(strings.TrimSpace(eo.Agent), strings.TrimSpace(r.Agent))
	if !agentSame {
		if ra, ok := inv.Agent(r.Agent); ok {
			if ea, ok := inv.Agent(eo.Agent); ok {
				agentSame = ra.Chassis.Canonical() == ea.Chassis.Canonical() ||
					strings.EqualFold(strings.TrimSpace(ra.Chassis.Value), strings.TrimSpace(ea.Chassis.Value))
			}
		}
	}
	if !agentSame {
		return false
	}
	localSame := canonicalTextMatch(eo.LocalPort, r.Local)
	if ra, ok := inv.Agent(r.Agent); ok {
		if ea, ok := inv.Agent(eo.Agent); ok {
			if packet.CanonicalPort(ra.CanonicalLocalPort(r.Local)) ==
				packet.CanonicalPort(ea.CanonicalLocalPort(eo.LocalPort)) {
				localSame = true
			}
		}
	}
	if !localSame {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(eo.Chassis.Value), strings.TrimSpace(r.RemoteChassis)) {
		return false
	}
	return canonicalTextMatch(eo.Port.Value, r.RemotePort)
}

// resolveOneLegacyRecord applies the evidence hierarchy for a single row:
// explicit subtype fields in the legacy document, correlated typed entries in
// the recovered neighbor snapshot, and operator-declared inventory port ids.
// It never invents a subtype: without exactly one evidenced subtype the record
// is returned as pending.
func resolveOneLegacyRecord(r packet.LegacyRecord, snap neighbor.Snapshot, inv Inventory) LegacyResolution {
	res := LegacyResolution{
		Index: r.Index, Agent: r.Agent, LocalPort: r.Local,
		RemoteChassis: r.RemoteChassis, RemotePort: r.RemotePort,
		Status: MigrationPending,
	}
	if strings.TrimSpace(r.RemoteChassis) == "" || strings.TrimSpace(r.RemotePort) == "" ||
		strings.TrimSpace(r.Agent) == "" || strings.TrimSpace(r.Local) == "" {
		res.Reason = ReasonIdentityIncomplete
		return res
	}

	type identityEvidence struct {
		id       packet.Identity
		evidence string
		priority int // lower wins for the chosen concrete identity
	}
	portEv := []identityEvidence{}
	chassisEv := []identityEvidence{}
	evidenceSet := map[string]struct{}{}
	addEvidence := func(s string) {
		if s != "" {
			evidenceSet[s] = struct{}{}
		}
	}

	if r.RemotePortSubtype != 0 {
		portEv = append(portEv, identityEvidence{
			id:       packet.Identity{Subtype: r.RemotePortSubtype, Value: r.RemotePort},
			evidence: fmt.Sprintf("legacy-record:%d:remote_port_subtype", r.Index), priority: 0,
		})
		addEvidence(fmt.Sprintf("legacy-record:%d:remote_port_subtype", r.Index))
	}
	if r.RemoteChassisSubtype != 0 {
		chassisEv = append(chassisEv, identityEvidence{
			id:       packet.Identity{Subtype: r.RemoteChassisSubtype, Value: r.RemoteChassis},
			evidence: fmt.Sprintf("legacy-record:%d:remote_chassis_subtype", r.Index), priority: 0,
		})
		addEvidence(fmt.Sprintf("legacy-record:%d:remote_chassis_subtype", r.Index))
	}

	// Correlation with already-recovered typed observations (the pre-migration
	// new-identity evidence for the same chain).
	for _, e := range snap.Entries {
		if !recordMatchesEntry(r, e, inv) {
			continue
		}
		portEv = append(portEv, identityEvidence{id: e.Observation.Port, evidence: "neighbor:" + e.Key(), priority: 1})
		chassisEv = append(chassisEv, identityEvidence{id: e.Observation.Chassis, evidence: "neighbor:" + e.Key(), priority: 1})
		addEvidence("neighbor:" + e.Key())
	}

	// Operator inventory declarations for the remote chassis owner.
	if targetName, target, ok := inventoryAgentByText(inv, r.RemoteChassis); ok {
		chassisEv = append(chassisEv, identityEvidence{
			id: target.Chassis, evidence: "inventory:" + targetName + ":chassis", priority: 2,
		})
		addEvidence("inventory:" + targetName + ":chassis")
		wantPort := packet.CanonicalPort(r.RemotePort)
		keys := make([]string, 0, len(target.PortIDs))
		for key := range target.PortIDs {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			id := target.PortIDs[key]
			if packet.CanonicalPort(id.Value) != wantPort {
				continue
			}
			ev := "inventory:" + targetName + ":port_ids:" + key
			portEv = append(portEv, identityEvidence{id: id, evidence: ev, priority: 2})
			addEvidence(ev)
		}
	}

	choose := func(evs []identityEvidence) (packet.Identity, []packet.Identity, string) {
		distinct := uniqueIdentities(func() []packet.Identity {
			ids := make([]packet.Identity, 0, len(evs))
			for _, ev := range evs {
				ids = append(ids, ev.id)
			}
			return ids
		}())
		subtypes := map[uint8]struct{}{}
		for _, id := range distinct {
			subtypes[id.Subtype] = struct{}{}
		}
		if len(subtypes) != 1 {
			return packet.Identity{}, distinct, ReasonPortSubtypeUnknown
		}
		// Deterministic choice among equal-subtype spellings: highest priority
		// (explicit record field first), then evidence label.
		best := evs[0]
		for _, ev := range evs[1:] {
			if ev.priority < best.priority || (ev.priority == best.priority && ev.evidence < best.evidence) {
				best = ev
			}
		}
		return best.id, distinct, ""
	}

	portID, portCandidates, portReason := choose(portEv)
	chassisID, chassisCandidates, chassisReason := choose(chassisEv)

	// Port ambiguity is the headline collision case; report its candidates.
	if portReason == ReasonPortSubtypeUnknown && len(portCandidates) > 1 {
		res.Reason = ReasonPortSubtypeAmbiguous
		res.Candidates = portCandidates
	} else if portReason != "" {
		res.Reason = ReasonPortSubtypeUnknown
		if len(portCandidates) > 0 {
			res.Candidates = portCandidates
		}
	} else if chassisReason != "" {
		res.Reason = ReasonChassisSubtypeUnknown
		if len(chassisCandidates) > 1 {
			res.Candidates = chassisCandidates
		}
	} else {
		res.Status = MigrationMapped
		res.Port = portID
		res.Chassis = chassisID
	}

	res.Evidence = make([]string, 0, len(evidenceSet))
	for ev := range evidenceSet {
		res.Evidence = append(res.Evidence, ev)
	}
	sort.Strings(res.Evidence)
	return res
}

func inventoryAgentByText(inv Inventory, text string) (string, Agent, bool) {
	t := strings.TrimSpace(text)
	if a, ok := inv.Agent(t); ok {
		return strings.ToLower(t), a, true
	}
	for name, a := range inv.Agents {
		if strings.EqualFold(strings.TrimSpace(name), t) ||
			strings.EqualFold(strings.TrimSpace(a.Chassis.Value), t) {
			return strings.ToLower(strings.TrimSpace(name)), a, true
		}
	}
	return "", Agent{}, false
}

// ResolveLegacyRecords reviews text-only legacy rows against recovered
// evidence and returns one resolution per row in input order.
func ResolveLegacyRecords(records []packet.LegacyRecord, snap neighbor.Snapshot, inv Inventory) []LegacyResolution {
	out := make([]LegacyResolution, 0, len(records))
	for _, r := range records {
		out = append(out, resolveOneLegacyRecord(r, snap, inv))
	}
	return out
}

// LinkIdentityMapping correlates one old text-scheme link with the new
// subtype-qualified view.
type LinkIdentityMapping struct {
	LegacyLinkID string   `json:"legacy_link_id"`
	NewLinkID    string   `json:"new_link_id,omitempty"`
	Status       string   `json:"status"`
	Signature    string   `json:"signature,omitempty"`
	Candidates   []string `json:"candidates,omitempty"`
	Evidence     []string `json:"evidence,omitempty"`
	Reason       string   `json:"reason,omitempty"`
}

// PendingLink describes an old link whose text signature now matches more than
// one subtype-qualified link, so its subtype cannot be chosen automatically.
type PendingLink struct {
	LegacyLinkID string   `json:"legacy_link_id"`
	Signature    string   `json:"signature"`
	Candidates   []string `json:"candidates"`
	Reason       string   `json:"reason"`
}

// MigrationPlan is the evidence-based correspondence between a legacy view and
// the upgraded view. Aliases contains only uniquely mapped old->new link ids.
type MigrationPlan struct {
	At       time.Time             `json:"at"`
	Mappings []LinkIdentityMapping `json:"mappings"`
	Pending  []PendingLink         `json:"pending,omitempty"`
	Aliases  map[string]string     `json:"aliases,omitempty"`
}

// PlanMigration matches old text-scheme links to new subtype-qualified links by
// their unordered text signature. Exactly one new link per signature yields a
// mapped alias; several mean the same text now names distinct subtype
// identities and the old link is pending confirmation.
func PlanMigration(before, after View) MigrationPlan {
	plan := MigrationPlan{At: after.At, Aliases: map[string]string{}, Mappings: []LinkIdentityMapping{}}
	newBySig := map[string][]Link{}
	for _, l := range after.Links {
		newBySig[l.TextSignature()] = append(newBySig[l.TextSignature()], l)
	}
	oldLinks := append([]Link(nil), before.Links...)
	SortLinks(oldLinks)
	for _, old := range oldLinks {
		sig := old.TextSignature()
		candidates := append([]Link(nil), newBySig[sig]...)
		sort.Slice(candidates, func(i, j int) bool { return candidates[i].ID < candidates[j].ID })
		mapping := LinkIdentityMapping{LegacyLinkID: old.ID, Signature: sig}
		evidence := map[string]struct{}{}
		for _, ev := range old.Evidence {
			evidence[ev.Source] = struct{}{}
		}
		switch len(candidates) {
		case 0:
			continue
		case 1:
			mapping.Status = MigrationMapped
			mapping.NewLinkID = candidates[0].ID
			plan.Aliases[old.ID] = candidates[0].ID
			for _, ev := range candidates[0].Evidence {
				evidence[ev.Source] = struct{}{}
			}
		default:
			mapping.Status = MigrationPending
			mapping.Reason = ReasonPortSubtypeAmbiguous
			for _, c := range candidates {
				mapping.Candidates = append(mapping.Candidates, c.ID)
			}
			plan.Pending = append(plan.Pending, PendingLink{
				LegacyLinkID: old.ID, Signature: sig,
				Candidates: append([]string(nil), mapping.Candidates...),
				Reason:     ReasonPortSubtypeAmbiguous,
			})
		}
		mapping.Evidence = make([]string, 0, len(evidence))
		for s := range evidence {
			mapping.Evidence = append(mapping.Evidence, s)
		}
		sort.Strings(mapping.Evidence)
		plan.Mappings = append(plan.Mappings, mapping)
	}
	sort.Slice(plan.Pending, func(i, j int) bool { return plan.Pending[i].LegacyLinkID < plan.Pending[j].LegacyLinkID })
	return plan
}

// DiffContinuity renders a migration-aware diff: mapped old/new pairs become a
// single annotated "changed" entry so the same physical chain keeps diff
// continuity across the identity upgrade; unresolved old links remain removed
// and their split new links remain added, while the plan lists them pending.
func DiffContinuity(before, after View, plan MigrationPlan) []LinkChange {
	changes := DiffWithAliases(before, after, plan.Aliases)
	evidenceByLegacy := map[string][]string{}
	statusByLegacy := map[string]string{}
	for _, m := range plan.Mappings {
		evidenceByLegacy[m.LegacyLinkID] = m.Evidence
		statusByLegacy[m.LegacyLinkID] = m.Status
	}
	for i := range changes {
		if changes[i].Migration == nil {
			continue
		}
		legacyID := changes[i].Migration.LegacyID
		changes[i].Migration.Evidence = evidenceByLegacy[legacyID]
		if status, ok := statusByLegacy[legacyID]; ok {
			changes[i].Migration.Status = status
		}
	}
	return changes
}

// ProjectLegacy returns a copy of v whose links and evidence endpoints are
// projected onto the historical text-only identity namespace and whose link ids
// are recomputed with the old key formula. It lets an upgraded view be compared
// with an old snapshot on equal footing without losing the new view's evidence.
func ProjectLegacy(v View) View {
	out := v
	out.Links = make([]Link, 0, len(v.Links))
	for _, l := range v.Links {
		l.A.PortSubtype = 0
		l.B.PortSubtype = 0
		for i := range l.Evidence {
			l.Evidence[i].Local.PortSubtype = 0
			l.Evidence[i].Remote.PortSubtype = 0
		}
		l.ID = endpointPairID(l.A, l.B)
		out.Links = append(out.Links, l)
	}
	SortLinks(out.Links)
	return out
}

// LegacyDefaultObservation reconstructs the observation shape the v1 codec
// historically produced (chassis subtype 7 = chassis name, port subtype 5 =
// interface name). It is used ONLY to synthesize the pre-upgrade text-scheme
// view; ProjectLegacy strips the subtype segment again, so no inferred subtype
// enters the migrated identity.
func LegacyDefaultObservation(r packet.LegacyRecord) packet.Observation {
	return packet.Observation{
		Agent:      r.Agent,
		LocalPort:  packet.CanonicalPort(r.Local),
		Chassis:    packet.Identity{Subtype: 7, Value: r.RemoteChassis},
		Port:       packet.Identity{Subtype: 5, Value: r.RemotePort},
		TTL:        time.Duration(r.TTLSeconds) * time.Second,
		Sequence:   r.Sequence,
		ReceivedAt: time.Unix(r.ReceivedUnix, 0).UTC(),
		Aliases:    packet.CanonicalAliases(r.Local),
	}
}

// LegacyMigration is the end-to-end result of opening a text-only legacy
// snapshot, resolving its identities against available evidence, admitting the
// mapped confirmed rows, and bridging the old view to the new view in diffs.
type LegacyMigration struct {
	Path        string             `json:"path,omitempty"`
	At          time.Time          `json:"at"`
	Confirmed   int                `json:"confirmed"`
	Total       int                `json:"total"`
	Admitted    int                `json:"admitted"`
	Expired     int                `json:"expired"`
	Resolutions []LegacyResolution `json:"resolutions"`
	Plan        MigrationPlan      `json:"plan"`
	Changes     []LinkChange       `json:"changes"`
}

// LegacyRecordView opens text-only legacy records as the old-scheme topology
// view (text identity keys and the historical link id formula).
func LegacyRecordView(records []packet.LegacyRecord, at time.Time, inv Inventory) (View, error) {
	table := newLegacyTable(records)
	snap := table.Snapshot(at)
	view := Reconcile(snap, inv)
	return ProjectLegacy(view), nil
}

func newLegacyTable(records []packet.LegacyRecord) *neighbor.Table {
	table := neighbor.NewTable()
	for _, r := range records {
		_, _ = table.Apply(LegacyDefaultObservation(r))
	}
	return table
}
