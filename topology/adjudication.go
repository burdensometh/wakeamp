package topology

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strconv"
	"strings"
	"time"
	"wakeamp/neighbor"
)

// Adjudication is a human ruling for one conflict: a single remote endpoint
// observed from more than one local endpoint. It is an operator annotation on
// evidence, never evidence itself. The ruling pins the winner and the loser to
// the exact source keys and sequences present when it was recorded, so a later
// higher-sequence observation on either side invalidates it automatically.
type Adjudication struct {
	ID           string    `json:"id"`
	Remote       Endpoint  `json:"remote"`
	WinnerSource string    `json:"winner_source"`
	WinnerSeq    uint64    `json:"winner_sequence"`
	LoserSource  string    `json:"loser_source"`
	LoserSeq     uint64    `json:"loser_sequence"`
	Operator     string    `json:"operator"`
	Note         string    `json:"note,omitempty"`
	RecordedAt   time.Time `json:"recorded_at"`
	Generation   uint64    `json:"generation"`
}

// AdjudicationStatus is the derived, per-ruling evaluation against one
// snapshot. An adjudication itself is never deleted; once it no longer fits the
// current conflict it is reported as invalidated instead.
type AdjudicationStatus struct {
	Adjudication Adjudication `json:"adjudication"`
	State        string       `json:"state"`
	Reason       string       `json:"reason,omitempty"`
}

const (
	AdjudicationActive      = "active"
	AdjudicationInvalidated = "invalidated"

	// Invalidation reasons.
	ReasonNewerEvidence = "newer-observation"
	ReasonEvidenceGone  = "evidence-unavailable"
	ReasonRemoteChanged = "remote-endpoint-changed"

	// Reasons attached to derived links.
	ReasonAdjudicated = "adjudicated"
	ReasonSuppressed  = "adjudication-suppressed"
)

// AdjudicationRef is attached to every link derived under an active ruling.
type AdjudicationRef struct {
	ID           string `json:"id"`
	WinnerSource string `json:"winner_source"`
	LoserSource  string `json:"loser_source"`
	Operator     string `json:"operator"`
	Note         string `json:"note,omitempty"`
}

func (a Adjudication) ref() AdjudicationRef {
	return AdjudicationRef{ID: a.ID, WinnerSource: a.WinnerSource, LoserSource: a.LoserSource, Operator: a.Operator, Note: a.Note}
}

// AdjudicationID derives a stable, content-based identifier. The same ruling
// recorded twice collapses to one idempotent batch instead of duplicating.
func AdjudicationID(remoteKey, winnerSource, loserSource string, winnerSeq, loserSeq uint64) string {
	raw := strings.Join([]string{
		remoteKey,
		winnerSource,
		loserSource,
		strconv.FormatUint(winnerSeq, 10),
		strconv.FormatUint(loserSeq, 10),
	}, "\x00")
	sum := sha256.Sum256([]byte(raw))
	return "adj-" + hex.EncodeToString(sum[:12])
}

// StoredAdjudication is the durable projection shape used by the state journal.
type StoredAdjudication struct {
	ID           string    `json:"id"`
	RemoteKey    string    `json:"remote_key"`
	WinnerSource string    `json:"winner_source"`
	WinnerSeq    uint64    `json:"winner_sequence"`
	LoserSource  string    `json:"loser_source"`
	LoserSeq     uint64    `json:"loser_sequence"`
	Operator     string    `json:"operator"`
	Note         string    `json:"note,omitempty"`
	RecordedAt   time.Time `json:"recorded_at"`
	Generation   uint64    `json:"generation"`
}

// FromStored rebuilds a ruling after a journal replay. The stored remote key
// has the same "chassis/port" shape as Endpoint.Key(), so splitting on the
// first separator reconstructs an endpoint whose Key() is identical.
func FromStored(s StoredAdjudication) Adjudication {
	chassis, port := s.RemoteKey, ""
	if i := strings.Index(s.RemoteKey, "/"); i >= 0 {
		chassis, port = s.RemoteKey[:i], s.RemoteKey[i+1:]
	}
	return Adjudication{
		ID:           s.ID,
		Remote:       Endpoint{Chassis: chassis, Port: port},
		WinnerSource: s.WinnerSource,
		WinnerSeq:    s.WinnerSeq,
		LoserSource:  s.LoserSource,
		LoserSeq:     s.LoserSeq,
		Operator:     s.Operator,
		Note:         s.Note,
		RecordedAt:   s.RecordedAt,
		Generation:   s.Generation,
	}
}

// Stored returns the durable projection shape for the state journal.
func (a Adjudication) Stored() StoredAdjudication {
	return StoredAdjudication{
		ID:           a.ID,
		RemoteKey:    a.Remote.Key(),
		WinnerSource: a.WinnerSource,
		WinnerSeq:    a.WinnerSeq,
		LoserSource:  a.LoserSource,
		LoserSeq:     a.LoserSeq,
		Operator:     a.Operator,
		Note:         a.Note,
		RecordedAt:   a.RecordedAt,
		Generation:   a.Generation,
	}
}

// RemoteClaim is one live local endpoint currently claiming a remote endpoint.
type RemoteClaim struct {
	Local    Endpoint
	Remote   Endpoint
	Source   string
	Sequence uint64
}

// RemoteClaimants groups the live observations by the remote endpoint they
// claim. Only observations whose agent is present in the inventory are
// included, matching the reconciliation projection.
func RemoteClaimants(snapshot neighbor.Snapshot, inventory Inventory) map[string][]RemoteClaim {
	out := map[string][]RemoteClaim{}
	for _, entry := range snapshot.ActiveEntries() {
		o := entry.Observation
		agent, ok := inventory.Agent(o.Agent)
		if !ok {
			continue
		}
		local := Endpoint{Chassis: agent.Chassis.Canonical(), Port: agent.CanonicalLocalPort(o.LocalPort), Agent: o.Agent}
		remote := Endpoint{Chassis: o.Chassis.Canonical(), Port: packetPort(o.Port.Value)}
		out[remote.Key()] = append(out[remote.Key()], RemoteClaim{
			Local:    local,
			Remote:   remote,
			Source:   entry.Key(),
			Sequence: o.Sequence,
		})
	}
	for key := range out {
		sort.Slice(out[key], func(i, j int) bool { return out[key][i].Source < out[key][j].Source })
	}
	return out
}

func findEntry(snapshot neighbor.Snapshot, source string) (neighbor.Entry, bool) {
	for _, e := range snapshot.Entries {
		if e.Key() == source {
			return e, true
		}
	}
	return neighbor.Entry{}, false
}

// EvaluateAdjudications derives whether each recorded ruling still fits the
// snapshot. It is a pure function keyed by adjudication id: the same snapshot
// always yields the same statuses, which is what makes rulings survive a
// restart and invalidate themselves when the conflict changes. Every recorded
// ruling is evaluated, including invalidated ones, because rulings are never
// deleted.
func EvaluateAdjudications(rulings []Adjudication, snapshot neighbor.Snapshot, inventory Inventory) map[string]AdjudicationStatus {
	statuses := map[string]AdjudicationStatus{}
	for _, ruling := range rulings {
		status := AdjudicationStatus{Adjudication: ruling, State: AdjudicationActive}
		check := func(source string, pinned uint64) bool {
			entry, ok := findEntry(snapshot, source)
			if !ok || !entry.ActiveAt(snapshot.At) {
				status.State = AdjudicationInvalidated
				status.Reason = ReasonEvidenceGone
				return false
			}
			// A different sequence on either side means new wiring arrived;
			// per the adjudication contract the ruling no longer applies.
			if entry.Observation.Sequence != pinned {
				status.State = AdjudicationInvalidated
				status.Reason = ReasonNewerEvidence
				return false
			}
			remote := Endpoint{Chassis: entry.Observation.Chassis.Canonical(), Port: packetPort(entry.Observation.Port.Value)}
			if remote.Key() != ruling.Remote.Key() {
				status.State = AdjudicationInvalidated
				status.Reason = ReasonRemoteChanged
				return false
			}
			if _, ok := inventory.Agent(entry.Observation.Agent); !ok {
				status.State = AdjudicationInvalidated
				status.Reason = ReasonEvidenceGone
				return false
			}
			return true
		}
		check(ruling.WinnerSource, ruling.WinnerSeq)
		if status.State == AdjudicationActive {
			check(ruling.LoserSource, ruling.LoserSeq)
		}
		statuses[ruling.ID] = status
	}
	return statuses
}

// effectiveRulings returns, per remote endpoint, the active ruling that wins.
// Recordings are processed in order, so for contradictory rulings on the same
// remote the last recorded one deterministically takes effect; the others stay
// visible as recorded adjudications rather than being deleted.
func effectiveRulings(statuses map[string]AdjudicationStatus) map[string]Adjudication {
	out := map[string]Adjudication{}
	for _, status := range statuses {
		if status.State != AdjudicationActive {
			continue
		}
		out[status.Adjudication.Remote.Key()] = status.Adjudication
	}
	return out
}

// ApplyAdjudicationsForVerify exposes the shared adjudication projection to
// the independent cold implementation in the verify package.
func ApplyAdjudicationsForVerify(view *View, rulings []Adjudication, snapshot neighbor.Snapshot, inventory Inventory) {
	applyAdjudications(view, rulings, snapshot, inventory)
}

// EvaluateAdjudicationsForAudit exposes the pure ruling evaluation to the
// invariant auditor in the verify package.
func EvaluateAdjudicationsForAudit(rulings []Adjudication, snapshot neighbor.Snapshot, inventory Inventory) map[string]AdjudicationStatus {
	return EvaluateAdjudications(rulings, snapshot, inventory)
}

// applyAdjudications projects active rulings onto a reconciled view. The
// winner link keeps its evidence and, when the adjudication fully resolves the
// conflict, loses the multi-port conflict marking; every ruled-against link
// becomes Suppressed while retaining all of its evidence, marked rather than
// deleted. A third claimant that no ruling names keeps the remote conflicted.
// The online and cold reconciliations share this function so they cannot drift.
func applyAdjudications(view *View, rulings []Adjudication, snapshot neighbor.Snapshot, inventory Inventory) {
	statuses := EvaluateAdjudications(rulings, snapshot, inventory)
	view.Adjudications = make([]AdjudicationStatus, 0, len(statuses))
	for _, status := range statuses {
		view.Adjudications = append(view.Adjudications, status)
	}
	sort.Slice(view.Adjudications, func(i, j int) bool {
		left := view.Adjudications[i].Adjudication.Remote.Key()
		right := view.Adjudications[j].Adjudication.Remote.Key()
		if left != right {
			return left < right
		}
		return view.Adjudications[i].Adjudication.ID < view.Adjudications[j].Adjudication.ID
	})
	active := effectiveRulings(statuses)

	// Distinct live local claimants per remote, taken from the base view so a
	// ruling cannot hide a claimant that no adjudication named.
	claimantsByRemote := map[string]map[string]struct{}{}
	for _, link := range view.Links {
		for _, ev := range link.Evidence {
			key := ev.Remote.Key()
			if claimantsByRemote[key] == nil {
				claimantsByRemote[key] = map[string]struct{}{}
			}
			claimantsByRemote[key][ev.Local.Key()] = struct{}{}
		}
	}

	// Pass 1: mark every ruled-against link suppressed. Losing takes priority
	// so a link that loses one ruling cannot be un-suppressed by winning
	// another.
	suppressedLocals := map[string]struct{}{}
	for i := range view.Links {
		link := &view.Links[i]
		for _, ruling := range active {
			isLoser := false
			for _, ev := range link.Evidence {
				if ev.Source == ruling.LoserSource && ev.Remote.Key() == ruling.Remote.Key() {
					isLoser = true
				}
			}
			if !isLoser {
				continue
			}
			link.State = Suppressed
			link.Confidence = 10
			// Suppression is now the operative explanation; the raw
			// multi-port conflict it resolved is no longer an open reason.
			link.Reasons = removeReason(link.Reasons, ReasonEndpointObservedMultiple)
			if !hasReason(link.Reasons, ReasonSuppressed) {
				link.Reasons = append(link.Reasons, ReasonSuppressed)
			}
			ref := ruling.ref()
			link.Adjudication = &ref
			for j := range link.Evidence {
				link.Evidence[j].Suppressed = true
				suppressedLocals[link.Evidence[j].Local.Key()] = struct{}{}
			}
		}
	}

	// Pass 2: resolve winner links that were not themselves suppressed.
	for i := range view.Links {
		link := &view.Links[i]
		if link.State == Suppressed {
			continue
		}
		for _, ruling := range active {
			isWinner := false
			for _, ev := range link.Evidence {
				if ev.Source == ruling.WinnerSource && ev.Remote.Key() == ruling.Remote.Key() {
					isWinner = true
				}
			}
			if !isWinner {
				continue
			}
			ref := ruling.ref()
			link.Adjudication = &ref
			// The conflict is fully resolved only when every other live local
			// claimant of this remote was suppressed. An unnamed claimant
			// keeps the remote conflicted instead of being hidden by a ruling.
			residual := 0
			for local := range claimantsByRemote[ruling.Remote.Key()] {
				if _, dropped := suppressedLocals[local]; !dropped {
					residual++
				}
			}
			if residual == 1 {
				link.Reasons = removeReason(link.Reasons, ReasonEndpointObservedMultiple)
				rederiveState(link)
			}
			if !hasReason(link.Reasons, ReasonAdjudicated) {
				link.Reasons = append(link.Reasons, ReasonAdjudicated)
			}
		}
		sort.Strings(link.Reasons)
		if len(link.Reasons) == 0 {
			link.Reasons = nil
		}
	}
}

// rederiveState recomputes a winner link's state after the multi-port conflict
// reason was lifted, while leaving any independent conflict (for example an
// aggregation-id mismatch) intact.
func rederiveState(link *Link) {
	reciprocal := false
	for _, ev := range link.Evidence {
		if ev.Suppressed {
			continue
		}
		for _, other := range link.Evidence {
			if other.Suppressed {
				continue
			}
			if ev.Local.Key() == other.Remote.Key() && ev.Remote.Key() == other.Local.Key() {
				reciprocal = true
			}
		}
	}
	switch {
	case hasReason(link.Reasons, ReasonAggregationMismatch):
		link.State = Conflicted
		link.Confidence = 15
	case reciprocal:
		link.State = Bilateral
		link.Confidence = 100
	default:
		link.State = SingleSided
		link.Confidence = 45
		if !hasReason(link.Reasons, ReasonMissingReverse) {
			link.Reasons = append(link.Reasons, ReasonMissingReverse)
		}
	}
}

func hasReason(reasons []string, want string) bool {
	for _, r := range reasons {
		if r == want {
			return true
		}
	}
	return false
}

func removeReason(reasons []string, drop string) []string {
	out := reasons[:0]
	for _, r := range reasons {
		if r != drop {
			out = append(out, r)
		}
	}
	return out
}
