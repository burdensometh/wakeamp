package topology

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"time"
	"wakeamp/neighbor"
)

// LogicalLink is the evidence-preserving presentation of one aggregation
// group: physical member links whose LLDP advertisements carry one consistent
// aggregation identifier are collapsed into a single logical line.
//
// The physical View stays the authoritative layer: every member keeps its
// own content-addressed LinkID and its complete Evidence. The logical state
// is a conservative rollup of the members and can never be stronger than the
// weakest member -- a single-sided member degrades the whole logical link,
// and sibling members can never promote it to bilateral.
//
// A member whose two ends advertise different aggregation identifiers cannot
// be assigned either side's label. It is reported as its own conflicted
// LogicalLink with AggregationID left empty and both advertised identifiers
// recorded in Conflicts.
type LogicalLink struct {
	// ID is the stable identity of the logical line. For a consistent group it
	// is derived only from the aggregation identifier, so adding or removing a
	// member never changes it. For an aggregation conflict it is derived from
	// the stable physical member pair.
	ID string `json:"id"`
	// AggregationID is the agreed identifier of the group. It is empty for
	// conflict links, where neither side's identifier may be chosen.
	AggregationID string    `json:"aggregation_id,omitempty"`
	State         LinkState `json:"state"`
	Confidence    int       `json:"confidence"`
	// Degraded is true when the group has no conflict but at least one member
	// lacks complete reciprocal evidence, so the logical line is weaker than
	// fully bilateral.
	Degraded bool `json:"degraded,omitempty"`
	// Members are the physical links that constitute this logical line, sorted
	// by their stable LinkID.
	Members []LogicalMember `json:"members"`
	// Evidence is the flattened, source-sorted union of every member's
	// evidence. Each physical observation remains individually attributable.
	Evidence []Evidence `json:"evidence"`
	Reasons  []string   `json:"reasons,omitempty"`
	// Conflicts records the two-end aggregation disagreements behind a
	// conflicted logical link.
	Conflicts  []AggregationConflict `json:"conflicts,omitempty"`
	Generation uint64                `json:"generation"`
}

// LogicalMember is one physical member of a logical link. It references the
// authoritative physical Link by ID and carries the same evidence, so no
// physical member evidence is lost in the aggregation.
type LogicalMember struct {
	LinkID        string    `json:"link_id"`
	State         LinkState `json:"state"`
	Confidence    int       `json:"confidence"`
	A             Endpoint  `json:"a"`
	B             Endpoint  `json:"b"`
	AggregationID string    `json:"aggregation_id,omitempty"`
	// SideA and SideB are the aggregation identifiers advertised by the
	// canonical A and B ends of the member when each end advertises exactly
	// one distinct value. Empty means that end advertised no identifier or
	// more than one; the latter is detailed in AggregationConflict.
	SideA    string     `json:"side_a_aggregation_id,omitempty"`
	SideB    string     `json:"side_b_aggregation_id,omitempty"`
	Reasons  []string   `json:"reasons,omitempty"`
	Evidence []Evidence `json:"evidence"`
}

// AggregationConflict describes a physical member whose two ends disagree on
// the aggregation identifier. No side is selected as the logical identity.
type AggregationConflict struct {
	MemberLinkID string   `json:"member_link_id"`
	A            Endpoint `json:"a"`
	B            Endpoint `json:"b"`
	// LeftIDs are the distinct identifiers advertised from the canonical A
	// end; RightIDs from the canonical B end.
	LeftIDs      []string `json:"left_aggregation_ids"`
	RightIDs     []string `json:"right_aggregation_ids"`
	LeftSources  []string `json:"left_sources,omitempty"`
	RightSources []string `json:"right_sources,omitempty"`
}

// LogicalView is the generation-bound logical projection of a View.
type LogicalView struct {
	Generation uint64        `json:"generation"`
	At         time.Time     `json:"at"`
	Links      []LogicalLink `json:"links"`
}

// LogicalLinks projects the physical view into logical aggregation links.
// The projection is a pure function of v and never mutates it.
func LogicalLinks(v View) []LogicalLink {
	links := append([]Link(nil), v.Links...)
	SortLinks(links)

	type group struct {
		agg     string
		members []LogicalMember
	}
	groups := map[string]*group{}
	var conflictLinks []LogicalLink

	for _, link := range links {
		member := newLogicalMember(link)
		leftIDs, rightIDs, leftSources, rightSources := sideAggregations(link)
		allIDs := uniqueSorted(append(append([]string{}, leftIDs...), rightIDs...))

		if len(allIDs) > 1 {
			// The two ends (or one end's advertisements) do not agree on a
			// single aggregation identity. Emit a conflict instead of folding
			// the member into either label.
			conflictLinks = append(conflictLinks, newAggregationConflictLink(link, member, AggregationConflict{
				MemberLinkID: link.ID,
				A:            link.A,
				B:            link.B,
				LeftIDs:      leftIDs,
				RightIDs:     rightIDs,
				LeftSources:  leftSources,
				RightSources: rightSources,
			}, v.Generation))
			continue
		}

		agg := link.AggregationID
		if agg == "" && len(allIDs) == 1 {
			// Defensive: the physical reconcile normally labels a link whose
			// evidence carries exactly one distinct aggregation id.
			agg = allIDs[0]
		}
		if agg == "" {
			// No aggregation evidence: the physical link stays a plain link
			// and is not presented as a logical member.
			continue
		}
		g := groups[agg]
		if g == nil {
			g = &group{agg: agg}
			groups[agg] = g
		}
		g.members = append(g.members, member)
	}

	out := make([]LogicalLink, 0, len(groups)+len(conflictLinks))
	for agg, g := range groups {
		out = append(out, buildLogicalGroup(agg, g.members, v.Generation))
	}
	out = append(out, conflictLinks...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// LogicalLinks returns the logical aggregation projection of the view.
func (v View) LogicalLinks() []LogicalLink { return LogicalLinks(v) }

// AggregatedLinks is an alias for LogicalLinks using the aggregation
// vocabulary of Bundle.
func (v View) AggregatedLinks() []LogicalLink { return v.LogicalLinks() }

// LogicalView builds the generation-bound logical projection of the view.
func (v View) LogicalView() LogicalView {
	return LogicalView{Generation: v.Generation, At: v.At, Links: v.LogicalLinks()}
}

// ReconcileLogical reconciles a snapshot and projects the result into logical
// aggregation links in one call.
func ReconcileLogical(snapshot neighbor.Snapshot, inventory Inventory) LogicalView {
	view := Reconcile(snapshot, inventory)
	return view.LogicalView()
}

// AggregatedLink is an alias for LogicalLink, using the aggregation vocabulary
// of the Bundle type. It is the same type, so JSON tags and behavior match.
type AggregatedLink = LogicalLink

// AggregatedMember is an alias for LogicalMember.
type AggregatedMember = LogicalMember

// AggregateLinks is the package-level form of View.AggregatedLinks.
func AggregateLinks(v View) []AggregatedLink { return v.LogicalLinks() }

func newLogicalMember(link Link) LogicalMember {
	m := LogicalMember{
		LinkID:        link.ID,
		State:         link.State,
		Confidence:    link.Confidence,
		A:             link.A,
		B:             link.B,
		AggregationID: link.AggregationID,
		Reasons:       append([]string(nil), link.Reasons...),
		Evidence:      append([]Evidence(nil), link.Evidence...),
	}
	leftIDs, rightIDs, _, _ := sideAggregations(link)
	if len(leftIDs) == 1 {
		m.SideA = leftIDs[0]
	}
	if len(rightIDs) == 1 {
		m.SideB = rightIDs[0]
	}
	return m
}

// sideAggregations returns the distinct non-empty aggregation identifiers
// advertised by evidence sourced at each canonical end of the link, together
// with the evidence source keys per side.
func sideAggregations(link Link) (leftIDs, rightIDs, leftSources, rightSources []string) {
	leftSet := map[string]struct{}{}
	rightSet := map[string]struct{}{}
	leftSourceSet := map[string]struct{}{}
	rightSourceSet := map[string]struct{}{}
	for _, ev := range link.Evidence {
		id := strings.TrimSpace(ev.AggregationID)
		switch {
		case ev.Local.Key() == link.A.Key():
			if id != "" {
				leftSet[id] = struct{}{}
			}
			leftSourceSet[ev.Source] = struct{}{}
		case ev.Local.Key() == link.B.Key():
			if id != "" {
				rightSet[id] = struct{}{}
			}
			rightSourceSet[ev.Source] = struct{}{}
		}
	}
	leftIDs = sortedKeys(leftSet)
	rightIDs = sortedKeys(rightSet)
	leftSources = sortedKeys(leftSourceSet)
	rightSources = sortedKeys(rightSourceSet)
	return
}

func buildLogicalGroup(agg string, members []LogicalMember, generation uint64) LogicalLink {
	sort.Slice(members, func(i, j int) bool { return members[i].LinkID < members[j].LinkID })

	link := LogicalLink{
		ID:            logicalGroupID(agg),
		AggregationID: agg,
		State:         Bilateral,
		Confidence:    100,
		Generation:    generation,
		Members:       members,
	}
	reasons := map[string]struct{}{}
	evidence := make([]Evidence, 0)
	for _, member := range members {
		evidence = append(evidence, member.Evidence...)
		for _, reason := range member.Reasons {
			reasons[reason] = struct{}{}
		}
		if member.Confidence < link.Confidence {
			link.Confidence = member.Confidence
		}
		switch member.State {
		case Conflicted:
			link.State = Conflicted
			reasons["member-conflicted"] = struct{}{}
		case SingleSided:
			if link.State != Conflicted {
				link.State = SingleSided
			}
			link.Degraded = true
			reasons["member-single-sided"] = struct{}{}
		}
	}
	if link.State == Conflicted {
		link.Degraded = false
	}
	link.Evidence = sortEvidence(evidence)
	link.Reasons = sortedKeys(reasons)
	return link
}

func newAggregationConflictLink(link Link, member LogicalMember, conflict AggregationConflict, generation uint64) LogicalLink {
	reasons := map[string]struct{}{}
	for _, reason := range member.Reasons {
		reasons[reason] = struct{}{}
	}
	reasons["aggregation-id-mismatch"] = struct{}{}
	reasons["aggregation-id-conflict"] = struct{}{}

	confidence := link.Confidence
	if confidence <= 0 || confidence > 15 {
		// An aggregation identity disagreement is low-trust by definition;
		// never inherit a high confidence from reciprocal LLDP evidence.
		confidence = 15
	}
	return LogicalLink{
		ID:         logicalConflictID(link.ID),
		State:      Conflicted,
		Confidence: confidence,
		Generation: generation,
		Members:    []LogicalMember{member},
		Evidence:   sortEvidence(append([]Evidence(nil), link.Evidence...)),
		Reasons:    sortedKeys(reasons),
		Conflicts:  []AggregationConflict{conflict},
	}
}

// logicalGroupID is a stable function of the agreed aggregation label alone.
// The member set is intentionally not part of the identity: removing a member
// must not change the logical line's identity.
func logicalGroupID(agg string) string {
	sum := sha256.Sum256([]byte("wakeamp/logical-group\x00" + strings.ToLower(strings.TrimSpace(agg))))
	return "log-" + hex.EncodeToString(sum[:8])
}

// logicalConflictID is a stable function of the physical member pair that
// disagreed, so the same conflicted member keeps its identity across
// generations and unrelated member removals do not affect it.
func logicalConflictID(memberLinkID string) string {
	sum := sha256.Sum256([]byte("wakeamp/logical-conflict\x00" + memberLinkID))
	return "log-" + hex.EncodeToString(sum[:8])
}

func sortEvidence(evidence []Evidence) []Evidence {
	out := append([]Evidence(nil), evidence...)
	sort.Slice(out, func(i, j int) bool { return out[i].Source < out[j].Source })
	return out
}

func sortedKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for key := range set {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func uniqueSorted(values []string) []string {
	set := map[string]struct{}{}
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			set[strings.TrimSpace(value)] = struct{}{}
		}
	}
	return sortedKeys(set)
}
