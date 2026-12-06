package topology

import (
	"sort"
	"strings"
	"time"
	"wakeamp/packet"
)

type Endpoint struct {
	Chassis string `json:"chassis"`
	Port    string `json:"port"`
	Agent   string `json:"agent,omitempty"`
}

func (e Endpoint) Key() string {
	return strings.ToLower(strings.TrimSpace(e.Chassis)) + "/" + packet.CanonicalPort(e.Port)
}

type LinkState string

const (
	SingleSided         LinkState = "single-sided"
	Bilateral           LinkState = "bilateral"
	Conflicted          LinkState = "conflicted"
	PendingConfirmation LinkState = "pending-confirmation"
)

// Authority describes how far a source may be trusted. A primary source owns
// the switch's live port assignments. A read-only mirror may add evidence for
// the same switch but can never displace a live primary claim.
type Authority string

const (
	AuthorityPrimary Authority = "primary"
	AuthorityMirror  Authority = "mirror"
)

// EvidenceBasis says which classes of sources were actually used to justify a
// link. Suppressed mirror observations are not part of the basis.
type EvidenceBasis string

const (
	BasisPrimary EvidenceBasis = "primary"
	BasisMirror  EvidenceBasis = "mirror"
	BasisMixed   EvidenceBasis = "mixed"
)

type Evidence struct {
	Source        string    `json:"source"`
	Authority     Authority `json:"authority"`
	Local         Endpoint  `json:"local"`
	Remote        Endpoint  `json:"remote"`
	Sequence      uint64    `json:"sequence"`
	ObservedAt    time.Time `json:"observed_at"`
	Deadline      time.Time `json:"deadline"`
	AggregationID string    `json:"aggregation_id,omitempty"`
	FrameDigest   string    `json:"frame_digest,omitempty"`
}

// SuppressedEvidence records a mirror observation that was rejected because a
// live primary source had already attributed that local port, or that remote
// endpoint, differently. It is retained for explanation, never for link state.
type SuppressedEvidence struct {
	Evidence     Evidence `json:"evidence"`
	Reason       string   `json:"reason"`
	OverriddenBy string   `json:"overridden_by"`
}

type Link struct {
	ID            string        `json:"id"`
	A             Endpoint      `json:"a"`
	B             Endpoint      `json:"b"`
	State         LinkState     `json:"state"`
	Confidence    int           `json:"confidence"`
	Basis         EvidenceBasis `json:"basis"`
	AggregationID string        `json:"aggregation_id,omitempty"`
	Evidence      []Evidence    `json:"evidence"`
	Reasons       []string      `json:"reasons,omitempty"`
	Generation    uint64        `json:"generation"`
}

type View struct {
	Generation    uint64               `json:"generation"`
	At            time.Time            `json:"at"`
	Links         []Link               `json:"links"`
	Suppressed    []SuppressedEvidence `json:"suppressed_evidence,omitempty"`
	UnknownAgents []string             `json:"unknown_agents,omitempty"`
}

type Inventory struct {
	Agents map[string]Agent `json:"agents"`
}
type Agent struct {
	Chassis     packet.Identity     `json:"chassis"`
	PortAliases map[string][]string `json:"port_aliases,omitempty"`
	Authority   Authority           `json:"authority,omitempty"`
	MirrorOf    string              `json:"mirror_of,omitempty"`
}

func normalizeSource(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

// SourceAuthority normalizes an omitted authority to primary. Backward
// compatible inventories therefore keep their original behavior.
func (a Agent) SourceAuthority() Authority {
	if a.Authority == "" {
		return AuthorityPrimary
	}
	return a.Authority
}

func (a Agent) IsMirror() bool { return a.SourceAuthority() == AuthorityMirror }

func (i Inventory) lookupSource(name string) (Agent, bool) {
	key := normalizeSource(name)
	if a, ok := i.Agents[key]; ok {
		return a, true
	}
	for raw, a := range i.Agents {
		if normalizeSource(raw) == key {
			return a, true
		}
	}
	return Agent{}, false
}

// Agent resolves a source to its effective switch identity. A mirror reports
// observations on behalf of the switch it mirrors, so it resolves to that
// switch's chassis and shares its port-alias table. A mirror may still declare
// its own aliases; they take precedence over inherited ones.
func (i Inventory) Agent(name string) (Agent, bool) {
	a, ok := i.lookupSource(name)
	if !ok {
		return Agent{}, false
	}
	if a.Authority == AuthorityMirror && a.MirrorOf != "" {
		if parent, ok := i.lookupSource(a.MirrorOf); ok {
			a.Chassis = parent.Chassis
			a.PortAliases = mergePortAliases(parent.PortAliases, a.PortAliases)
		}
	}
	return a, true
}

func mergePortAliases(base, overlay map[string][]string) map[string][]string {
	if len(overlay) == 0 {
		return base
	}
	merged := make(map[string][]string, len(base)+len(overlay))
	for k, v := range base {
		merged[k] = v
	}
	for k, v := range overlay {
		merged[packet.CanonicalPort(k)] = v
	}
	return merged
}
func (a Agent) CanonicalLocalPort(port string) string {
	p := packet.CanonicalPort(port)
	for canonical, aliases := range a.PortAliases {
		for _, v := range append([]string{canonical}, aliases...) {
			if packet.CanonicalPort(v) == p {
				return packet.CanonicalPort(canonical)
			}
		}
	}
	return p
}

func SortLinks(links []Link) {
	sort.Slice(links, func(i, j int) bool { return links[i].ID < links[j].ID })
}
