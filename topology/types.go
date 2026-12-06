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
	SingleSided LinkState = "single-sided"
	Bilateral   LinkState = "bilateral"
	Conflicted  LinkState = "conflicted"
	// Suppressed marks evidence that still exists but lost a recorded human
	// adjudication for the same remote endpoint. It is retained, never deleted.
	Suppressed LinkState = "suppressed"
)

// Conflict reason identifiers shared by the online and cold reconciliations.
const (
	ReasonMissingReverse           = "missing-reverse-observation"
	ReasonEndpointObservedMultiple = "endpoint-observed-from-multiple-ports"
	ReasonAggregationMismatch      = "aggregation-id-mismatch"
)

type Evidence struct {
	Source        string    `json:"source"`
	Local         Endpoint  `json:"local"`
	Remote        Endpoint  `json:"remote"`
	Sequence      uint64    `json:"sequence"`
	ObservedAt    time.Time `json:"observed_at"`
	Deadline      time.Time `json:"deadline"`
	AggregationID string    `json:"aggregation_id,omitempty"`
	FrameDigest   string    `json:"frame_digest,omitempty"`
	// Suppressed means the observation is still live evidence but a human
	// adjudication chose the competing claim for the same remote endpoint.
	Suppressed bool `json:"suppressed,omitempty"`
}

type Link struct {
	ID            string           `json:"id"`
	A             Endpoint         `json:"a"`
	B             Endpoint         `json:"b"`
	State         LinkState        `json:"state"`
	Confidence    int              `json:"confidence"`
	AggregationID string           `json:"aggregation_id,omitempty"`
	Evidence      []Evidence       `json:"evidence"`
	Reasons       []string         `json:"reasons,omitempty"`
	Adjudication  *AdjudicationRef `json:"adjudication,omitempty"`
	Generation    uint64           `json:"generation"`
}

type View struct {
	Generation    uint64               `json:"generation"`
	At            time.Time            `json:"at"`
	Links         []Link               `json:"links"`
	UnknownAgents []string             `json:"unknown_agents,omitempty"`
	Adjudications []AdjudicationStatus `json:"adjudications,omitempty"`
}

type Inventory struct {
	Agents map[string]Agent `json:"agents"`
}
type Agent struct {
	Chassis     packet.Identity     `json:"chassis"`
	PortAliases map[string][]string `json:"port_aliases,omitempty"`
}

func (i Inventory) Agent(name string) (Agent, bool) {
	a, ok := i.Agents[strings.ToLower(strings.TrimSpace(name))]
	return a, ok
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
