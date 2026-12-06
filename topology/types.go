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
}

type Link struct {
	ID            string     `json:"id"`
	A             Endpoint   `json:"a"`
	B             Endpoint   `json:"b"`
	State         LinkState  `json:"state"`
	Confidence    int        `json:"confidence"`
	AggregationID string     `json:"aggregation_id,omitempty"`
	Evidence      []Evidence `json:"evidence"`
	Reasons       []string   `json:"reasons,omitempty"`
	// Pending marks a bilateral link whose authority is provisional because
	// another local port currently claims the same remote endpoint with a
	// single-sided observation. The bilateral link and its reverse evidence
	// are retained, but the move is not final until the competing claim either
	// gains its own reverse observation or expires.
	Pending bool `json:"pending,omitempty"`
	// Superseded marks a single-sided claim that lost to a bilateral authority
	// for the same remote endpoint. It may be a stale refresh from the old
	// location after a move already completed or a new claim awaiting reverse
	// evidence. Either way it is retained as evidence but never becomes the
	// authority.
	Superseded bool `json:"superseded,omitempty"`
	// Generation is the neighbor generation this link was projected from.
	Generation uint64 `json:"generation"`
}

type View struct {
	Generation    uint64    `json:"generation"`
	At            time.Time `json:"at"`
	Links         []Link    `json:"links"`
	UnknownAgents []string  `json:"unknown_agents,omitempty"`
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
