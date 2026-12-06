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
	Source string `json:"source"`
	// Local and Remote are exactly what the observer reported, including any
	// pre-rotation chassis label. They are never rewritten, which keeps the
	// evidence trail faithful to the captured frame.
	Local         Endpoint  `json:"local"`
	Remote        Endpoint  `json:"remote"`
	Sequence      uint64    `json:"sequence"`
	ObservedAt    time.Time `json:"observed_at"`
	Deadline      time.Time `json:"deadline"`
	AggregationID string    `json:"aggregation_id,omitempty"`
	FrameDigest   string    `json:"frame_digest,omitempty"`
	// LocalPhysical and RemotePhysical, when present, are the endpoints after
	// generation-gated chassis alias resolution. The link itself is drawn on the
	// physical identities; the raw fields above remain the source of record.
	LocalPhysical  *Endpoint `json:"local_physical,omitempty"`
	RemotePhysical *Endpoint `json:"remote_physical,omitempty"`
}

// DirectionKey returns the local->remote endpoint key in the same namespace as
// the link's endpoints: the resolved physical identity when alias resolution
// ran, otherwise the raw observed identity.
func (e Evidence) DirectionKey() (local, remote string) {
	if e.LocalPhysical != nil && e.RemotePhysical != nil {
		return e.LocalPhysical.Key(), e.RemotePhysical.Key()
	}
	return e.Local.Key(), e.Remote.Key()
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
	Generation    uint64     `json:"generation"`
}

type View struct {
	Generation    uint64    `json:"generation"`
	At            time.Time `json:"at"`
	Links         []Link    `json:"links"`
	UnknownAgents []string  `json:"unknown_agents,omitempty"`
}

type Inventory struct {
	Agents map[string]Agent `json:"agents"`
	// ChassisRotations records management-label changes for a physical chassis
	// that did not move. Each declaration is generation-gated, so historical
	// evidence keeps its raw observed identity while new observations are
	// attributed to the stable physical chassis.
	ChassisRotations []ChassisRotation `json:"chassis_rotations,omitempty"`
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
