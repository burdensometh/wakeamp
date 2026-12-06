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
	// Maintenance marks a link that was bilaterally confirmed and whose evidence
	// TTL has since expired, but which is still retained inside the configured
	// planned-maintenance retention window. The original link identity and
	// evidence are preserved; it is removed only when the window elapses without
	// a bidirectional refresh or an explicit termination (TTL=0 withdrawal or
	// device-inventory deletion).
	Maintenance LinkState = "maintenance"

	// LinkMaintenance / StateMaintenance / MaintenanceState are spelling aliases
	// for Maintenance kept for callers that prefer a prefixed constant name.
	LinkMaintenance  LinkState = Maintenance
	StateMaintenance LinkState = Maintenance
	MaintenanceState LinkState = Maintenance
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
	Generation    uint64     `json:"generation"`
	// MaintenanceUntil is the absolute end of the planned-maintenance retention
	// window for a Maintenance link. The window is anchored to the persisted TTL
	// deadline, so restarting the process never restarts the retention duration.
	MaintenanceUntil *time.Time `json:"maintenance_until,omitempty"`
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
