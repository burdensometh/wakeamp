package topology

import (
	"sort"
	"strconv"
	"strings"
	"time"
	"wakeamp/packet"
)

type Endpoint struct {
	// Chassis is the canonical chassis identity text ("<subtype>:<value>").
	Chassis string `json:"chassis"`
	// Port is the port identity value text. Its LLDP subtype is carried in
	// PortSubtype so that equal text in different port-id namespaces never
	// collapses into one endpoint.
	Port string `json:"port"`
	// ChassisSubtype mirrors Chassis when it was built from a packet.Identity;
	// Chassis itself already embeds the subtype in its canonical form.
	ChassisSubtype uint8 `json:"chassis_subtype,omitempty"`
	// PortSubtype is the LLDP port-id subtype (1..7). Zero means the port is
	// only known by local text and no LLDP subtype has been evidenced. Such an
	// endpoint lives in the legacy text namespace and must not be treated as a
	// specific subtype.
	PortSubtype uint8  `json:"port_subtype,omitempty"`
	Agent       string `json:"agent,omitempty"`
}

// Key is the full identity key of an endpoint. It includes the LLDP port
// subtype whenever one is known, so "Eth1" with subtype 5 (interface name) and
// "Eth1" with subtype 7 (locally assigned) are distinct endpoints. Endpoints
// whose subtype is unknown keep the historical text-only key shape.
func (e Endpoint) Key() string {
	port := packet.CanonicalPort(e.Port)
	if e.PortSubtype != 0 {
		port = strconv.FormatUint(uint64(e.PortSubtype), 10) + ":" + port
	}
	return strings.ToLower(strings.TrimSpace(e.Chassis)) + "/" + port
}

// LegacyKey returns the pre-upgrade text-only identity key: chassis canonical
// text plus the canonical port text, with no port subtype segment. It is the
// key old snapshots and old link IDs were built from and is used to correlate
// migrated records with their new subtype-qualified identity.
func (e Endpoint) LegacyKey() string {
	return strings.ToLower(strings.TrimSpace(e.Chassis)) + "/" + packet.CanonicalPort(e.Port)
}

// TextSignature is the unordered text-only pair signature of a link, used to
// correlate a legacy text-identity link with the subtype-qualified links that
// succeeded it.
func (l Link) TextSignature() string {
	left, right := l.A.LegacyKey(), l.B.LegacyKey()
	if left > right {
		left, right = right, left
	}
	return left + "\x00" + right
}

type LinkState string

const (
	SingleSided LinkState = "single-sided"
	Bilateral   LinkState = "bilateral"
	Conflicted  LinkState = "conflicted"
	// PendingConfirmation marks a legacy text-only record/link whose LLDP port
	// subtype cannot be determined from evidence. It is never silently assigned
	// a subtype and therefore never enters authoritative topology as a typed
	// link until a human or fresh evidence resolves it.
	PendingConfirmation LinkState = "pending-confirmation"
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
	// PortIDs optionally declares the LLDP port-id identity each canonical local
	// port advertises (keyed by canonical local port name). It is operator
	// evidence used to resolve text-only legacy records; absence means the
	// subtype must come from observations, never from a convention guess.
	PortIDs map[string]packet.Identity `json:"port_ids,omitempty"`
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
