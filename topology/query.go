package topology

import (
	"sort"
	"strings"
	"time"
)

type LinkQuery struct {
	State        LinkState
	Agent        string
	Chassis      string
	Aggregation  string
	Reason       string
	Basis        EvidenceBasis
	Authority    Authority
	MinimumTrust int
}

func (q LinkQuery) Match(link Link) bool {
	if q.State != "" && link.State != q.State {
		return false
	}
	if q.Basis != "" && link.Basis != q.Basis {
		return false
	}
	if q.MinimumTrust > 0 && link.Confidence < q.MinimumTrust {
		return false
	}
	if q.Authority != "" {
		found := false
		for _, evidence := range link.Evidence {
			if evidence.Authority == q.Authority {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if q.Aggregation != "" && link.AggregationID != q.Aggregation {
		return false
	}
	if q.Agent != "" &&
		!strings.EqualFold(q.Agent, link.A.Agent) &&
		!strings.EqualFold(q.Agent, link.B.Agent) {
		return false
	}
	if q.Chassis != "" &&
		!strings.Contains(strings.ToLower(link.A.Chassis), strings.ToLower(q.Chassis)) &&
		!strings.Contains(strings.ToLower(link.B.Chassis), strings.ToLower(q.Chassis)) {
		return false
	}
	if q.Reason != "" {
		found := false
		for _, reason := range link.Reasons {
			if reason == q.Reason {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (v View) Query(q LinkQuery) []Link {
	var out []Link
	for _, link := range v.Links {
		if q.Match(link) {
			out = append(out, link)
		}
	}
	SortLinks(out)
	return out
}

type ViewStatistics struct {
	Generation       uint64                `json:"generation"`
	At               time.Time             `json:"at"`
	Links            int                   `json:"links"`
	States           map[LinkState]int     `json:"states"`
	Bases            map[EvidenceBasis]int `json:"bases"`
	Aggregations     int                   `json:"aggregations"`
	Evidence         int                   `json:"evidence"`
	EvidenceBySource map[Authority]int     `json:"evidence_by_source"`
	Suppressed       int                   `json:"suppressed_evidence"`
	UniqueEndpoints  int                   `json:"unique_endpoints"`
	UnknownAgents    int                   `json:"unknown_agents"`
	EarliestDeadline *time.Time            `json:"earliest_deadline,omitempty"`
}

func (v View) Statistics() ViewStatistics {
	stats := ViewStatistics{
		Generation:       v.Generation,
		At:               v.At,
		Links:            len(v.Links),
		States:           map[LinkState]int{},
		Bases:            map[EvidenceBasis]int{},
		EvidenceBySource: map[Authority]int{},
		Suppressed:       len(v.Suppressed),
		UnknownAgents:    len(v.UnknownAgents),
	}
	endpoints := map[string]struct{}{}
	aggregations := map[string]struct{}{}
	for _, link := range v.Links {
		stats.States[link.State]++
		stats.Bases[link.Basis]++
		stats.Evidence += len(link.Evidence)
		endpoints[link.A.Key()] = struct{}{}
		endpoints[link.B.Key()] = struct{}{}
		if link.AggregationID != "" {
			aggregations[link.AggregationID] = struct{}{}
		}
		for _, evidence := range link.Evidence {
			stats.EvidenceBySource[evidence.Authority]++
			deadline := evidence.Deadline
			if stats.EarliestDeadline == nil || deadline.Before(*stats.EarliestDeadline) {
				stats.EarliestDeadline = &deadline
			}
		}
	}
	stats.UniqueEndpoints = len(endpoints)
	stats.Aggregations = len(aggregations)
	return stats
}

type Bundle struct {
	ID         string            `json:"id"`
	Members    []string          `json:"members"`
	States     map[LinkState]int `json:"states"`
	Confidence int               `json:"confidence"`
}

// Bundles groups current physical links for presentation without changing the
// authoritative physical link state. A caller cannot infer bilateral state for
// one member from another member in the same group.
func (v View) Bundles() []Bundle {
	groups := map[string]*Bundle{}
	for _, link := range v.Links {
		if link.AggregationID == "" {
			continue
		}
		bundle := groups[link.AggregationID]
		if bundle == nil {
			bundle = &Bundle{
				ID:         link.AggregationID,
				States:     map[LinkState]int{},
				Confidence: 100,
			}
			groups[link.AggregationID] = bundle
		}
		bundle.Members = append(bundle.Members, link.ID)
		bundle.States[link.State]++
		if link.Confidence < bundle.Confidence {
			bundle.Confidence = link.Confidence
		}
	}
	out := make([]Bundle, 0, len(groups))
	for _, bundle := range groups {
		sort.Strings(bundle.Members)
		out = append(out, *bundle)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

type EndpointDegree struct {
	Endpoint string `json:"endpoint"`
	Total    int    `json:"total"`
	Trusted  int    `json:"trusted"`
	Conflict int    `json:"conflict"`
}

func (v View) Degrees() []EndpointDegree {
	degrees := map[string]*EndpointDegree{}
	visit := func(endpoint Endpoint, state LinkState) {
		key := endpoint.Key()
		degree := degrees[key]
		if degree == nil {
			degree = &EndpointDegree{Endpoint: key}
			degrees[key] = degree
		}
		degree.Total++
		if state == Bilateral {
			degree.Trusted++
		}
		if state == Conflicted {
			degree.Conflict++
		}
	}
	for _, link := range v.Links {
		visit(link.A, link.State)
		visit(link.B, link.State)
	}
	out := make([]EndpointDegree, 0, len(degrees))
	for _, degree := range degrees {
		out = append(out, *degree)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Endpoint < out[j].Endpoint
	})
	return out
}
