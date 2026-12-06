package topology

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// PathStatus classifies a unique-path query between two chassis.
type PathStatus string

const (
	// PathConnected means stable bilateral evidence alone connects the chassis.
	PathConnected PathStatus = "connected"
	// PathInsufficientEvidence means bilateral evidence does not connect the
	// chassis, but unconfirmed links (single-sided or conflicted) would.
	PathInsufficientEvidence PathStatus = "insufficient-evidence"
	// PathDisconnected means no combination of current links connects the chassis.
	PathDisconnected PathStatus = "disconnected"
)

// CriticalReport binds one unique-path analysis to exactly one topology
// generation. Observations applied, expired, or withdrawn while a query runs
// can only change the next report, never this one.
type CriticalReport struct {
	Generation uint64     `json:"generation"`
	At         time.Time  `json:"at"`
	From       string     `json:"from"`
	To         string     `json:"to"`
	Status     PathStatus `json:"status"`
	Links      []Link     `json:"critical_links,omitempty"`
}

type chassisEdge struct {
	id   string // physical link ID
	to   string // canonical chassis at the far end
	link Link
}

// chassisGraph folds a view down to chassis-level nodes. Every physical link
// stays a distinct edge, so two independent members between the same chassis
// pair keep that pair connected when either member is removed.
func chassisGraph(links []Link, accept func(LinkState) bool) map[string][]chassisEdge {
	adj := map[string][]chassisEdge{}
	for _, link := range links {
		if !accept(link.State) {
			continue
		}
		a, b := link.A.Chassis, link.B.Chassis
		adj[a] = append(adj[a], chassisEdge{id: link.ID, to: b, link: link})
		adj[b] = append(adj[b], chassisEdge{id: link.ID, to: a, link: link})
	}
	for node := range adj {
		sort.Slice(adj[node], func(i, j int) bool { return adj[node][i].id < adj[node][j].id })
	}
	return adj
}

func reachable(adj map[string][]chassisEdge, from, to string) bool {
	seen := map[string]bool{from: true}
	queue := []string{from}
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		if node == to {
			return true
		}
		for _, edge := range adj[node] {
			if !seen[edge.to] {
				seen[edge.to] = true
				queue = append(queue, edge.to)
			}
		}
	}
	return false
}

// bridgeEdges returns the edges whose removal disconnects their endpoints.
// Parallel members between one chassis pair carry distinct link IDs, so
// neither member of a redundant pair is ever reported as a bridge.
func bridgeEdges(adj map[string][]chassisEdge) map[string]chassisEdge {
	disc := map[string]int{}
	low := map[string]int{}
	bridges := map[string]chassisEdge{}
	timer := 0
	var visit func(node, parentEdge string)
	visit = func(node, parentEdge string) {
		disc[node] = timer
		low[node] = timer
		timer++
		for _, edge := range adj[node] {
			if edge.id == parentEdge {
				continue
			}
			if _, seen := disc[edge.to]; seen {
				if disc[edge.to] < low[node] {
					low[node] = disc[edge.to]
				}
				continue
			}
			visit(edge.to, edge.id)
			if low[edge.to] < low[node] {
				low[node] = low[edge.to]
			}
			if low[edge.to] > disc[node] {
				bridges[edge.id] = edge
			}
		}
	}
	nodes := make([]string, 0, len(adj))
	for node := range adj {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	for _, node := range nodes {
		if _, seen := disc[node]; !seen {
			visit(node, "")
		}
	}
	return bridges
}

// bridgeComponents labels each chassis with the component it joins when every
// bridge edge is removed.
func bridgeComponents(adj map[string][]chassisEdge, bridges map[string]chassisEdge) map[string]int {
	comp := map[string]int{}
	nodes := make([]string, 0, len(adj))
	for node := range adj {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	next := 0
	for _, start := range nodes {
		if _, ok := comp[start]; ok {
			continue
		}
		queue := []string{start}
		comp[start] = next
		for len(queue) > 0 {
			node := queue[0]
			queue = queue[1:]
			for _, edge := range adj[node] {
				if _, isBridge := bridges[edge.id]; isBridge {
					continue
				}
				if _, ok := comp[edge.to]; !ok {
					comp[edge.to] = next
					queue = append(queue, edge.to)
				}
			}
		}
		next++
	}
	return comp
}

// bridgePath walks the bridge tree from one component to the other and
// returns the bridge links in path order. The bridge tree of a connected
// graph is a tree, so at most one such path exists.
func bridgePath(bridges map[string]chassisEdge, comp map[string]int, from, to string) []Link {
	type treeEdge struct {
		to   int
		link Link
	}
	tree := map[int][]treeEdge{}
	for _, edge := range bridges {
		ca, cb := comp[edge.link.A.Chassis], comp[edge.link.B.Chassis]
		tree[ca] = append(tree[ca], treeEdge{to: cb, link: edge.link})
		tree[cb] = append(tree[cb], treeEdge{to: ca, link: edge.link})
	}
	type parent struct {
		from int
		link Link
	}
	start, goal := comp[from], comp[to]
	prev := map[int]parent{}
	seen := map[int]bool{start: true}
	queue := []int{start}
	for len(queue) > 0 && !seen[goal] {
		node := queue[0]
		queue = queue[1:]
		for _, edge := range tree[node] {
			if seen[edge.to] {
				continue
			}
			seen[edge.to] = true
			prev[edge.to] = parent{from: node, link: edge.link}
			queue = append(queue, edge.to)
		}
	}
	if !seen[goal] {
		return nil
	}
	var links []Link
	for node := goal; node != start; {
		p := prev[node]
		links = append(links, p.link)
		node = p.from
	}
	for i, j := 0, len(links)-1; i < j; i, j = i+1, j-1 {
		links[i], links[j] = links[j], links[i]
	}
	return links
}

func (v View) chassisNames() []string {
	seen := map[string]struct{}{}
	for _, link := range v.Links {
		seen[link.A.Chassis] = struct{}{}
		seen[link.B.Chassis] = struct{}{}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// resolveChassis accepts the canonical "subtype:value" form or the bare
// value, case-insensitively. A bare value matching more than one canonical
// chassis is an error rather than a silent pick; an unknown name is not an
// error and simply resolves to nothing.
func resolveChassis(names []string, query string) (string, error) {
	clean := strings.ToLower(strings.TrimSpace(query))
	if clean == "" {
		return "", fmt.Errorf("empty chassis name")
	}
	for _, name := range names {
		if name == clean {
			return name, nil
		}
	}
	var matches []string
	for _, name := range names {
		if i := strings.Index(name, ":"); i >= 0 && name[i+1:] == clean {
			matches = append(matches, name)
		}
	}
	switch len(matches) {
	case 0:
		return "", nil
	case 1:
		return matches[0], nil
	default:
		return "", fmt.Errorf("chassis %q is ambiguous: %s", query, strings.Join(matches, ", "))
	}
}

// CriticalLinks reports which physical links form the unique confirmed path
// between two chassis. The graph is built from stable bilateral evidence
// only; a link is critical when removing it leaves no confirmed path. When
// bilateral evidence cannot connect the chassis but unconfirmed links could,
// the report states the evidence is insufficient instead of claiming a cut.
// The result is a pure function of this view's generation.
func (v View) CriticalLinks(from, to string) (CriticalReport, error) {
	report := CriticalReport{Generation: v.Generation, At: v.At, Status: PathDisconnected}
	names := v.chassisNames()
	var err error
	if report.From, err = resolveChassis(names, from); err != nil {
		return CriticalReport{}, err
	}
	if report.To, err = resolveChassis(names, to); err != nil {
		return CriticalReport{}, err
	}
	if report.From == "" || report.To == "" {
		// At least one chassis has no current evidence at all, so no edge
		// set can connect the pair.
		if report.From == "" {
			report.From = strings.ToLower(strings.TrimSpace(from))
		}
		if report.To == "" {
			report.To = strings.ToLower(strings.TrimSpace(to))
		}
		return report, nil
	}
	if report.From == report.To {
		report.Status = PathConnected
		return report, nil
	}
	confirmed := chassisGraph(v.Links, func(state LinkState) bool { return state == Bilateral })
	if !reachable(confirmed, report.From, report.To) {
		potential := chassisGraph(v.Links, func(LinkState) bool { return true })
		if reachable(potential, report.From, report.To) {
			report.Status = PathInsufficientEvidence
		}
		return report, nil
	}
	report.Status = PathConnected
	bridges := bridgeEdges(confirmed)
	comp := bridgeComponents(confirmed, bridges)
	if comp[report.From] == comp[report.To] {
		return report, nil
	}
	report.Links = bridgePath(bridges, comp, report.From, report.To)
	return report, nil
}
