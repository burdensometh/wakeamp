package topology

import (
	"container/heap"
	"sort"
	"time"
	"wakeamp/neighbor"
)

// Reconciler keeps the derived link view of one neighbor generation and
// advances it incrementally. A refresh of a single local port recomputes only
// the links whose evidence or conflict inputs changed; every other link is
// carried over untouched. Links are derived through the same deriveLink used
// by Reconcile, so an incrementally produced view is identical to a full
// Reconcile of the same snapshot.
//
// The reconciler trusts a change batch only when the records cover every
// generation between its own generation and the target snapshot. Apply
// reports ok=false otherwise and the caller must rebuild from a full
// Reconcile (NewReconciler), which is also how a fresh process starts.
type Reconciler struct {
	inventory  Inventory
	generation uint64
	at         time.Time

	entries    map[string]reconEntry          // source key -> active contribution
	byPair     map[string]map[string]directed // pair ID -> source key -> edge
	pairEnds   map[string][2]Endpoint         // pair ID -> canonical endpoints
	byEndpoint map[string]map[string]struct{} // endpoint key -> pair IDs
	incoming   map[string]map[string]int      // remote endpoint key -> local endpoint key -> refs
	links      map[string]Link                // pair ID -> derived link
	unknown    map[string]int                 // agent name -> active refs (agent outside inventory)
	deadlines  deadlineHeap                   // silent deadline passage sweep

	lastDerived int
}

// reconEntry is the contribution of one active neighbor entry: either a
// directed edge or, for an agent outside the inventory, an unknown-agent mark.
type reconEntry struct {
	dir        directed
	known      bool
	agent      string
	generation uint64 // entry incarnation, matches deadlineItem.generation
}

type deadlineItem struct {
	deadline   time.Time
	key        string
	generation uint64
}

type deadlineHeap []deadlineItem

func (h deadlineHeap) Len() int { return len(h) }
func (h deadlineHeap) Less(i, j int) bool {
	if !h[i].deadline.Equal(h[j].deadline) {
		return h[i].deadline.Before(h[j].deadline)
	}
	return h[i].key < h[j].key
}
func (h deadlineHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *deadlineHeap) Push(x any)   { *h = append(*h, x.(deadlineItem)) }
func (h *deadlineHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// NewReconciler builds the full index set from one snapshot. It is the safe
// fallback whenever trustworthy change records are unavailable.
func NewReconciler(snapshot neighbor.Snapshot, inventory Inventory) *Reconciler {
	r := &Reconciler{
		inventory:  inventory,
		generation: snapshot.Generation,
		at:         snapshot.At,
		entries:    map[string]reconEntry{},
		byPair:     map[string]map[string]directed{},
		pairEnds:   map[string][2]Endpoint{},
		byEndpoint: map[string]map[string]struct{}{},
		incoming:   map[string]map[string]int{},
		links:      map[string]Link{},
		unknown:    map[string]int{},
	}
	affected := map[string]struct{}{}
	for _, entry := range snapshot.ActiveEntries() {
		r.add(entry, affected)
	}
	for id, rows := range r.byPair {
		r.links[id] = deriveLink(id, directedValues(rows), r.incomingCount, snapshot.Generation)
	}
	r.lastDerived = len(r.byPair)
	return r
}

func directedValues(rows map[string]directed) []directed {
	out := make([]directed, 0, len(rows))
	for _, d := range rows {
		out = append(out, d)
	}
	return out
}

func (r *Reconciler) incomingCount(key string) int { return len(r.incoming[key]) }

// Generation is the neighbor generation the reconciler is synchronized with.
func (r *Reconciler) Generation() uint64 { return r.generation }

// LastDerived reports how many links the last Apply (or the initial build)
// recomputed. It exists so tests and operators can confirm that a refresh
// only touches the affected links.
func (r *Reconciler) LastDerived() int { return r.lastDerived }

// View assembles the current view. The result is identical to Reconcile of a
// snapshot with the same generation and time.
func (r *Reconciler) View() View {
	view := View{Generation: r.generation, At: r.at}
	for agent := range r.unknown {
		view.UnknownAgents = append(view.UnknownAgents, agent)
	}
	sort.Strings(view.UnknownAgents)
	ids := make([]string, 0, len(r.links))
	for id := range r.links {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		link := r.links[id]
		link.Generation = r.generation
		view.Links = append(view.Links, link)
	}
	return view
}

// Apply advances the reconciler to snapshot.Generation using the effective
// neighbor changes between the two generations. ok=false means the records do
// not provably cover every intermediate generation; the reconciler is left
// untouched and the caller must fall back to a full rebuild.
func (r *Reconciler) Apply(snapshot neighbor.Snapshot, changes []neighbor.Change) (View, bool) {
	if snapshot.Generation < r.generation {
		return View{}, false
	}
	if uint64(len(changes)) != snapshot.Generation-r.generation {
		return View{}, false
	}
	for i, change := range changes {
		if change.Generation != r.generation+uint64(i)+1 {
			return View{}, false
		}
	}
	affected := map[string]struct{}{}
	r.sweep(snapshot.At, affected)
	for _, change := range changes {
		r.remove(change.Key, affected)
		if change.After != nil && change.After.ActiveAt(snapshot.At) {
			r.add(*change.After, affected)
		}
	}
	r.generation = snapshot.Generation
	r.at = snapshot.At
	r.lastDerived = len(affected)
	for id := range affected {
		rows, ok := r.byPair[id]
		if !ok {
			delete(r.links, id)
			continue
		}
		r.links[id] = deriveLink(id, directedValues(rows), r.incomingCount, snapshot.Generation)
	}
	return r.View(), true
}

// sweep retires contributions whose deadline passed without a table mutation,
// mirroring how Snapshot.ActiveEntries filters them at the new snapshot time.
func (r *Reconciler) sweep(at time.Time, affected map[string]struct{}) {
	for len(r.deadlines) > 0 && !at.Before(r.deadlines[0].deadline) {
		item := heap.Pop(&r.deadlines).(deadlineItem)
		entry, ok := r.entries[item.key]
		if ok && entry.generation == item.generation {
			r.remove(item.key, affected)
		}
	}
}

// add records the contribution of one active entry. The caller must guarantee
// the entry is active at the snapshot time.
func (r *Reconciler) add(entry neighbor.Entry, affected map[string]struct{}) {
	key := entry.Key()
	d, known := directedOf(entry, r.inventory)
	if !known {
		r.entries[key] = reconEntry{known: false, agent: entry.Observation.Agent, generation: entry.Generation}
		r.unknown[entry.Observation.Agent]++
	} else {
		r.entries[key] = reconEntry{known: true, dir: d, generation: entry.Generation}
		id := endpointPairID(d.local, d.remote)
		rows := r.byPair[id]
		if rows == nil {
			rows = map[string]directed{}
			r.byPair[id] = rows
			a, b := canonicalPair(d.local, d.remote)
			r.pairEnds[id] = [2]Endpoint{a, b}
			r.attachEndpoint(a.Key(), id)
			r.attachEndpoint(b.Key(), id)
		}
		rows[key] = d
		affected[id] = struct{}{}
		r.addIncoming(d.remote.Key(), d.local.Key(), affected)
	}
	heap.Push(&r.deadlines, deadlineItem{deadline: entry.Deadline, key: key, generation: entry.Generation})
}

// remove withdraws the contribution of one source key, if it is currently
// active in the reconciler.
func (r *Reconciler) remove(key string, affected map[string]struct{}) {
	entry, ok := r.entries[key]
	if !ok {
		return
	}
	delete(r.entries, key)
	if !entry.known {
		r.unknown[entry.agent]--
		if r.unknown[entry.agent] == 0 {
			delete(r.unknown, entry.agent)
		}
		return
	}
	d := entry.dir
	id := endpointPairID(d.local, d.remote)
	rows := r.byPair[id]
	delete(rows, key)
	affected[id] = struct{}{}
	if len(rows) == 0 {
		delete(r.byPair, id)
		ends := r.pairEnds[id]
		delete(r.pairEnds, id)
		r.detachEndpoint(ends[0].Key(), id)
		r.detachEndpoint(ends[1].Key(), id)
		delete(r.links, id)
	}
	r.removeIncoming(d.remote.Key(), d.local.Key(), affected)
}

// addIncoming counts one more observation of remoteKey from localKey. When
// the local endpoint is new to that remote, every link touching the remote
// endpoint must be re-derived because its conflict input changed.
func (r *Reconciler) addIncoming(remoteKey, localKey string, affected map[string]struct{}) {
	locals := r.incoming[remoteKey]
	if locals == nil {
		locals = map[string]int{}
		r.incoming[remoteKey] = locals
	}
	locals[localKey]++
	if locals[localKey] == 1 {
		for id := range r.byEndpoint[remoteKey] {
			affected[id] = struct{}{}
		}
	}
}

func (r *Reconciler) removeIncoming(remoteKey, localKey string, affected map[string]struct{}) {
	locals := r.incoming[remoteKey]
	locals[localKey]--
	if locals[localKey] > 0 {
		return
	}
	delete(locals, localKey)
	for id := range r.byEndpoint[remoteKey] {
		affected[id] = struct{}{}
	}
	if len(locals) == 0 {
		delete(r.incoming, remoteKey)
	}
}

func (r *Reconciler) attachEndpoint(key, id string) {
	pairs := r.byEndpoint[key]
	if pairs == nil {
		pairs = map[string]struct{}{}
		r.byEndpoint[key] = pairs
	}
	pairs[id] = struct{}{}
}

func (r *Reconciler) detachEndpoint(key, id string) {
	pairs := r.byEndpoint[key]
	delete(pairs, id)
	if len(pairs) == 0 {
		delete(r.byEndpoint, key)
	}
}
