package expiry

import (
	"container/heap"
	"sync"
	"time"
)

type Deadline struct {
	Key      string    `json:"key"`
	At       time.Time `json:"at"`
	Sequence uint64    `json:"sequence"`
}
type deadlineHeap []Deadline

func (h deadlineHeap) Len() int { return len(h) }
func (h deadlineHeap) Less(i, j int) bool {
	if h[i].At.Equal(h[j].At) {
		return h[i].Key < h[j].Key
	}
	return h[i].At.Before(h[j].At)
}
func (h deadlineHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *deadlineHeap) Push(x any)   { *h = append(*h, x.(Deadline)) }
func (h *deadlineHeap) Pop() any     { old := *h; n := len(old); x := old[n-1]; *h = old[:n-1]; return x }

type Scheduler struct {
	mu     sync.Mutex
	h      deadlineHeap
	latest map[string]Deadline
}

func NewScheduler() *Scheduler {
	s := &Scheduler{latest: map[string]Deadline{}}
	heap.Init(&s.h)
	return s
}
func (s *Scheduler) Schedule(d Deadline) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.latest[d.Key] = d
	heap.Push(&s.h, d)
}
func (s *Scheduler) Cancel(key string, sequence uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.latest[key]; ok && sequence >= d.Sequence {
		delete(s.latest, key)
	}
}
func (s *Scheduler) Due(now time.Time) []Deadline {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []Deadline{}
	for s.h.Len() > 0 && !s.h[0].At.After(now) {
		d := heap.Pop(&s.h).(Deadline)
		latest, ok := s.latest[d.Key]
		if !ok || latest.Sequence != d.Sequence || !latest.At.Equal(d.At) {
			continue
		}
		delete(s.latest, d.Key)
		out = append(out, d)
	}
	return out
}
func (s *Scheduler) Pending() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.latest) }
