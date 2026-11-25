package expiry

import (
	"errors"
	"sort"
	"sync"
	"time"
)

// Wheel is a deterministic timing wheel for large, coarse TTL populations.
// It stores full deadlines and sequence numbers in every bucket so advancing a
// bucket early can never expire an item before its exact deadline.
type Wheel struct {
	mu         sync.Mutex
	resolution time.Duration
	slots      []map[string]Deadline
	latest     map[string]Deadline
	cursor     int
	watermark  time.Time
}

func NewWheel(start time.Time, resolution time.Duration, slots int) (*Wheel, error) {
	if resolution <= 0 {
		return nil, errors.New("wheel resolution must be positive")
	}
	if slots < 2 {
		return nil, errors.New("wheel requires at least two slots")
	}
	buckets := make([]map[string]Deadline, slots)
	for i := range buckets {
		buckets[i] = map[string]Deadline{}
	}
	return &Wheel{
		resolution: resolution,
		slots:      buckets,
		latest:     map[string]Deadline{},
		watermark:  start.UTC(),
	}, nil
}

func (w *Wheel) bucket(at time.Time) int {
	if !at.After(w.watermark) {
		return w.cursor
	}
	steps := int(at.Sub(w.watermark) / w.resolution)
	return (w.cursor + steps) % len(w.slots)
}

func (w *Wheel) Schedule(deadline Deadline) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if old, ok := w.latest[deadline.Key]; ok {
		delete(w.slots[w.bucket(old.At)], deadline.Key)
	}
	w.latest[deadline.Key] = deadline
	w.slots[w.bucket(deadline.At)][deadline.Key] = deadline
}

func (w *Wheel) Cancel(key string, sequence uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	deadline, ok := w.latest[key]
	if !ok || sequence < deadline.Sequence {
		return false
	}
	delete(w.latest, key)
	delete(w.slots[w.bucket(deadline.At)], key)
	return true
}

func (w *Wheel) collectBucket(index int, now time.Time, due *[]Deadline) {
	bucket := w.slots[index]
	for key, deadline := range bucket {
		latest, ok := w.latest[key]
		if !ok || latest.Sequence != deadline.Sequence || !latest.At.Equal(deadline.At) {
			delete(bucket, key)
			continue
		}
		if deadline.At.After(now) {
			continue
		}
		*due = append(*due, deadline)
		delete(bucket, key)
		delete(w.latest, key)
	}
}

func (w *Wheel) Advance(now time.Time) []Deadline {
	w.mu.Lock()
	defer w.mu.Unlock()
	if now.Before(w.watermark) {
		return nil
	}
	var due []Deadline
	steps := int(now.Sub(w.watermark)/w.resolution) + 1
	if steps > len(w.slots) {
		steps = len(w.slots)
	}
	for i := 0; i < steps; i++ {
		w.collectBucket(w.cursor, now, &due)
		w.cursor = (w.cursor + 1) % len(w.slots)
	}
	if delta := now.Sub(w.watermark); delta >= w.resolution {
		w.watermark = w.watermark.Add(time.Duration(int(delta/w.resolution)) * w.resolution)
	}
	sort.Slice(due, func(i, j int) bool {
		if due[i].At.Equal(due[j].At) {
			return due[i].Key < due[j].Key
		}
		return due[i].At.Before(due[j].At)
	})
	return due
}

func (w *Wheel) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.latest)
}
