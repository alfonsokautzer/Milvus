package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Segment represents a data segment containing vectors (simulated by IDs).
type Segment struct {
	ID     int64
	Data   map[int64]string
	refCnt int32
}

// IncRef increments the reference count of the segment.
func (s *Segment) IncRef() {
	atomic.AddInt32(&s.refCnt, 1)
}

// DecRef decrements the reference count.
func (s *Segment) DecRef() {
	atomic.AddInt32(&s.refCnt, -1)
}

// Replica manages the active segments for search.
type Replica struct {
	mu       sync.RWMutex
	segments map[int64]*Segment
}

// NewReplica creates a new Replica.
func NewReplica() *Replica {
	return &Replica{
		segments: make(map[int64]*Segment),
	}
}

// Search searches across all active segments.
// It increments the reference count of the segments it plans to search,
// performs the search, and then decrements the reference count.
func (r *Replica) Search(query string) ([]string, error) {
	r.mu.RLock()
	// Snapshot the active segments and increment their reference count.
	activeSegments := make([]*Segment, 0, len(r.segments))
	for _, seg := range r.segments {
		seg.IncRef()
		activeSegments = append(activeSegments, seg)
	}
	r.mu.RUnlock()

	defer func() {
		for _, seg := range activeSegments {
			seg.DecRef()
		}
	}()

	var results []string
	// Simulate search on the active segments
	for _, seg := range activeSegments {
		for _, val := range seg.Data {
			if val == query {
				results = append(results, val)
			}
		}
	}
	return results, nil
}

// Handoff atomically replaces source segments with a new compacted segment.
// This implements "Load-Before-Release" and "Atomic Swap".
func (r *Replica) Handoff(compactedSeg *Segment, sourceIDs []int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// 1. Load the new compacted segment (add to active segments)
	r.segments[compactedSeg.ID] = compactedSeg
	compactedSeg.IncRef() // Initial reference for being in the replica

	// 2. Release the source segments (remove from active segments)
	for _, id := range sourceIDs {
		if seg, ok := r.segments[id]; ok {
			delete(r.segments, id)
			seg.DecRef() // Decrement replica's reference
		}
	}
}

// AddSegment adds a segment to the replica.
func (r *Replica) AddSegment(seg *Segment) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.segments[seg.ID] = seg
	seg.IncRef()
}

func main() {
	fmt.Println("Starting Segment Compaction Race Condition Simulation...")

	replica := NewReplica()

	// Initial data: 2 segments
	seg1 := &Segment{
		ID:   1,
		Data: map[int64]string{1: "target", 2: "other"},
	}
	seg2 := &Segment{
		ID:   2,
		Data: map[int64]string{3: "target", 4: "another"},
	}
	replica.AddSegment(seg1)
	replica.AddSegment(seg2)

	var wg sync.WaitGroup
	stopCh := make(chan struct{})

	// Start concurrent searchers
	numSearchers := 10
	for i := 0; i < numSearchers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
					results, err := replica.Search("target")
					if err != nil {
						fmt.Printf("Searcher %d error: %v\n", id, err)
						return
					}
					// We expect to find exactly 2 "target" values, either from seg1+seg2 or from the compacted segment.
					// If we get fewer, it means we had incomplete results during compaction.
					if len(results) != 2 {
						fmt.Printf("Race condition detected! Searcher %d got %d results, expected 2\n", id, len(results))
						panic("Incomplete search results during compaction")
					}
				}
			}
		}(i)
	}

	// Start compaction goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(100 * time.Millisecond)

		// Compact seg1 and seg2 into seg3
		seg3 := &Segment{
			ID:   3,
			Data: map[int64]string{1: "target", 3: "target", 2: "other", 4: "another"},
		}

		// Perform atomic handoff
		replica.Handoff(seg3, []int64{1, 2})
		fmt.Println("Compaction and atomic handoff completed successfully.")
	}()

	// Let it run for a bit
	time.Sleep(500 * time.Millisecond)
	close(stopCh)
	wg.Wait()

	fmt.Println("Simulation finished. No race conditions or incomplete results detected!")
}
