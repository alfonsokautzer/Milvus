// SegmentReplica is the interface for managing in-memory segment lists.
type SegmentReplica interface {
    // RegisterSegment adds a new segment to the replica.
    RegisterSegment(segment *Segment) error
    // UnregisterSegment removes a segment from the replica.
    UnregisterSegment(segmentID int64) error
    // GetSegments returns the current list of segments in the replica.
    GetSegments() []*Segment
    // UpdateSegments atomically updates the segment list.
    UpdateSegments(newSegments []*Segment) error
}

// segmentReplica implements the SegmentReplica interface.
type segmentReplica struct {
    mu        sync.RWMutex
    segments  []*Segment
    version   int64
}

// NewSegmentReplica returns a new instance of segmentReplica.
func NewSegmentReplica() SegmentReplica {
    return &segmentReplica{
        segments: make([]*Segment, 0),
    }
}

// RegisterSegment adds a new segment to the replica.
func (sr *segmentReplica) RegisterSegment(segment *Segment) error {
    sr.mu.Lock()
    defer sr.mu.Unlock()
    sr.segments = append(sr.segments, segment)
    sr.version++
    return nil
}

// UnregisterSegment removes a segment from the replica.
func (sr *segmentReplica) UnregisterSegment(segmentID int64) error {
    sr.mu.Lock()
    defer sr.mu.Unlock()
    for i, segment := range sr.segments {
        if segment.ID == segmentID {
            sr.segments = append(sr.segments[:i], sr.segments[i+1:]...)
            sr.version++
            return nil
        }
    }
    return errors.New("segment not found")
}

// GetSegments returns the current list of segments in the replica.
func (sr *segmentReplica) GetSegments() []*Segment {
    sr.mu.RLock()
    defer sr.mu.RUnlock()
    return sr.segments
}

// UpdateSegments atomically updates the segment list.
func (sr *segmentReplica) UpdateSegments(newSegments []*Segment) error {
    sr.mu.Lock()
    defer sr.mu.Unlock()
    sr.segments = newSegments
    sr.version++
    return nil
}