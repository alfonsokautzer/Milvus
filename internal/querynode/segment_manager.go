// SegmentManager is responsible for managing the lifecycle of segments.
type SegmentManager struct {
    replica SegmentReplica
}

// NewSegmentManager returns a new instance of SegmentManager.
func NewSegmentManager(replica SegmentReplica) *SegmentManager {
    return &SegmentManager{
        replica: replica,
    }
}

// LoadSegment loads a new segment into the replica.
func (sm *SegmentManager) LoadSegment(segment *Segment) error {
    return sm.replica.RegisterSegment(segment)
}

// ReleaseSegment releases a segment from the replica.
func (sm *SegmentManager) ReleaseSegment(segmentID int64) error {
    return sm.replica.UnregisterSegment(segmentID)
}

// UpdateSegments atomically updates the segment list.
func (sm *SegmentManager) UpdateSegments(newSegments []*Segment) error {
    return sm.replica.UpdateSegments(newSegments)
}