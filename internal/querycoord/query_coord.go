// QueryCoord is responsible for coordinating the query nodes.
type QueryCoord struct {
    queryNodes []*QueryNode
}

// NewQueryCoord returns a new instance of QueryCoord.
func NewQueryCoord(queryNodes []*QueryNode) *QueryCoord {
    return &QueryCoord{
        queryNodes: queryNodes,
    }
}

// CompactSegments compacts the segments and updates the query nodes.
func (qc *QueryCoord) CompactSegments(segments []*Segment) error {
    newSegments := make([]*Segment, 0)
    // Compact the segments
    for _, segment := range segments {
        newSegments = append(newSegments, compactSegment(segment))
    }
    // Update the query nodes
    for _, queryNode := range qc.queryNodes {
        queryNode.UpdateSegments(newSegments)
    }
    return nil
}