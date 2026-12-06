package solver

import (
	"testing"

	"github.com/moby/buildkit/util/cond"
	"github.com/stretchr/testify/require"
)

// missingEdgeFactory answers every getEdge as the solver does when an input's
// state was deleted while an edge still referenced it.
type missingEdgeFactory struct{}

func (missingEdgeFactory) getEdge(Edge) *edge       { return nil }
func (missingEdgeFactory) setEdge(Edge, *edge) bool { return false }
func (missingEdgeFactory) hasOwner(Edge, Edge) bool { return false }

func TestCreateInputRequestsWithPendingMissingEdgeRequest(t *testing.T) {
	// NewInputRequest answers a missing input edge with a function request whose
	// payload is nil. If the edge is evaluated again before that request has
	// been received, createInputRequests must not treat it as an *edgeRequest.
	s := &scheduler{
		waitq:    map[*edge]struct{}{},
		incoming: map[*edge][]*edgePipe{},
		outgoing: map[*edge][]*edgePipe{},
		stopped:  make(chan struct{}),
		closed:   make(chan struct{}),
		ef:       missingEdgeFactory{},
	}
	s.cond = cond.NewStatefulCond(&s.mu)

	dep := vtxConst(1, vtxOpt{name: "dep"})
	v := vtxAdd(2, vtxOpt{name: "v", inputs: []Edge{{Vertex: dep}}})
	e := newEdge(Edge{Vertex: v}, nil, newEdgeIndex())
	pf := &pipeFactory{s: s, e: e}

	require.True(t, e.createInputRequests(edgeStatusComplete, pf, false))
	req := e.deps[0].req
	require.Nil(t, req.Request())

	require.NotPanics(t, func() {
		e.createInputRequests(edgeStatusComplete, pf, false)
	})
	require.Same(t, req, e.deps[0].req, "the pending request must be left to complete with its error")
}
