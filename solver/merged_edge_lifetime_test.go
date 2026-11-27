package solver

import (
	"context"
	"testing"
	"time"

	"github.com/moby/buildkit/session"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

// TestMergeIntoDiscardedJobEdge drives one interleaving of two jobs whose
// vertices have different digests and the same cache keys:
//
//  0. The shared dep is already in the cache.
//  1. Job B starts first, so B's dep edge is the one in the index.
//  2. Job A starts. A's dep edge merges into B's. A's top edge waits on its
//     cache map.
//  3. A is canceled and discarded while its Build is still waiting. A's
//     states have no other job, so they are deleted, and A's edges are
//     released from the index.
//  4. A's cache map finishes anyway. A's released top edge now has a cache
//     key and stores itself in the index again.
//  5. B's top edge gets the same key and merges into A's released edge.
//
// B must still build. Before the fix, A's released edge served B's request
// and looked up A's deleted dep state: "failed to get edge: inconsistent
// graph state".
func TestMergeIntoDiscardedJobEdge(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	s := NewSolver(SolverOpt{ResolveOpFunc: testOpResolver})
	defer s.Close()

	waitFor := func(msg string, cond func() bool) {
		t.Helper()
		require.Eventually(t, cond, 10*time.Second, time.Millisecond, msg)
	}
	indexed := func(e *edge) bool {
		s.index.mu.Lock()
		defer s.index.mu.Unlock()
		return len(s.index.backRefs[e]) > 0
	}

	// 0. warm the dep's cache, so dep edges get cache keys without executing
	jw, err := s.NewJob("warm")
	require.NoError(t, err)
	_, err = jw.Build(ctx, Edge{Vertex: vtxConst(1, vtxOpt{name: "depWarm", cacheKeySeed: "dep"})})
	require.NoError(t, err)
	require.NoError(t, jw.Discard())

	depA := vtxConst(1, vtxOpt{name: "depA", cacheKeySeed: "dep"})
	depB := vtxConst(1, vtxOpt{name: "depB", cacheKeySeed: "dep"})
	topA := newGatedCacheMapVertex(vtxAdd(1, vtxOpt{name: "topA", cacheKeySeed: "top", inputs: []Edge{{Vertex: depA}}}))
	topB := newGatedCacheMapVertex(vtxAdd(1, vtxOpt{name: "topB", cacheKeySeed: "top", inputs: []Edge{{Vertex: depB}}}))

	// 1. B first
	jb, err := s.NewJob("b")
	require.NoError(t, err)
	resB := make(chan error, 1)
	go func() {
		res, err := jb.Build(ctx, Edge{Vertex: topB})
		if err == nil && unwrapInt(res) != 2 {
			err = errors.Errorf("result %d, want 2", unwrapInt(res))
		}
		resB <- err
	}()
	<-topB.entered
	depBEdge := s.getEdge(Edge{Vertex: depB})
	waitFor("B's dep edge indexed", func() bool { return indexed(depBEdge) })

	// 2. A merges its dep into B's
	ja, err := s.NewJob("a")
	require.NoError(t, err)
	ctxA, cancelA := context.WithCancelCause(ctx)
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		ja.Build(ctxA, Edge{Vertex: topA})
	}()
	<-topA.entered
	topAEdge := s.getEdge(Edge{Vertex: topA})
	waitFor("A's dep edge merged into B's", func() bool { return s.getEdge(Edge{Vertex: depA}) == depBEdge })
	waitFor("A's top edge has its dep key", func() bool {
		s.s.mu.Lock()
		defer s.s.mu.Unlock()
		return len(topAEdge.deps[0].keys) > 0
	})

	// 3. A ends while its Build still waits, as a solve does when another solve
	// of the same job fails and ends the session
	cancelA(errors.New("job A canceled"))
	require.NoError(t, ja.Discard())
	require.Nil(t, s.getState(Edge{Vertex: topA}), "A's top state outlived A")
	require.Nil(t, s.getState(Edge{Vertex: depA}), "A's dep state outlived A")

	// 4. A's cache map finishes anyway
	close(topA.release)
	waitFor("A's released top edge processed its cache map", func() bool {
		s.s.mu.Lock()
		defer s.s.mu.Unlock()
		return topAEdge.cacheMap != nil
	})
	<-doneA

	// 5. B's top edge gets the same key
	close(topB.release)
	select {
	case err := <-resB:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("B did not finish")
	}
	require.NoError(t, jb.Discard())

	s.mu.RLock()
	defer s.mu.RUnlock()
	require.Empty(t, s.actives, "states left active after every job was discarded")
}

// gatedCacheMapVertex holds its first cache map until release is closed and
// then completes it whether or not the request was canceled, as a cache key
// computation that does not observe cancellation does.
type gatedCacheMapVertex struct {
	*vertexAdd
	entered, release chan struct{}
}

func newGatedCacheMapVertex(v *vertexAdd) *gatedCacheMapVertex {
	return &gatedCacheMapVertex{vertexAdd: v, entered: make(chan struct{}), release: make(chan struct{})}
}

func (v *gatedCacheMapVertex) Sys() interface{} {
	return v
}

func (v *gatedCacheMapVertex) CacheMap(ctx context.Context, g session.Group, index int) (*CacheMap, bool, error) {
	if index == 0 {
		close(v.entered)
		<-v.release
	}
	return v.vertexAdd.CacheMap(context.WithoutCancel(ctx), g, index)
}
