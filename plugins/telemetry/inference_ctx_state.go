package telemetry

import (
	"sync"
	"time"

	schemas "github.com/maximhq/bifrost/core/schemas"
)

// Per-request inference state is stored in the BifrostContext and shared between the
// synchronous hooks (PreLLMHook of attempt i+1) and the async goroutine that PostLLMHook
// starts for attempt i. Every container below is therefore guarded by its own mutex, and
// creation in the context is serialised by inferenceCtxStateMu so that two goroutines can
// never install two different containers for one request.
var inferenceCtxStateMu sync.Mutex

// dispatchedAttempts tracks which fallback attempts incremented the executing gauge and
// have not released it yet.
type dispatchedAttempts struct {
	mu sync.Mutex
	m  map[int]bool
}

func (d *dispatchedAttempts) mark(idx int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.m == nil {
		d.m = make(map[int]bool)
	}
	d.m[idx] = true
}

// takeIfMarked reports whether idx was marked and clears the mark in the same critical
// section, so exactly one caller releases a given attempt.
func (d *dispatchedAttempts) takeIfMarked(idx int) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.m[idx] {
		return false
	}
	delete(d.m, idx)
	return true
}

func getOrCreateDispatchedAttempts(ctx *schemas.BifrostContext) *dispatchedAttempts {
	inferenceCtxStateMu.Lock()
	defer inferenceCtxStateMu.Unlock()
	if existing, ok := ctx.Value(inferenceDispatchedAttemptsKey).(*dispatchedAttempts); ok && existing != nil {
		return existing
	}
	attempts := &dispatchedAttempts{}
	ctx.SetValue(inferenceDispatchedAttemptsKey, attempts)
	return attempts
}

// bifrostRequestState is the per-request state of the ai_bifrost_local_* and
// ai_bifrost_request_duration_seconds families. One per logical request: created by
// the first PreLLMHook, kept across fallback attempts.
type bifrostRequestState struct {
	acceptedAt time.Time
	route      string

	mu       sync.Mutex
	local    bool // a local-provider attempt was accepted
	ttftSeen bool

	terminal sync.Once
}

// markLocal reports true only for the first local acceptance of the request.
func (s *bifrostRequestState) markLocal() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.local {
		return false
	}
	s.local = true
	return true
}

func (s *bifrostRequestState) isLocal() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.local
}

// takeFirstContent reports true only for the first content chunk of a local request.
func (s *bifrostRequestState) takeFirstContent() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.local || s.ttftSeen {
		return false
	}
	s.ttftSeen = true
	return true
}

func getOrCreateBifrostRequestState(ctx *schemas.BifrostContext, route string) *bifrostRequestState {
	inferenceCtxStateMu.Lock()
	defer inferenceCtxStateMu.Unlock()
	if existing, ok := ctx.Value(bifrostRequestStateKey).(*bifrostRequestState); ok && existing != nil {
		return existing
	}
	state := &bifrostRequestState{acceptedAt: time.Now(), route: route}
	ctx.SetValue(bifrostRequestStateKey, state)
	return state
}

// attemptFinalizations holds one sync.Once per fallback attempt.
type attemptFinalizations struct {
	mu sync.Mutex
	m  map[int]*sync.Once
}

func (a *attemptFinalizations) get(attempt int) *sync.Once {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.m == nil {
		a.m = make(map[int]*sync.Once)
	}
	if once := a.m[attempt]; once != nil {
		return once
	}
	once := &sync.Once{}
	a.m[attempt] = once
	return once
}

func getOrCreateAttemptFinalizations(ctx *schemas.BifrostContext) *attemptFinalizations {
	inferenceCtxStateMu.Lock()
	defer inferenceCtxStateMu.Unlock()
	if existing, ok := ctx.Value(inferenceAttemptFinalizationKey).(*attemptFinalizations); ok && existing != nil {
		return existing
	}
	attempts := &attemptFinalizations{}
	ctx.SetValue(inferenceAttemptFinalizationKey, attempts)
	return attempts
}
