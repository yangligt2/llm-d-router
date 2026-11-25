/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sessionaffinity

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func TestSessionIDHeaderReloadPreservesCoreAndResetsTicker(t *testing.T) {
	ctx := t.Context()
	handle := plugin.NewEppHandle(ctx, nil)

	s1 := NewSessionIDHeader(
		SessionIDConfig{
			Sources:              []SessionIDSource{{Header: "x-sid-v1"}},
			EvictionTTLSeconds:   3600,
			EvictionSweepSeconds: 3600,
		},
		"decode",
		testPluginKey,
		handle,
	)

	podA := newTestEndpoint("pod-a")
	podB := newTestEndpoint("pod-b")
	candidates := []scheduling.Endpoint{podA, podB}

	bindReq := &scheduling.InferenceRequest{
		RequestID: "req-bind",
		Headers:   map[string]string{"x-sid-v1": "sess-1"},
	}
	s1.PreRequest(ctx, bindReq, &scheduling.SchedulingResult{
		PrimaryProfileName: "decode",
		ProfileResults: map[string]*scheduling.ProfileRunResult{
			"decode": {TargetEndpoints: []scheduling.Endpoint{podB}},
		},
	})

	// Stage reload with same profileName, new source header, and short TTL + sweep.
	s2, commit := s1.Reload(
		SessionIDConfig{
			Sources:              []SessionIDSource{{Header: "x-sid-v2"}},
			EvictionTTLSeconds:   0.01,
			EvictionSweepSeconds: 0.005,
		},
		"decode",
		handle,
	)

	assert.Same(t, s1.bindingCore, s2.bindingCore)
	assert.Equal(t, int64(3600*time.Second), s1.ttlNanos.Load(), "TTL must not change before commit")
	assert.Equal(t, int64(3600*time.Second), s1.sweepIntervalNanos.Load(), "sweep interval must not change before commit")

	// Backdate a second binding so it expires once the committed TTL and ticker apply.
	s1.bindings.Store("sess-stale", binding{podName: podKey("pod-a"), lastSeen: time.Now().Add(-time.Second)})

	commit()
	assert.Equal(t, int64(10*time.Millisecond), s2.ttlNanos.Load())
	assert.Equal(t, int64(5*time.Millisecond), s2.sweepIntervalNanos.Load())

	// Warm binding for sess-1 remains accessible through the updated header source.
	chosen, ok := s2.Choose(ctx, &scheduling.InferenceRequest{
		RequestID: "req-check",
		Headers:   map[string]string{"x-sid-v2": "sess-1"},
	}, candidates)
	require.True(t, ok)
	assert.Equal(t, podB, chosen)

	// Single background eviction goroutine wakes on reconfigCh and sweeps sess-stale.
	require.Eventually(t, func() bool {
		return s2.boundPod("sess-stale") == ""
	}, 2*time.Second, 5*time.Millisecond)
}

func TestSessionIDHeaderReloadProfileChangeAllocatesFreshCore(t *testing.T) {
	ctx := t.Context()
	handle := plugin.NewEppHandle(ctx, nil)

	s1 := NewSessionIDHeader(
		SessionIDConfig{
			Sources:              []SessionIDSource{{Header: DefaultSessionIDHeader}},
			EvictionTTLSeconds:   300,
			EvictionSweepSeconds: 10,
		},
		"decode",
		testPluginKey,
		handle,
	)
	podA := newTestEndpoint("pod-a")
	s1.PreRequest(ctx, &scheduling.InferenceRequest{
		RequestID: "req-1",
		Headers:   map[string]string{DefaultSessionIDHeader: "sess-1"},
	}, &scheduling.SchedulingResult{
		PrimaryProfileName: "decode",
		ProfileResults: map[string]*scheduling.ProfileRunResult{
			"decode": {TargetEndpoints: []scheduling.Endpoint{podA}},
		},
	})
	require.Equal(t, podKey("pod-a"), s1.boundPod("sess-1"))

	s2, commit := s1.Reload(
		SessionIDConfig{
			Sources:              []SessionIDSource{{Header: DefaultSessionIDHeader}},
			EvictionTTLSeconds:   0.01,
			EvictionSweepSeconds: 0.005,
		},
		"prefill",
		handle,
	)
	assert.NotSame(t, s1.bindingCore, s2.bindingCore)
	assert.Empty(t, s2.boundPod("sess-1"), "profile change must not inherit bindings from previous profile")

	commit()
	s2.bindings.Store("sess-expired", binding{podName: podKey("pod-a"), lastSeen: time.Now().Add(-time.Second)})
	require.Eventually(t, func() bool {
		return s2.boundPod("sess-expired") == ""
	}, 2*time.Second, 5*time.Millisecond)
}

func TestSessionIDHeaderReloadConcurrentRace(t *testing.T) {
	ctx := t.Context()
	handle := plugin.NewEppHandle(ctx, nil)
	s1 := NewSessionIDHeader(
		SessionIDConfig{
			Sources:              []SessionIDSource{{Header: DefaultSessionIDHeader}},
			EvictionTTLSeconds:   60,
			EvictionSweepSeconds: 0.005,
		},
		"",
		testPluginKey,
		handle,
	)
	s2, commit := s1.Reload(
		SessionIDConfig{
			Sources:              []SessionIDSource{{Header: DefaultSessionIDHeader}},
			EvictionTTLSeconds:   120,
			EvictionSweepSeconds: 0.002,
		},
		"",
		handle,
	)

	podA := newTestEndpoint("pod-a")
	podB := newTestEndpoint("pod-b")
	candidates := []scheduling.Endpoint{podA, podB}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range 100 {
			sid := "s-" + strconv.Itoa(i%10)
			req := &scheduling.InferenceRequest{
				RequestID: "g1-" + strconv.Itoa(i),
				Headers:   map[string]string{DefaultSessionIDHeader: sid},
			}
			s1.Choose(ctx, req, candidates)
			s1.PreRequest(ctx, req, schedulingResultFor(podA))
		}
	}()
	go func() {
		defer wg.Done()
		commit()
	}()
	go func() {
		defer wg.Done()
		for i := range 100 {
			sid := "s-" + strconv.Itoa(i%10)
			req := &scheduling.InferenceRequest{
				RequestID: "g2-" + strconv.Itoa(i),
				Headers:   map[string]string{DefaultSessionIDHeader: sid},
			}
			s2.Choose(ctx, req, candidates)
			s2.PreRequest(ctx, req, schedulingResultFor(podB))
		}
	}()
	wg.Wait()
}
