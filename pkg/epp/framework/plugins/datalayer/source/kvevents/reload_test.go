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

package kvevents //nolint:testpackage // verifies internal consumer staging and resync targeting

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	events "github.com/llm-d/llm-d-router/pkg/kvevents"
)

func consumerOps(c *recordingConsumer) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.operations)
}

func resetConsumerOps(c *recordingConsumer) {
	c.mu.Lock()
	c.operations = nil
	c.sequences = nil
	c.mu.Unlock()
}

func TestSourceConsumerStaging_AbortCommitAndSelectiveResync(t *testing.T) {
	ctx := t.Context()
	cfg := events.DefaultConfig()
	cfg.PodDiscoveryConfig.SocketPort = 5557

	s, err := New(ctx, "kv-shared", cfg)
	require.NoError(t, err)

	kept := &recordingConsumer{name: "kept-consumer"}
	removed := &recordingConsumer{name: "removed-consumer"}
	require.NoError(t, s.AddConsumer(kept.TypedName(), kept))
	require.NoError(t, s.AddConsumer(removed.TypedName(), removed))

	s.mu.Lock()
	s.started = true
	s.mu.Unlock()
	require.NoError(t, s.subscribers.EnsureSubscriber(ctx, "default/pod-1", "10.0.0.1:8000", "inproc://reload-kv-test", "", "", "", false))
	assert.Equal(t, []string{"10.0.0.1:8000"}, s.subscribers.ActiveSourceEndpoints())

	// Wait for the initial EnsureSubscriber reset task queued on the pool to complete cleanly.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, []string{"reset:10.0.0.1:8000"}, consumerOps(kept))
		assert.Equal(c, []string{"reset:10.0.0.1:8000"}, consumerOps(removed))
	}, time.Second, 10*time.Millisecond)
	resetConsumerOps(kept)
	resetConsumerOps(removed)

	// Unstaged AddConsumer after startup is rejected.
	late := &recordingConsumer{name: "late-consumer"}
	require.ErrorContains(t, s.AddConsumer(late.TypedName(), late), "after endpoint discovery started")

	// Aborted staging discards staged consumers without affecting active consumers.
	s.BeginConsumerStage()
	aborted := &recordingConsumer{name: "aborted-consumer"}
	require.NoError(t, s.AddConsumer(aborted.TypedName(), aborted))
	s.AbortConsumerStage()

	require.NoError(t, s.ProcessEvents(ctx, events.EventSource{Endpoint: "10.0.0.1:8000", Sequence: 1}, events.EventBatch{}))
	assert.Equal(t, []string{"batch:10.0.0.1:8000"}, consumerOps(kept))
	assert.Equal(t, []string{"batch:10.0.0.1:8000"}, consumerOps(removed))
	assert.Empty(t, consumerOps(aborted))

	// Committed staging retains kept, drops removed, and adds added-consumer marked pending for resync.
	s.BeginConsumerStage()
	added := &recordingConsumer{name: "added-consumer"}
	require.NoError(t, s.AddConsumer(added.TypedName(), added))
	s.CommitConsumerStage(map[plugin.TypedName]bool{
		kept.TypedName(): true,
	})

	// Resync reset + rebuild reaches ONLY added-consumer; kept-consumer is untouched and removed-consumer is gone.
	resyncSrc := events.EventSource{Endpoint: "10.0.0.1:8000", Sequence: 5, Resync: true}
	require.NoError(t, s.Reset(ctx, resyncSrc))
	require.NoError(t, s.ProcessEvents(ctx, resyncSrc, events.EventBatch{}))
	assert.Equal(t, []string{"batch:10.0.0.1:8000"}, consumerOps(kept))
	assert.Equal(t, []string{"batch:10.0.0.1:8000"}, consumerOps(removed))
	assert.Equal(t, []string{"reset:10.0.0.1:8000", "batch:10.0.0.1:8000"}, consumerOps(added))

	// Shared stream batch <= skipThrough (5) is skipped on added-consumer, then sequence 6 reaches both kept and added.
	require.NoError(t, s.ProcessEvents(ctx, events.EventSource{Endpoint: "10.0.0.1:8000", Sequence: 5}, events.EventBatch{}))
	assert.Len(t, consumerOps(kept), 2)
	assert.Len(t, consumerOps(added), 2)

	require.NoError(t, s.ProcessEvents(ctx, events.EventSource{Endpoint: "10.0.0.1:8000", Sequence: 6}, events.EventBatch{}))
	assert.Len(t, consumerOps(kept), 3)
	assert.Len(t, consumerOps(added), 3)
	assert.Len(t, consumerOps(removed), 1)
}
