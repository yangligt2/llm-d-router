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

package queue

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPriorityQueue_SetOrderingPolicyReheapsAndPreservesHandles(t *testing.T) {
	t.Parallel()
	now := time.Now()

	pq := New(enqueueTimePolicy)
	first := itemAt(300, "first", now)
	second := itemAt(200, "second", now.Add(time.Second))
	third := itemAt(100, "third", now.Add(2*time.Second))

	pq.Add(first)
	pq.Add(second)
	pq.Add(third)
	require.Equal(t, 3, pq.Len())
	require.Equal(t, uint64(600), pq.ByteSize())
	assert.Same(t, first, pq.Peek())

	// Nil policy update is ignored.
	pq.SetOrderingPolicy(nil)
	assert.Same(t, first, pq.Peek())

	// Switch to smaller-byte-size-first; existing handles must stay valid after re-heap.
	pq.SetOrderingPolicy(byteSizePolicy)
	assert.Same(t, third, pq.Peek())
	assert.Equal(t, 3, pq.Len())
	assert.Equal(t, uint64(600), pq.ByteSize())

	removed, err := pq.Remove(second.Handle())
	require.NoError(t, err)
	assert.Same(t, second, removed)
	assert.True(t, second.Handle().IsInvalidated())
	assert.Equal(t, 2, pq.Len())
	assert.Equal(t, uint64(400), pq.ByteSize())

	// Switch again to latest-enqueue-first; remaining items are first (now) and third (now+2s).
	pq.SetOrderingPolicy(reverseEnqueueTimePolicy)
	assert.Same(t, third, pq.Peek())

	removedRoot, err := pq.Remove(third.Handle())
	require.NoError(t, err)
	assert.Same(t, third, removedRoot)
	assert.Same(t, first, pq.Peek())
	assert.Equal(t, 1, pq.Len())
	assert.Equal(t, uint64(300), pq.ByteSize())
}
