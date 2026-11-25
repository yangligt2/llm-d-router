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

package burstprefix

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func makeReloadEndpoints(names ...string) []fwksched.Endpoint {
	eps := make([]fwksched.Endpoint, len(names))
	for i, name := range names {
		eps[i] = fwksched.NewEndpoint(
			&fwkdl.EndpointMetadata{ID: types.NamespacedName{Namespace: "default", Name: name}},
			&fwkdl.Metrics{},
			fwkdl.NewAttributes(),
		)
	}
	return eps
}

func TestReload_SharesActiveBatchAndDefersCommit(t *testing.T) {
	handle := plugin.NewEppHandle(t.Context(), nil)
	raw1, err := Factory("burst", json.NewDecoder(strings.NewReader(`{"windowDurationMs":40,"blockSizeTokens":4,"maxPerReplica":-1}`)), handle)
	require.NoError(t, err)
	p1 := raw1.(*dataProducer)

	// Invalid reload leaves p1 untouched.
	_, _, err = p1.Reload(json.NewDecoder(strings.NewReader(`{"windowDurationMs":0}`)), handle)
	require.Error(t, err)

	// Geometric change (blockSizeTokens) signals factory fallback.
	_, _, err = p1.Reload(json.NewDecoder(strings.NewReader(`{"windowDurationMs":40,"blockSizeTokens":8}`)), handle)
	require.ErrorIs(t, err, plugin.ErrReloadFallbackToFactory)

	// Valid reload shares batchCoordinator and defers placement updates until commitFn runs.
	raw2, commitFn, err := p1.Reload(json.NewDecoder(strings.NewReader(`{"windowDurationMs":25,"blockSizeTokens":4,"maxPerReplica":1,"balanceBy":"tokens"}`)), handle)
	require.NoError(t, err)
	require.NotNil(t, commitFn)
	p2 := raw2.(*dataProducer)
	assert.Same(t, p1.batchCoordinator, p2.batchCoordinator)

	p1.mu.Lock()
	assert.Equal(t, unlimitedPerReplica, p1.maxPerReplica, "before commitFn, shared coordinator retains Gen 1 settings")
	assert.False(t, p1.byTokens)
	p1.mu.Unlock()

	commitFn()
	p1.mu.Lock()
	assert.Equal(t, 1, p1.maxPerReplica)
	assert.True(t, p1.byTokens)
	p1.mu.Unlock()

	// Concurrent requests straddling p1 and p2 co-locate in the shared batch without data races.
	tokens := []uint32{1, 2, 3, 4, 5, 6, 7, 8}
	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		eps := makeReloadEndpoints("pod-a", "pod-b")
		errCh <- p1.Produce(t.Context(), tokenizedRequest(tokens), eps)
	}()
	go func() {
		defer wg.Done()
		eps := makeReloadEndpoints("pod-a", "pod-b")
		errCh <- p2.Produce(t.Context(), tokenizedRequest(tokens), eps)
	}()
	wg.Wait()
	close(errCh)
	for produceErr := range errCh {
		require.NoError(t, produceErr)
	}
}
