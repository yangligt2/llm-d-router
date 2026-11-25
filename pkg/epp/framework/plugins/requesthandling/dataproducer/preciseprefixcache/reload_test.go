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

package preciseprefixcache

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
)

func TestPrecisePrefixCacheReload_PreservesKVIndexAndEnablesSpeculativeCache(t *testing.T) {
	handle := plugin.NewEppHandle(t.Context(), nil)
	raw1, err := PluginFactory("precise", json.NewDecoder(strings.NewReader(`{
		"tokenProcessorConfig": {"blockSize": 4},
		"speculativeIndexing": false
	}`)), handle)
	require.NoError(t, err)
	p1 := raw1.(*Producer)

	// Seed a confirmed block directly in Gen 1's KVBlockIndex.
	testHash := kvblock.BlockHash(777)
	require.NoError(t, p1.kvCacheIndexer.KVBlockIndex().Add(t.Context(), nil,
		[]kvblock.BlockHash{testHash},
		[]kvblock.PodEntry{{PodIdentifier: "10.0.0.1:8000", DeviceTier: "gpu"}},
	))

	// Invalid speculativeTTL fails without side effects.
	_, _, err = p1.Reload(json.NewDecoder(strings.NewReader(`{
		"tokenProcessorConfig": {"blockSize": 4},
		"speculativeIndexing": true,
		"speculativeTTL": "invalid"
	}`)), handle)
	require.Error(t, err)

	// Geometric change (blockSize) returns ErrReloadFallbackToFactory.
	_, _, err = p1.Reload(json.NewDecoder(strings.NewReader(`{
		"tokenProcessorConfig": {"blockSize": 16}
	}`)), handle)
	require.ErrorIs(t, err, plugin.ErrReloadFallbackToFactory)

	// Compatible reload updating backendConfigs, speculativeIndexing, speculativeTTL, and seedDecodeWhenDisaggregated.
	raw2, commitFn, err := p1.Reload(json.NewDecoder(strings.NewReader(`{
		"tokenProcessorConfig": {"blockSize": 4},
		"indexerConfig": {
			"kvCacheBackendConfigs": [
				{"name": "gpu", "weight": 1.0},
				{"name": "cpu", "weight": 0.5}
			]
		},
		"speculativeIndexing": true,
		"speculativeTTL": "5s",
		"seedDecodeWhenDisaggregated": true
	}`)), handle)
	require.NoError(t, err)
	require.NotNil(t, commitFn)
	p2 := raw2.(*Producer)

	assert.Same(t, p1.kvCacheIndexer.KVBlockIndex(), p2.kvCacheIndexer.KVBlockIndex())
	assert.True(t, p2.speculativeEnabled)
	assert.Equal(t, 5*time.Second, p2.speculativeTTL)
	assert.True(t, p2.seedDecode)
	assert.False(t, p1.specState.started, "speculative cache goroutine must not start before commitFn")

	commitFn()
	assert.True(t, p1.specState.started)

	// Confirmed block inserted before reload remains present in Gen 2's shared index.
	lookup, err := p2.kvCacheIndexer.KVBlockIndex().Lookup(t.Context(), []kvblock.BlockHash{testHash}, nil)
	require.NoError(t, err)
	assert.Contains(t, lookup, testHash)
}
