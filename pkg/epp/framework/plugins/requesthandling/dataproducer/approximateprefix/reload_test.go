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

package approximateprefix

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrprefix "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/prefix"
)

func TestApproxPrefixReload_PreservesWarmCacheAndMultiClusterType(t *testing.T) {
	handle := plugin.NewEppHandle(t.Context(), nil, plugin.WithMetricsRecorder(prometheus.NewRegistry()))
	raw1, err := ApproxPrefixCacheFactory("approx", json.NewDecoder(strings.NewReader(
		`{"autoTune":false,"blockSizeTokens":64,"lruCapacityPerServer":100,"maxPrefixBlocksToMatch":128}`)), handle)
	require.NoError(t, err)
	p1 := raw1.(*dataProducer)

	epMeta := &fwkdl.EndpointMetadata{ID: types.NamespacedName{Namespace: "default", Name: "pod-1"}, Address: "10.0.0.1", Port: "8000"}
	ep := fwksched.NewEndpoint(epMeta, &fwkdl.Metrics{}, fwkdl.NewAttributes())

	tokens := make([]uint32, 128)
	for i := range tokens {
		tokens[i] = uint32(i + 1)
	}
	req := &fwksched.InferenceRequest{
		RequestID: "req-seed",
		Body: &fwkrequest.InferenceRequestBody{
			TokenizedRequest: &fwkrequest.TokenizedRequest{
				Prompts: []fwkrequest.PromptTokens{{TokenIDs: tokens}},
			},
		},
	}
	require.NoError(t, p1.Produce(t.Context(), req, []fwksched.Endpoint{ep}))
	schedRes := &fwksched.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults: map[string]*fwksched.ProfileRunResult{
			"default": {TargetEndpoints: []fwksched.Endpoint{ep}},
		},
	}
	require.NoError(t, p1.PreRequest(t.Context(), req, schedRes))

	// Geometric change (blockSizeTokens 64 -> 128) signals factory fallback.
	_, _, err = p1.Reload(json.NewDecoder(strings.NewReader(
		`{"autoTune":false,"blockSizeTokens":128}`)), handle)
	require.ErrorIs(t, err, plugin.ErrReloadFallbackToFactory)

	// Compatible reload updating lruCapacityPerServer and maxPrefixBlocksToMatch preserves warm block hashes.
	raw2, commitFn, err := p1.Reload(json.NewDecoder(strings.NewReader(
		`{"autoTune":false,"blockSizeTokens":64,"lruCapacityPerServer":50,"maxPrefixBlocksToMatch":256}`)), handle)
	require.NoError(t, err)
	require.NotNil(t, commitFn)
	p2 := raw2.(*dataProducer)
	assert.Same(t, p1.approxCore, p2.approxCore)
	commitFn()

	reqHit := &fwksched.InferenceRequest{
		RequestID: "req-hit",
		Body: &fwkrequest.InferenceRequestBody{
			TokenizedRequest: &fwkrequest.TokenizedRequest{
				Prompts: []fwkrequest.PromptTokens{{TokenIDs: tokens}},
			},
		},
	}
	epCheck := fwksched.NewEndpoint(epMeta, &fwkdl.Metrics{}, fwkdl.NewAttributes())
	require.NoError(t, p2.Produce(t.Context(), reqHit, []fwksched.Endpoint{epCheck}))
	rawInfo, ok := epCheck.Get(p2.dk)
	require.True(t, ok)
	info := rawInfo.(*attrprefix.PrefixCacheMatchInfo)
	assert.Equal(t, 2, info.MatchBlocks(), "warm prefix blocks seeded on Gen 1 must hit on Gen 2")

	// MultiClusterProducer.Reload preserves MultiClusterPluginType.
	mcRaw, err := MultiClusterFactory("mc-approx", json.NewDecoder(strings.NewReader(
		`{"autoTune":false,"blockSizeTokens":64}`)), handle)
	require.NoError(t, err)
	mc1 := mcRaw.(*MultiClusterProducer)
	mcReloaded, mcCommit, err := mc1.Reload(json.NewDecoder(strings.NewReader(
		`{"autoTune":false,"blockSizeTokens":64,"maxPrefixBlocksToMatch":512}`)), handle)
	require.NoError(t, err)
	if mcCommit != nil {
		mcCommit()
	}
	assert.Equal(t, MultiClusterPluginType, mcReloaded.TypedName().Type)
}
