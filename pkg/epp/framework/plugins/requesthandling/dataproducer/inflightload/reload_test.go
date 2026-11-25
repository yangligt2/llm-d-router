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

package inflightload

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
)

func TestInFlightLoadReload_PreservesActiveCountersAndLearnedStats(t *testing.T) {
	handle := fwkplugin.NewEppHandle(t.Context(), nil, fwkplugin.WithMetricsRecorder(prometheus.NewRegistry()))
	raw1, err := InFlightLoadProducerFactory("inflight", json.NewDecoder(strings.NewReader(
		`{"addEstimatedOutputTokens":false,"maxEstimatedOutputTokens":256}`)), handle)
	require.NoError(t, err)
	p1 := raw1.(*InFlightLoadProducer)

	epMeta := &datalayer.EndpointMetadata{ID: types.NamespacedName{Namespace: "default", Name: "pod-1"}}
	dlEp := datalayer.NewEndpoint(epMeta, &datalayer.Metrics{})
	require.NoError(t, p1.Extract(t.Context(), datalayer.EndpointEvent{Type: datalayer.EventAddOrUpdate, Endpoint: dlEp}))
	ep := fwksched.NewEndpoint(epMeta, dlEp.GetMetrics(), dlEp.GetAttributes())

	// Dispatch an in-flight request on Gen 1 before reload.
	req := &fwksched.InferenceRequest{
		RequestID: "req-1",
		Body: &fwkrequest.InferenceRequestBody{
			TokenizedRequest: &fwkrequest.TokenizedRequest{
				Prompts: []fwkrequest.PromptTokens{{TokenIDs: make([]uint32, 32)}},
			},
		},
	}
	schedRes := &fwksched.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults: map[string]*fwksched.ProfileRunResult{
			"default": {TargetEndpoints: []fwksched.Endpoint{ep}},
		},
	}
	req.SchedulingResult = schedRes
	require.NoError(t, p1.PreRequest(t.Context(), req, schedRes))

	// Invalid negative maxEstimatedOutputTokens rejected without side effects.
	_, _, err = p1.Reload(json.NewDecoder(strings.NewReader(`{"maxEstimatedOutputTokens":-5}`)), handle)
	require.Error(t, err)

	// Changing syncCrossReplicaState signals factory fallback.
	_, _, err = p1.Reload(json.NewDecoder(strings.NewReader(`{"syncCrossReplicaState":false}`)), handle)
	require.ErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)

	// Compatible reload shares inflightCore while updating estimation flags.
	raw2, commitFn, err := p1.Reload(json.NewDecoder(strings.NewReader(
		`{"addEstimatedOutputTokens":true,"maxEstimatedOutputTokens":512}`)), handle)
	require.NoError(t, err)
	assert.Nil(t, commitFn)
	p2 := raw2.(*InFlightLoadProducer)
	assert.Same(t, p1.inflightCore, p2.inflightCore)
	assert.True(t, p2.addEstimatedOutputTokens)

	// Gen 2 immediately observes the active request dispatched on Gen 1.
	require.NoError(t, p2.Produce(t.Context(), req, []fwksched.Endpoint{ep}))
	loadRaw, ok := ep.Get(p2.dk)
	require.True(t, ok)
	load := loadRaw.(*attrconcurrency.InFlightLoad)
	assert.Equal(t, int64(1), load.Requests)
	assert.Equal(t, int64(32), load.Tokens)

	// Completing Gen 1's stream decrements the shared counter back to zero.
	p1.ResponseBody(context.Background(), req, &fwkrh.Response{EndOfStream: true}, epMeta)
	epAfter := fwksched.NewEndpoint(epMeta, dlEp.GetMetrics(), dlEp.GetAttributes())
	loadRawAfter, ok := epAfter.Get(p2.dk)
	require.True(t, ok)
	loadAfter := loadRawAfter.(*attrconcurrency.InFlightLoad)
	assert.Equal(t, int64(0), loadAfter.Requests)
	assert.Equal(t, int64(0), loadAfter.Tokens)
}
