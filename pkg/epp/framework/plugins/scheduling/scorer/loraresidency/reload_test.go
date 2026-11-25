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

package loraresidency

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/loraresidency/lorascore/residency"
)

func TestLoraResidencyReload_PreservesResidencyAndInFlightRequests(t *testing.T) {
	handle := fwkplugin.NewEppHandle(t.Context(), nil)
	raw1, err := Factory("lora", json.NewDecoder(strings.NewReader(
		`{"baseModels":["llama-3"],"maxCpuLoras":4,"demandHalfLife":"30s"}`)), handle)
	require.NoError(t, err)
	s1 := raw1.(*Plugin)
	now := time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)
	s1.now = func() time.Time { return now }

	epMeta := &fwkdl.EndpointMetadata{ID: types.NamespacedName{Namespace: "default", Name: "pod-1"}}
	dlEp := fwkdl.NewEndpoint(epMeta, &fwkdl.Metrics{MaxActiveModels: 2, UpdateTime: now})
	ep := fwksched.NewEndpoint(epMeta, dlEp.GetMetrics(), dlEp.GetAttributes())
	require.NoError(t, s1.Extract(t.Context(), fwkdl.EndpointEvent{Type: fwkdl.EventAddOrUpdate, Endpoint: dlEp}))
	_ = s1.Score(t.Context(), &fwksched.InferenceRequest{TargetModel: "adapter-a"}, []fwksched.Endpoint{ep})

	// Route an in-flight request on Gen 1 before reload.
	req := &fwksched.InferenceRequest{RequestID: "req-inflight", TargetModel: "adapter-a"}
	schedRes := &fwksched.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults: map[string]*fwksched.ProfileRunResult{
			"default": {TargetEndpoints: []fwksched.Endpoint{ep}},
		},
	}
	require.NoError(t, s1.PreRequest(t.Context(), req, schedRes))

	// Invalid reload leaves Gen 1 state untouched.
	_, _, err = s1.Reload(json.NewDecoder(strings.NewReader(`{"baseModels":[]}`)), handle)
	require.Error(t, err)

	// Reload updating baseModels, weights, maxCpuLoras, and demandHalfLife shares stateCore.
	raw2, commitFn, err := s1.Reload(json.NewDecoder(strings.NewReader(
		`{"baseModels":["llama-3","llama-3-chat"],"maxCpuLoras":6,"demandHalfLife":"2m","loadCost":0.8}`)), handle)
	require.NoError(t, err)
	require.NotNil(t, commitFn)
	s2 := raw2.(*Plugin)
	assert.Same(t, s1.stateCore, s2.stateCore)
	assert.True(t, s2.isBase("llama-3-chat"))
	assert.False(t, s1.isBase("llama-3-chat"))

	now = now.Add(30 * time.Second)
	commitFn()

	// Complete the Gen 1 in-flight stream; adapter-a becomes GPU-resident on shared stateCore.
	s1.ResponseBody(context.Background(), req, &fwkrh.Response{
		StartOfStream:    true,
		EndOfStream:      true,
		TerminationCause: fwkrh.TerminationCauseNatural,
	}, epMeta)

	s2.mu.Lock()
	assert.Empty(t, s2.requests)
	adm := s2.pods["default/pod-1"].Admit("adapter-a")
	s2.mu.Unlock()
	assert.Equal(t, residency.GPU, adm.Tier)
	assert.Greater(t, s2.demand.Shares([]string{"adapter-a"}, now)["adapter-a"], 0.0)
}
