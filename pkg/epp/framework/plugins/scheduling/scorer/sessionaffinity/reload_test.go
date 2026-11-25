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

package sessionaffinity_test

import (
	"encoding/base64"
	"encoding/json"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/scorer/sessionaffinity"
)

func registerSessionAffinityScorerForTest(t *testing.T) {
	t.Helper()
	plugin.Register(sessionaffinity.SessionAffinityType, plugin.StabilityStable, sessionaffinity.Factory)
	t.Cleanup(func() {
		delete(plugin.Registry, sessionaffinity.SessionAffinityType)
		delete(plugin.RegistryMetadata, sessionaffinity.SessionAffinityType)
	})
}

func testScorerEndpoint(name string) scheduling.Endpoint {
	return scheduling.NewEndpoint(
		&fwkdl.EndpointMetadata{ID: k8stypes.NamespacedName{Namespace: "default", Name: name}},
		&fwkdl.Metrics{},
		nil,
	)
}

func TestSessionAffinityScorerReloadValidation(t *testing.T) {
	ctx := t.Context()
	handle := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	raw, err := sessionaffinity.Factory("aff", plugin.StrictDecoder(json.RawMessage(`{"strategy":"session_id"}`)), handle)
	require.NoError(t, err)
	s := raw.(*sessionaffinity.SessionAffinity)

	cases := []struct {
		name   string
		params string
	}{
		{name: "unknown_field", params: `{"unknown":true}`},
		{name: "invalid_strategy", params: `{"strategy":"bogus"}`},
		{name: "undefined_profile", params: `{"strategy":"session_id","profileName":"missing"}`},
		{name: "negative_sweep", params: `{"strategy":"session_id","sessionIdConfig":{"evictionSweepSeconds":-1}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			next, commit, reloadErr := s.Reload(plugin.StrictDecoder(json.RawMessage(tc.params)), handle)
			require.Error(t, reloadErr)
			assert.Nil(t, next)
			assert.Nil(t, commit)
		})
	}
}

func TestSessionAffinityScorerReloadTransitionsAndRace(t *testing.T) {
	ctx := t.Context()
	registerSessionAffinityScorerForTest(t)

	podA := testScorerEndpoint("pod-a")
	podB := testScorerEndpoint("pod-b")
	candidates := []scheduling.Endpoint{podA, podB}
	schedResultPodB := &scheduling.SchedulingResult{
		PrimaryProfileName: "decode",
		ProfileResults: map[string]*scheduling.ProfileRunResult{
			"decode": {TargetEndpoints: []scheduling.Endpoint{podB}},
		},
	}

	// Gen 1: encoded_endpoint_header -> Gen 2: session_id.
	h1 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool1 := loader.NewStagePool(ctx, 1, nil, nil)
	_, err := pool1.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"encoded_endpoint_header"}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()

	h2 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool2 := loader.NewStagePool(ctx, 2, gen1, nil)
	raw2, err := pool2.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"session_id","profileName":"decode","sessionIdConfig":{"sources":[{"header":"x-sid-1"}]}}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	assert.Equal(t, []string{"aff"}, diff2.Reloaded)
	loader.ReleaseManagedPlugins(gen1)

	s2 := raw2.(*sessionaffinity.SessionAffinity)
	require.NoError(t, s2.PreRequest(ctx, &scheduling.InferenceRequest{
		RequestID: "bind-1",
		Headers:   map[string]string{"x-sid-1": "sess-99"},
	}, schedResultPodB))

	// Gen 3: session_id -> session_id with same profileName preserves binding.
	h3 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool3 := loader.NewStagePool(ctx, 3, gen2, nil)
	raw3, err := pool3.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"session_id","profileName":"decode","sessionIdConfig":{"sources":[{"header":"x-sid-2"}]}}`), h3)
	require.NoError(t, err)
	gen3, _ := pool3.Commit()

	s3 := raw3.(*sessionaffinity.SessionAffinity)
	scores := s3.Score(ctx, &scheduling.InferenceRequest{
		RequestID: "score-3",
		Headers:   map[string]string{"x-sid-2": "sess-99"},
	}, candidates)
	assert.Equal(t, 0.0, scores[podA])
	assert.Equal(t, 1.0, scores[podB])

	// Concurrent Score + PreRequest across s2 and s3 under -race.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 50 {
			req := &scheduling.InferenceRequest{
				RequestID: "g2-" + strconv.Itoa(i),
				Headers:   map[string]string{"x-sid-1": "s-" + strconv.Itoa(i%5)},
			}
			_ = s2.Score(ctx, req, candidates)
			_ = s2.PreRequest(ctx, req, schedResultPodB)
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 50 {
			req := &scheduling.InferenceRequest{
				RequestID: "g3-" + strconv.Itoa(i),
				Headers:   map[string]string{"x-sid-2": "s-" + strconv.Itoa(i%5)},
			}
			_ = s3.Score(ctx, req, candidates)
			_ = s3.PreRequest(ctx, req, schedResultPodB)
		}
	}()
	wg.Wait()
	loader.ReleaseManagedPlugins(gen2)

	// Gen 4: session_id -> profileName change ("prefill") clears bindings.
	h4 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool4 := loader.NewStagePool(ctx, 4, gen3, nil)
	raw4, err := pool4.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"session_id","profileName":"prefill","sessionIdConfig":{"sources":[{"header":"x-sid-2"}]}}`), h4)
	require.NoError(t, err)
	gen4, _ := pool4.Commit()
	loader.ReleaseManagedPlugins(gen3)

	s4 := raw4.(*sessionaffinity.SessionAffinity)
	scoresAfterProfile := s4.Score(ctx, &scheduling.InferenceRequest{
		RequestID: "score-4",
		Headers:   map[string]string{"x-sid-2": "sess-99"},
	}, candidates)
	assert.Equal(t, 0.0, scoresAfterProfile[podA])
	assert.Equal(t, 0.0, scoresAfterProfile[podB])

	// Gen 5: session_id -> encoded_endpoint_header.
	h5 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool5 := loader.NewStagePool(ctx, 5, gen4, nil)
	raw5, err := pool5.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"encoded_endpoint_header","encodedEndpointHeaderConfig":{"header":"x-tok"}}`), h5)
	require.NoError(t, err)
	gen5, _ := pool5.Commit()
	t.Cleanup(func() { loader.ReleaseManagedPlugins(gen5) })
	loader.ReleaseManagedPlugins(gen4)

	s5 := raw5.(*sessionaffinity.SessionAffinity)
	tokA := base64.StdEncoding.EncodeToString([]byte("default/pod-a"))
	scores5 := s5.Score(ctx, &scheduling.InferenceRequest{
		RequestID: "score-5",
		Headers:   map[string]string{"x-tok": tokA},
	}, candidates)
	assert.Equal(t, 1.0, scores5[podA])
	assert.Equal(t, 0.0, scores5[podB])
}
