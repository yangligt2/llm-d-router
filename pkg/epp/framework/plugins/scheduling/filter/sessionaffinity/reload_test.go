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
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/filter/sessionaffinity"
)

func registerSessionAffinityFiltersForTest(t *testing.T) {
	t.Helper()
	plugin.Register(sessionaffinity.SessionAffinityType, plugin.StabilityStable, sessionaffinity.Factory)
	plugin.Register(sessionaffinity.MultiClusterFilterType, plugin.StabilityStable, sessionaffinity.MultiClusterFactory)
	t.Cleanup(func() {
		delete(plugin.Registry, sessionaffinity.SessionAffinityType)
		delete(plugin.RegistryMetadata, sessionaffinity.SessionAffinityType)
		delete(plugin.Registry, sessionaffinity.MultiClusterFilterType)
		delete(plugin.RegistryMetadata, sessionaffinity.MultiClusterFilterType)
	})
}

func testFilterEndpoint(name string) scheduling.Endpoint {
	return scheduling.NewEndpoint(
		&fwkdl.EndpointMetadata{ID: k8stypes.NamespacedName{Namespace: "default", Name: name}},
		&fwkdl.Metrics{},
		nil,
	)
}

func TestSessionAffinityFilterReloadValidation(t *testing.T) {
	ctx := t.Context()
	handle := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	raw, err := sessionaffinity.Factory("aff", plugin.StrictDecoder(json.RawMessage(`{"strategy":"session_id"}`)), handle)
	require.NoError(t, err)
	f := raw.(*sessionaffinity.SessionAffinity)

	cases := []struct {
		name   string
		params string
	}{
		{name: "unknown_field", params: `{"unknown":true}`},
		{name: "invalid_strategy", params: `{"strategy":"bogus"}`},
		{name: "undefined_profile", params: `{"strategy":"session_id","profileName":"missing"}`},
		{name: "negative_ttl", params: `{"strategy":"session_id","sessionIdConfig":{"evictionTtlSeconds":-1}}`},
		{name: "ambiguous_source", params: `{"strategy":"session_id","sessionIdConfig":{"sources":[{"header":"h","attribute":"a"}]}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			next, commit, reloadErr := f.Reload(plugin.StrictDecoder(json.RawMessage(tc.params)), handle)
			require.Error(t, reloadErr)
			assert.Nil(t, next)
			assert.Nil(t, commit)
		})
	}
}

func TestSessionAffinityFilterReloadTransitionsViaStagePool(t *testing.T) {
	ctx := t.Context()
	registerSessionAffinityFiltersForTest(t)

	podA := testFilterEndpoint("pod-a")
	podB := testFilterEndpoint("pod-b")
	candidates := []scheduling.Endpoint{podA, podB}
	schedResultPodB := &scheduling.SchedulingResult{
		PrimaryProfileName: "decode",
		ProfileResults: map[string]*scheduling.ProfileRunResult{
			"decode":  {TargetEndpoints: []scheduling.Endpoint{podB}},
			"prefill": {TargetEndpoints: []scheduling.Endpoint{podA}},
		},
	}

	// Gen 1: encoded_endpoint_header -> Gen 2: session_id (decode profile).
	h1 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool1 := loader.NewStagePool(ctx, 1, nil, nil)
	raw1, err := pool1.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"encoded_endpoint_header"}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()
	f1 := raw1.(*sessionaffinity.SessionAffinity)

	resp := &fwkrh.Response{RequestID: "r1", Headers: map[string]string{}}
	f1.ResponseHeader(ctx, nil, resp, podA.GetMetadata())
	assert.Equal(t, base64.StdEncoding.EncodeToString([]byte("default/pod-a")), resp.Headers["x-session-token"])

	h2 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool2 := loader.NewStagePool(ctx, 2, gen1, nil)
	raw2, err := pool2.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"session_id","profileName":"decode","sessionIdConfig":{"sources":[{"header":"x-sid-1"}]}}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	assert.Equal(t, []string{"aff"}, diff2.Reloaded)
	loader.ReleaseManagedPlugins(gen1)

	f2 := raw2.(*sessionaffinity.SessionAffinity)
	require.NoError(t, f2.PreRequest(ctx, &scheduling.InferenceRequest{
		RequestID: "bind-1",
		Headers:   map[string]string{"x-sid-1": "s-42"},
	}, schedResultPodB))

	// Gen 3: session_id -> session_id with same profileName preserves binding across source update.
	h3 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool3 := loader.NewStagePool(ctx, 3, gen2, nil)
	raw3, err := pool3.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"session_id","profileName":"decode","sessionIdConfig":{"sources":[{"header":"x-sid-2"},{"attribute":"agent-identity"}]}}`), h3)
	require.NoError(t, err)
	gen3, _ := pool3.Commit()
	loader.ReleaseManagedPlugins(gen2)

	f3 := raw3.(*sessionaffinity.SessionAffinity)
	assert.Contains(t, f3.Consumes().Optional, plugin.NewDataKey("agent-identity", ""))
	kept := f3.Filter(ctx, &scheduling.InferenceRequest{
		RequestID: "lookup-3",
		Headers:   map[string]string{"x-sid-2": "s-42"},
	}, candidates)
	require.Len(t, kept, 1)
	assert.Equal(t, podB, kept[0])

	// Gen 4: session_id -> session_id with changed profileName ("prefill") starts fresh binding store.
	h4 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool4 := loader.NewStagePool(ctx, 4, gen3, nil)
	raw4, err := pool4.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"session_id","profileName":"prefill","sessionIdConfig":{"sources":[{"header":"x-sid-2"}]}}`), h4)
	require.NoError(t, err)
	gen4, _ := pool4.Commit()
	loader.ReleaseManagedPlugins(gen3)

	f4 := raw4.(*sessionaffinity.SessionAffinity)
	keptAfterProfileChange := f4.Filter(ctx, &scheduling.InferenceRequest{
		RequestID: "lookup-4",
		Headers:   map[string]string{"x-sid-2": "s-42"},
	}, candidates)
	assert.Len(t, keptAfterProfileChange, 2, "profile change must not carry decode bindings into prefill")

	// Gen 5: session_id -> encoded_endpoint_header returns stateless header strategy.
	h5 := plugin.NewEppHandle(ctx, nil, plugin.WithSchedulingProfileNames(sets.New("decode", "prefill")))
	pool5 := loader.NewStagePool(ctx, 5, gen4, nil)
	raw5, err := pool5.Resolve("aff", sessionaffinity.SessionAffinityType, json.RawMessage(`{"strategy":"encoded_endpoint_header","encodedEndpointHeaderConfig":{"header":"x-custom-tok"}}`), h5)
	require.NoError(t, err)
	gen5, _ := pool5.Commit()
	t.Cleanup(func() { loader.ReleaseManagedPlugins(gen5) })
	loader.ReleaseManagedPlugins(gen4)

	f5 := raw5.(*sessionaffinity.SessionAffinity)
	assert.Empty(t, f5.Consumes().Optional)
	tokB := base64.StdEncoding.EncodeToString([]byte("default/pod-b"))
	kept5 := f5.Filter(ctx, &scheduling.InferenceRequest{
		RequestID: "lookup-5",
		Headers:   map[string]string{"x-custom-tok": tokB},
	}, candidates)
	require.Len(t, kept5, 1)
	assert.Equal(t, podB, kept5[0])
}

func TestMultiClusterSessionAffinityFilterReloadPreservesTypeAndBindings(t *testing.T) {
	ctx := t.Context()
	registerSessionAffinityFiltersForTest(t)

	podA := testFilterEndpoint("pod-a")
	podB := testFilterEndpoint("pod-b")
	candidates := []scheduling.Endpoint{podA, podB}

	h1 := plugin.NewEppHandle(ctx, nil)
	pool1 := loader.NewStagePool(ctx, 1, nil, nil)
	raw1, err := pool1.Resolve("mc-aff", sessionaffinity.MultiClusterFilterType, json.RawMessage(`{"strategy":"session_id","sessionIdConfig":{"evictionTtlSeconds":300,"evictionSweepSeconds":10}}`), h1)
	require.NoError(t, err)
	gen1, _ := pool1.Commit()

	mc1, ok := raw1.(*sessionaffinity.MultiClusterFilter)
	require.True(t, ok)
	assert.Equal(t, sessionaffinity.MultiClusterFilterType, mc1.TypedName().Type)
	assert.Equal(t, "mc-aff", mc1.TypedName().Name)

	require.NoError(t, mc1.PreRequest(ctx, &scheduling.InferenceRequest{
		RequestID: "mc-bind",
		Headers:   map[string]string{"x-session-id": "sess-mc"},
	}, &scheduling.SchedulingResult{
		PrimaryProfileName: "default",
		ProfileResults: map[string]*scheduling.ProfileRunResult{
			"default": {TargetEndpoints: []scheduling.Endpoint{podB}},
		},
	}))

	h2 := plugin.NewEppHandle(ctx, nil)
	pool2 := loader.NewStagePool(ctx, 2, gen1, nil)
	raw2, err := pool2.Resolve("mc-aff", sessionaffinity.MultiClusterFilterType, json.RawMessage(`{"strategy":"session_id","sessionIdConfig":{"evictionTtlSeconds":600,"evictionSweepSeconds":5}}`), h2)
	require.NoError(t, err)
	gen2, diff2 := pool2.Commit()
	t.Cleanup(func() { loader.ReleaseManagedPlugins(gen2) })
	loader.ReleaseManagedPlugins(gen1)

	assert.Equal(t, []string{"mc-aff"}, diff2.Reloaded)
	mc2, ok := raw2.(*sessionaffinity.MultiClusterFilter)
	require.True(t, ok, "Reload on MultiClusterFilter must return *MultiClusterFilter")
	assert.Equal(t, sessionaffinity.MultiClusterFilterType, mc2.TypedName().Type)
	assert.Equal(t, "mc-aff", mc2.TypedName().Name)

	kept := mc2.Filter(ctx, &scheduling.InferenceRequest{
		RequestID: "mc-lookup",
		Headers:   map[string]string{"x-session-id": "sess-mc"},
	}, candidates)
	require.Len(t, kept, 1)
	assert.Equal(t, podB, kept[0])

	// Concurrent Filter + PreRequest across mc1 and mc2 under -race.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 50 {
			req := &scheduling.InferenceRequest{
				RequestID: "mc1-" + strconv.Itoa(i),
				Headers:   map[string]string{"x-session-id": "s-" + strconv.Itoa(i%5)},
			}
			_ = mc1.Filter(ctx, req, candidates)
			_ = mc1.PreRequest(ctx, req, &scheduling.SchedulingResult{
				PrimaryProfileName: "default",
				ProfileResults:     map[string]*scheduling.ProfileRunResult{"default": {TargetEndpoints: []scheduling.Endpoint{podA}}},
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 50 {
			req := &scheduling.InferenceRequest{
				RequestID: "mc2-" + strconv.Itoa(i),
				Headers:   map[string]string{"x-session-id": "s-" + strconv.Itoa(i%5)},
			}
			_ = mc2.Filter(ctx, req, candidates)
			_ = mc2.PreRequest(ctx, req, &scheduling.SchedulingResult{
				PrimaryProfileName: "default",
				ProfileResults:     map[string]*scheduling.ProfileRunResult{"default": {TargetEndpoints: []scheduling.Endpoint{podB}}},
			})
		}
	}()
	wg.Wait()
}
