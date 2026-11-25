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

package metrics

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	sourcehttp "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/http"
)

type reloadFamilyExtractor struct {
	name     string
	families []string
	mu       sync.Mutex
	seen     []string
}

func (e *reloadFamilyExtractor) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: e.name, Name: e.name}
}

func (e *reloadFamilyExtractor) MetricFamilies() []string { return e.families }

func (e *reloadFamilyExtractor) Extract(_ context.Context, in fwkdl.PollInput[PrometheusMetricMap]) error {
	keys := make([]string, 0, len(in.Payload))
	for k := range in.Payload {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	e.mu.Lock()
	e.seen = keys
	e.mu.Unlock()
	return nil
}

func (e *reloadFamilyExtractor) lastSeen() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.seen)
}

type opaqueExtractor struct {
	name string
	mu   sync.Mutex
	seen []string
}

func (e *opaqueExtractor) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: e.name, Name: e.name}
}

func (e *opaqueExtractor) Extract(_ context.Context, in fwkdl.PollInput[PrometheusMetricMap]) error {
	keys := make([]string, 0, len(in.Payload))
	for k := range in.Payload {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	e.mu.Lock()
	e.seen = keys
	e.mu.Unlock()
	return nil
}

func (e *opaqueExtractor) lastSeen() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.seen)
}

type wrongPayloadExtractor struct{}

func (wrongPayloadExtractor) TypedName() fwkplugin.TypedName {
	return fwkplugin.TypedName{Type: "wrong", Name: "wrong"}
}

func TestMetricsDataSource_SetExtractorsRecomputesFamilyFilterAndConcurrency(t *testing.T) {
	const payload = `# HELP vllm_running_requests Running requests
# TYPE vllm_running_requests gauge
vllm_running_requests 3
# HELP vllm_waiting_requests Waiting requests
# TYPE vllm_waiting_requests gauge
vllm_waiting_requests 7
# HELP vllm_unlisted_metric Other metric
# TYPE vllm_unlisted_metric gauge
vllm_unlisted_metric 42
`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, payload)
	}))
	t.Cleanup(srv.Close)

	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)

	ep := fwkdl.NewEndpoint(&fwkdl.EndpointMetadata{
		ID:          types.NamespacedName{Namespace: "default", Name: "pod-1"},
		Address:     host,
		Port:        port,
		MetricsHost: net.JoinHostPort(host, port),
	}, nil)

	ds, err := NewHTTPMetricsDataSource("http", "/metrics", "metrics-src")
	require.NoError(t, err)

	extRunning := &reloadFamilyExtractor{name: "ext-running", families: []string{"vllm_running_requests"}}
	extWaiting := &reloadFamilyExtractor{name: "ext-waiting", families: []string{"vllm_waiting_requests"}}
	extOpaque := &opaqueExtractor{name: "ext-opaque"}

	require.NoError(t, ds.ValidateExtractor(extRunning))
	require.ErrorIs(t, ds.ValidateExtractor(wrongPayloadExtractor{}), sourcehttp.ErrExtractorTypeMismatch)

	// Step 1: bind single FamilyReader extractor; only its declared family is parsed.
	require.NoError(t, ds.SetExtractors([]fwkplugin.Plugin{extRunning}))
	require.NoError(t, ds.Dispatch(t.Context(), ep))
	assert.Equal(t, []string{"vllm_running_requests"}, extRunning.lastSeen())

	// Step 2: add opaque extractor; parser widens to full scrape payload.
	require.NoError(t, ds.SetExtractors([]fwkplugin.Plugin{extRunning, extOpaque}))
	require.NoError(t, ds.Dispatch(t.Context(), ep))
	assert.Equal(t, []string{"vllm_running_requests", "vllm_unlisted_metric", "vllm_waiting_requests"}, extOpaque.lastSeen())

	// Step 3: reject invalid extractor set without mutating bound extractors.
	err = ds.SetExtractors([]fwkplugin.Plugin{extWaiting, wrongPayloadExtractor{}})
	require.ErrorIs(t, err, sourcehttp.ErrExtractorTypeMismatch)

	// Step 4: replace with two FamilyReader extractors; filter narrows again without unlisted family.
	require.NoError(t, ds.SetExtractors([]fwkplugin.Plugin{extRunning, extWaiting}))
	require.NoError(t, ds.Dispatch(t.Context(), ep))
	assert.Equal(t, []string{"vllm_running_requests", "vllm_waiting_requests"}, extRunning.lastSeen())
	assert.Equal(t, []string{"vllm_running_requests", "vllm_waiting_requests"}, extWaiting.lastSeen())

	// Step 5: concurrent Dispatch and SetExtractors race stress.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 30 {
			_ = ds.Dispatch(t.Context(), ep)
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 30 {
			if i%2 == 0 {
				_ = ds.SetExtractors([]fwkplugin.Plugin{extRunning})
			} else {
				_ = ds.SetExtractors([]fwkplugin.Plugin{extRunning, extWaiting})
			}
		}
	}()
	wg.Wait()
}
