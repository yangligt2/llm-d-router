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

package runner

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	attrmodels "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/models"
	localsyncer "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/cross_plugin/local"
	srckvevents "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/kvevents"
	runserver "github.com/llm-d/llm-d-router/pkg/epp/server"
)

func TestConfigManagerReload_DataLayerPollingCrossReplicaAndKVEvents(t *testing.T) {
	const localSyncerType = "reload-test-local-syncer"
	fwkplugin.Register(localSyncerType, fwkplugin.StabilityBeta, localsyncer.LocalSyncerFactory)
	t.Cleanup(func() {
		delete(fwkplugin.Registry, localSyncerType)
		delete(fwkplugin.RegistryMetadata, localSyncerType)
	})

	var metricsScrapes atomic.Int64
	var modelsScrapes atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/metrics":
			metricsScrapes.Add(1)
			_, _ = fmt.Fprint(w, "# HELP vllm:num_requests_waiting Waiting\n# TYPE vllm:num_requests_waiting gauge\nvllm:num_requests_waiting 2\n")
		case "/v1/models":
			modelsScrapes.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"object":"list","data":[{"id":"food-model","object":"model","created":1,"owned_by":"vllm"}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)

	opts := runserver.NewOptions()
	opts.PoolName = "dl-reload-pool"
	opts.AllowExperimentalPlugins = true
	opts.WatchConfigFile = true
	opts.RefreshMetricsInterval = 50 * time.Millisecond
	opts.ConfigText = `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - name: metrics-src
    type: metrics-data-source
  - name: core-ext
    type: core-metrics-extractor
  - type: queue-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
dataLayer:
  sources:
    - pluginRef: metrics-src
      extractors:
        - pluginRef: core-ext
`
	r, ds := bootReloadTestRunner(t, opts)
	require.NoError(t, r.dlRuntime.Start(r.servingCtx, nil))

	epID := types.NamespacedName{Namespace: "default", Name: "pod-1"}
	ds.EndpointUpsert(t.Context(), &fwkdl.EndpointMetadata{
		ID:          epID,
		Address:     host,
		Port:        port,
		MetricsHost: net.JoinHostPort(host, port),
		Labels:      map[string]string{"app": "vllm"},
	})

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, metricsScrapes.Load(), int64(1))
	}, 2*time.Second, 20*time.Millisecond)
	assert.Zero(t, modelsScrapes.Load())

	// Generation 2: add models-data-source + models-data-extractor, kv-events-source + inflight-load-producer, and crossReplica syncer.
	gen2YAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - name: metrics-src
    type: metrics-data-source
  - name: core-ext
    type: core-metrics-extractor
  - name: models-src
    type: models-data-source
  - name: models-ext
    type: models-data-extractor
  - name: kv-src
    type: kv-events-source
    parameters:
      podDiscoveryConfig:
        socketPort: 5557
        podLabelSelector: app=vllm
  - type: token-producer
    parameters:
      backend: vllm
      modelName: food-model
  - name: inflight
    type: inflight-load-producer
    parameters:
      kvEventsSourceRef: kv-src
  - name: syncer
    type: reload-test-local-syncer
  - type: queue-scorer
  - name: arscorer
    type: active-request-scorer
    parameters:
      inFlightLoadProducerName: inflight
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
      - pluginRef: arscorer
dataLayer:
  crossReplica:
    syncerPluginRef: syncer
    syncInterval: 50ms
  sources:
    - pluginRef: metrics-src
      extractors:
        - pluginRef: core-ext
    - pluginRef: models-src
      extractors:
        - pluginRef: models-ext
`)
	require.NoError(t, r.configMgr.Reload(t.Context(), gen2YAML))
	assert.Equal(t, uint64(2), r.runtimeState.Current().Generation)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, modelsScrapes.Load(), int64(1))
		pods := ds.PodList(func(fwkdl.Endpoint) bool { return true })
		if assert.Len(c, pods, 1) {
			_, ok := pods[0].GetAttributes().Get(attrmodels.ModelsAttributeKey)
			assert.True(c, ok)
		}
	}, 2*time.Second, 25*time.Millisecond)

	kvSrc1, ok := r.runtimeState.Current().Handle.Plugin("kv-src").(*srckvevents.Source)
	require.True(t, ok)

	// Generation 3: reuse kv-src, retain inflight-load-producer, and add precise-prefix-cache-producer bound to the same live kv-src!
	gen3YAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - name: metrics-src
    type: metrics-data-source
  - name: core-ext
    type: core-metrics-extractor
  - name: kv-src
    type: kv-events-source
    parameters:
      podDiscoveryConfig:
        socketPort: 5557
        podLabelSelector: app=vllm
  - type: token-producer
    parameters:
      backend: vllm
      modelName: food-model
  - name: inflight
    type: inflight-load-producer
    parameters:
      kvEventsSourceRef: kv-src
  - name: precise
    type: precise-prefix-cache-producer
    parameters:
      kvEventsSourceRef: kv-src
  - type: queue-scorer
  - name: arscorer
    type: active-request-scorer
    parameters:
      inFlightLoadProducerName: inflight
  - name: pscorer
    type: prefix-cache-scorer
    parameters:
      prefixMatchInfoProducerName: precise
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
      - pluginRef: arscorer
      - pluginRef: pscorer
dataLayer:
  sources:
    - pluginRef: metrics-src
      extractors:
        - pluginRef: core-ext
`)
	require.NoError(t, r.configMgr.Reload(t.Context(), gen3YAML))
	assert.Equal(t, uint64(3), r.runtimeState.Current().Generation)

	kvSrc2, ok := r.runtimeState.Current().Handle.Plugin("kv-src").(*srckvevents.Source)
	require.True(t, ok)
	assert.Same(t, kvSrc1, kvSrc2)

	dump, err := kvSrc2.DumpState()
	require.NoError(t, err)
	assert.Contains(t, string(dump), "inflight/inflight-load-producer")
	assert.Contains(t, string(dump), "precise/precise-prefix-cache-producer")
}

func TestPeerDiscoveryController_StageAbortAndCommitLifecycle(t *testing.T) {
	mgr := &addOnlyManager{}
	ctrl := newPeerDiscoveryController(t.Context(), mgr)

	disc1 := newStubPeerDiscovery()
	disc2 := newStubPeerDiscovery()
	syncer1 := &peerConsumingSyncer{}
	syncer2 := &peerConsumingSyncer{}

	// Stage 1: abort candidate before commit leaves controller empty.
	stagedAbort, err := ctrl.stage(t.Context(), disc1, time.Second)
	require.NoError(t, err)
	<-disc1.started
	stagedAbort.abort()
	assert.Nil(t, ctrl.activeDisc)

	// Stage 2: commit disc1 wires peer store into syncer1.
	disc1b := newStubPeerDiscovery()
	staged1, err := ctrl.stage(t.Context(), disc1b, time.Second)
	require.NoError(t, err)
	<-disc1b.started
	staged1.commit(syncer1)
	require.NotNil(t, syncer1.source)

	disc1b.mu.Lock()
	notifier1 := disc1b.notifier
	disc1b.mu.Unlock()
	notifier1.Upsert(&fwkdl.PeerMetadata{
		ID:      types.NamespacedName{Namespace: "default", Name: "epp-peer-1"},
		Address: "10.0.0.11",
		Port:    "9009",
	})
	require.Len(t, syncer1.source.Peers(), 1)

	// Stage 3: reuse disc1b wires existing store to replacement syncer2.
	stagedReuse, err := ctrl.stage(t.Context(), disc1b, time.Second)
	require.NoError(t, err)
	stagedReuse.commit(syncer2)
	require.NotNil(t, syncer2.source)
	require.Len(t, syncer2.source.Peers(), 1)

	// Stage 4: replace disc1b -> disc2 stops disc1b and activates disc2's store.
	staged2, err := ctrl.stage(t.Context(), disc2, time.Second)
	require.NoError(t, err)
	<-disc2.started
	staged2.commit(syncer2)
	assert.Empty(t, syncer2.source.Peers())

	// Stage 5: disable peer discovery (disc2 -> nil).
	stagedDisable, err := ctrl.stage(t.Context(), nil, time.Second)
	require.NoError(t, err)
	stagedDisable.commit(nil)
	assert.Nil(t, ctrl.activeDisc)
}
