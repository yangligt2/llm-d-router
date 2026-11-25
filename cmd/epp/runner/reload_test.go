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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	pb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	v1 "sigs.k8s.io/gateway-api-inference-extension/api/v1"

	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/datastore"
	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts"
	fcregistry "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/registry"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/parsers/openai"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker/maxscore"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/scheduling/picker/random"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"
	runserver "github.com/llm-d/llm-d-router/pkg/epp/server"
	fwknet "github.com/llm-d/llm-d-router/test/framework/net"
)

type unreadyReloadTestPlugin struct {
	typedName fwkplugin.TypedName
	ctx       context.Context
	closed    atomic.Bool
}

func (p *unreadyReloadTestPlugin) TypedName() fwkplugin.TypedName { return p.typedName }

func (p *unreadyReloadTestPlugin) CheckReady() error {
	return errors.New("warming cache")
}

func (p *unreadyReloadTestPlugin) Close() error {
	p.closed.Store(true)
	return nil
}

type closeableReloadTestPlugin struct {
	typedName fwkplugin.TypedName
	ctx       context.Context
	closed    atomic.Bool
}

func (p *closeableReloadTestPlugin) TypedName() fwkplugin.TypedName { return p.typedName }

func (p *closeableReloadTestPlugin) Close() error {
	p.closed.Store(true)
	return nil
}

func bootReloadTestRunner(t *testing.T, opts *runserver.Options) (*Runner, datastore.Datastore) {
	t.Helper()
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	r := NewRunner()
	r.servingCtx = ctx
	r.cancelServing = cancel

	rawConfig, err := r.parseConfigurationPhaseOne(ctx, opts)
	require.NoError(t, err)

	ds := datastore.NewDatastore(ctx, r.setupMetricsCollection(opts))
	eppConfig, err := r.parseConfigurationPhaseTwo(ctx, rawConfig, ds, opts.RefreshMetricsInterval)
	require.NoError(t, err)
	require.NoError(t, r.dlRuntime.Configure(eppConfig.DataConfig, setupLog))
	r.seedInitialDataLayerOwnerTokens(eppConfig.DataConfig)

	metrics.RegisterWithOptions(metricsRegisterOptions(rawConfig))

	scheduler := scheduling.NewSchedulerWithConfig(r.schedulerConfig)
	endpointCandidates := contracts.EndpointCandidates(requestcontrol.NewDatastoreEndpointCandidates(ds))
	r.resolvedPoolName = opts.PoolName
	r.bandControlPlane = fcregistry.NewDynamicPriorityBandControlPlane()
	endpointCandidates, admissionController, _, requestEvictor := r.initAdmissionControl(ctx, opts, eppConfig, endpointCandidates)
	r.endpointCandidates = endpointCandidates
	r.activeAdmissionController = admissionController
	r.activeRequestEvictor = requestEvictor

	director := requestcontrol.NewDirectorWithConfig(ds, scheduler, admissionController, endpointCandidates, r.requestControlConfig, opts.PoolName)
	r.initRuntimeState(ctx, opts, ds, "default", opts.PoolName, director, scheduler, nil)
	return r, ds
}

func gatherMetricValue(t *testing.T, metricName string, labels map[string]string) (float64, bool) {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		if fam.GetName() != metricName {
			continue
		}
		for _, m := range fam.GetMetric() {
			matched := true
			for k, wantV := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == wantV {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			if m.GetGauge() != nil {
				return m.GetGauge().GetValue(), true
			}
			if m.GetCounter() != nil {
				return m.GetCounter().GetValue(), true
			}
		}
	}
	return 0, false
}

func countMetricSeries(t *testing.T, metricName string) int {
	t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		if fam.GetName() == metricName {
			return len(fam.GetMetric())
		}
	}
	return 0
}

func TestConfigManagerReload_OnlineMutationsReuseAndRetire(t *testing.T) {
	const closeableType = "reload-test-closeable"
	var constructedCloseable *closeableReloadTestPlugin
	fwkplugin.Register(closeableType, fwkplugin.StabilityBeta, func(name string, _ *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
		p := &closeableReloadTestPlugin{
			typedName: fwkplugin.TypedName{Type: closeableType, Name: name},
			ctx:       handle.Context(),
		}
		constructedCloseable = p
		return p, nil
	})
	t.Cleanup(func() {
		delete(fwkplugin.Registry, closeableType)
		delete(fwkplugin.RegistryMetadata, closeableType)
	})

	opts := runserver.NewOptions()
	opts.PoolName = "reload-pool"
	opts.WatchConfigFile = true

	// Boot from empty/default configuration (Generation 1).
	r, _ := bootReloadTestRunner(t, opts)
	snap1 := r.runtimeState.Current()
	require.NotNil(t, snap1)
	assert.Equal(t, uint64(1), snap1.Generation)
	assert.Same(t, r.servingCtx, r.PluginHandle.Context())

	genVal, ok := gatherMetricValue(t, "llm_d_epp_config_active_generation", nil)
	require.True(t, ok)
	assert.InDelta(t, 1.0, genVal, 1e-9)
	syncVal, ok := gatherMetricValue(t, "llm_d_epp_config_in_sync", nil)
	require.True(t, ok)
	assert.InDelta(t, 1.0, syncVal, 1e-9)

	origOpenAIParser := r.PluginHandle.Plugin(openai.OpenAIParserType)
	require.NotNil(t, origOpenAIParser)
	origDetector := r.PluginHandle.Plugin("utilization-detector")
	require.NotNil(t, origDetector)

	// Generation 2: customize scorer weights, switch to explicit random-picker,
	// add closeable plugin, update saturationDetector threshold, and toggle requestHandler booleans.
	gen2YAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: queue-scorer
  - type: kv-cache-utilization-scorer
  - type: prefix-cache-scorer
  - type: random-picker
  - type: reload-test-closeable
  - type: utilization-detector
    parameters:
      queueDepthThreshold: 12
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
        weight: 5
      - pluginRef: kv-cache-utilization-scorer
        weight: 1
      - pluginRef: prefix-cache-scorer
        weight: 4
      - pluginRef: random-picker
flowControl:
  saturationDetector:
    pluginRef: utilization-detector
requestHandler:
  propagatePriority: true
  composeFairnessIDs: true
`)
	require.NoError(t, r.configMgr.Reload(t.Context(), gen2YAML))

	snap2 := r.runtimeState.Current()
	require.NotNil(t, snap2)
	assert.Equal(t, uint64(2), snap2.Generation)
	assert.Contains(t, snap2.SchedulerConfig.String(), random.RandomPickerType)
	assert.Same(t, origOpenAIParser, r.PluginHandle.Plugin(openai.OpenAIParserType), "unchanged parser must be reused by pointer")
	assert.NotSame(t, origDetector, r.PluginHandle.Plugin("utilization-detector"), "modified saturation detector must rebuild")
	require.NotNil(t, constructedCloseable)
	assert.False(t, constructedCloseable.closed.Load())

	// Pin a stream snapshot on Generation 2 before reloading to Generation 3.
	pinnedStream := r.runtimeState.AcquireStreamSnapshot()
	require.NotNil(t, pinnedStream)

	// Generation 3: remove explicit random-picker and closeable plugin; verify default profile
	// reverts cleanly to max-score-picker while pinned Generation 2 stream keeps closeable alive.
	gen3YAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: queue-scorer
  - type: kv-cache-utilization-scorer
  - type: prefix-cache-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
        weight: 3
      - pluginRef: kv-cache-utilization-scorer
        weight: 2
      - pluginRef: prefix-cache-scorer
        weight: 2
`)
	require.NoError(t, r.configMgr.Reload(t.Context(), gen3YAML))

	snap3 := r.runtimeState.Current()
	require.NotNil(t, snap3)
	assert.Equal(t, uint64(3), snap3.Generation)
	assert.Contains(t, snap3.SchedulerConfig.String(), maxscore.MaxScorePickerType, "removing explicit picker must revert to default max-score-picker")
	assert.NotContains(t, snap3.SchedulerConfig.String(), random.RandomPickerType)
	assert.Nil(t, r.PluginHandle.Plugin(closeableType))

	// Generation 2 is still pinned by pinnedStream, so constructedCloseable must not be retired yet.
	assert.NoError(t, constructedCloseable.ctx.Err())
	assert.False(t, constructedCloseable.closed.Load())

	// Releasing the pinned Generation 2 stream triggers immediate retirement of Generation 2's removed plugin.
	pinnedStream.Release()
	assert.ErrorIs(t, constructedCloseable.ctx.Err(), context.Canceled)
	assert.True(t, constructedCloseable.closed.Load())

	// Verify active generation, reload count, and single config_info metric series.
	genVal, ok = gatherMetricValue(t, "llm_d_epp_config_active_generation", nil)
	require.True(t, ok)
	assert.InDelta(t, 3.0, genVal, 1e-9)
	successCount, ok := gatherMetricValue(t, "llm_d_epp_config_reload_total", map[string]string{"result": metrics.ConfigReloadResultSuccess})
	require.True(t, ok)
	assert.InDelta(t, 2.0, successCount, 1e-9)
	assert.Equal(t, 1, countMetricSeries(t, "llm_d_epp_config_info"))
}

func TestConfigManagerReload_RejectionsAndSyncRecovery(t *testing.T) {
	const (
		unreadyType      = "reload-test-unready"
		experimentalType = "reload-test-experimental"
	)
	var unreadyInstance *unreadyReloadTestPlugin
	fwkplugin.Register(unreadyType, fwkplugin.StabilityBeta, func(name string, _ *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
		p := &unreadyReloadTestPlugin{
			typedName: fwkplugin.TypedName{Type: unreadyType, Name: name},
			ctx:       handle.Context(),
		}
		unreadyInstance = p
		return p, nil
	})
	fwkplugin.Register(experimentalType, fwkplugin.StabilityAlpha, func(name string, _ *json.Decoder, _ fwkplugin.Handle) (fwkplugin.Plugin, error) {
		return &closeableReloadTestPlugin{
			typedName: fwkplugin.TypedName{Type: experimentalType, Name: name},
		}, nil
	})
	t.Cleanup(func() {
		delete(fwkplugin.Registry, unreadyType)
		delete(fwkplugin.RegistryMetadata, unreadyType)
		delete(fwkplugin.Registry, experimentalType)
		delete(fwkplugin.RegistryMetadata, experimentalType)
	})

	initialYAML := `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: queue-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
        weight: 2
`
	opts := runserver.NewOptions()
	opts.PoolName = "reload-pool"
	opts.ConfigText = initialYAML
	opts.WatchConfigFile = true
	opts.AllowExperimentalPlugins = false

	r, ds := bootReloadTestRunner(t, opts)
	r.configMgr.readinessTimeout = 40 * time.Millisecond

	t.Run("invalid_yaml_empty_and_deduplication", func(t *testing.T) {
		err := r.configMgr.Reload(t.Context(), []byte("   \n"))
		require.ErrorContains(t, err, "empty")
		assert.Equal(t, uint64(1), r.runtimeState.Current().Generation)
		assert.False(t, r.runtimeState.ConfigDebugSnapshot().InSync)

		invalidCountBefore, _ := gatherMetricValue(t, "llm_d_epp_config_reload_total", map[string]string{"result": metrics.ConfigReloadResultInvalid})
		// Re-submitting identical failing bytes must be deduplicated without incrementing reload metrics.
		err = r.configMgr.Reload(t.Context(), []byte("   \n"))
		require.Error(t, err)
		invalidCountAfter, _ := gatherMetricValue(t, "llm_d_epp_config_reload_total", map[string]string{"result": metrics.ConfigReloadResultInvalid})
		assert.InDelta(t, invalidCountBefore, invalidCountAfter, 1e-9)

		// Reverting back to active initialYAML restores in_sync=1 without incrementing generation or reload_total.
		require.NoError(t, r.configMgr.Reload(t.Context(), []byte(initialYAML)))
		snap := r.runtimeState.ConfigDebugSnapshot()
		assert.True(t, snap.InSync)
		assert.Equal(t, uint64(1), snap.Generation)
		syncVal, ok := gatherMetricValue(t, "llm_d_epp_config_in_sync", nil)
		require.True(t, ok)
		assert.InDelta(t, 1.0, syncVal, 1e-9)
	})

	t.Run("experimental_plugin_rejected_when_disallowed", func(t *testing.T) {
		expYAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: reload-test-experimental
  - type: queue-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
`)
		err := r.configMgr.Reload(t.Context(), expYAML)
		require.ErrorContains(t, err, "experimental")
		assert.Equal(t, uint64(1), r.runtimeState.Current().Generation)
		require.NoError(t, r.configMgr.Reload(t.Context(), []byte(initialYAML)))
	})

	t.Run("bootstrap_only_fields_rejected", func(t *testing.T) {
		bucketsYAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
metrics:
  requestTPOTBuckets: [0.01, 0.05, 0.1]
plugins:
  - type: queue-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
`)
		err := r.configMgr.Reload(t.Context(), bucketsYAML)
		require.ErrorIs(t, err, ErrBootstrapOnlyChange)

		haGateYAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
featureGates:
  - haPopulateNonLeaderDatastore=false
plugins:
  - type: queue-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
`)
		err = r.configMgr.Reload(t.Context(), haGateYAML)
		require.ErrorIs(t, err, ErrBootstrapOnlyChange)

		discoveryYAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - name: file-disc
    type: file-discovery
    parameters:
      path: /tmp/nonexistent-endpoints.yaml
  - type: queue-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
dataLayer:
  discovery:
    endpoints:
      pluginRef: file-disc
`)
		err = r.configMgr.Reload(t.Context(), discoveryYAML)
		require.ErrorIs(t, err, ErrBootstrapOnlyChange)

		bootCount, ok := gatherMetricValue(t, "llm_d_epp_config_reload_total", map[string]string{"result": metrics.ConfigReloadResultBootstrapOnly})
		require.True(t, ok)
		assert.GreaterOrEqual(t, bootCount, 3.0)
		require.NoError(t, r.configMgr.Reload(t.Context(), []byte(initialYAML)))
	})

	t.Run("readiness_timeout_aborts_staged_plugin_context", func(t *testing.T) {
		unreadyYAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: reload-test-unready
  - type: queue-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
`)
		err := r.configMgr.Reload(t.Context(), unreadyYAML)
		require.ErrorContains(t, err, "readiness verification timed out")
		require.NotNil(t, unreadyInstance)
		assert.ErrorIs(t, unreadyInstance.ctx.Err(), context.Canceled)
		assert.True(t, unreadyInstance.closed.Load())

		timeoutCount, ok := gatherMetricValue(t, "llm_d_epp_config_reload_total", map[string]string{"result": metrics.ConfigReloadResultReadinessTimeout})
		require.True(t, ok)
		assert.InDelta(t, 1.0, timeoutCount, 1e-9)
		require.NoError(t, r.configMgr.Reload(t.Context(), []byte(initialYAML)))
	})

	t.Run("incompatible_pool_app_protocol_rejected", func(t *testing.T) {
		k8sReader := fake.NewClientBuilder().Build()
		grpcPool := datalayer.NewEndpointPool("default", "reload-pool")
		grpcPool.AppProtocol = v1.AppProtocol("grpc")
		grpcPool.TargetPorts = []int{8000}
		err := ds.PoolSet(t.Context(), k8sReader, grpcPool)
		require.NoError(t, err)
		t.Cleanup(func() {
			resetPool := datalayer.NewEndpointPool("default", "reload-pool")
			resetPool.TargetPorts = []int{8000}
			_ = ds.PoolSet(context.Background(), k8sReader, resetPool)
		})

		httpOnlyYAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: queue-scorer
  - type: openai-parser
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
requestHandler:
  parsers:
    - pluginRef: openai-parser
`)
		err = r.configMgr.Reload(t.Context(), httpOnlyYAML)
		require.ErrorContains(t, err, "pool requires protocol")
		assert.Equal(t, uint64(1), r.runtimeState.Current().Generation)
		require.NoError(t, r.configMgr.Reload(t.Context(), []byte(initialYAML)))
	})

	t.Run("read_error_and_watch_error_accounting", func(t *testing.T) {
		r.configMgr.OnReadError(errors.New("simulated read error"))
		assert.False(t, r.runtimeState.ConfigDebugSnapshot().InSync)
		readErrCount, ok := gatherMetricValue(t, "llm_d_epp_config_reload_total", map[string]string{"result": metrics.ConfigReloadResultReadError})
		require.True(t, ok)
		assert.InDelta(t, 1.0, readErrCount, 1e-9)

		r.configMgr.OnWatchError(errors.New("simulated watch error"))
		watchErrCount, ok := gatherMetricValue(t, "llm_d_epp_config_reload_total", map[string]string{"result": metrics.ConfigReloadResultWatchError})
		require.True(t, ok)
		assert.InDelta(t, 1.0, watchErrCount, 1e-9)
	})
}

func TestParseConfigurationPhaseOne_ZeroConfigWithWatch(t *testing.T) {
	dir := t.TempDir()
	missingCfg := filepath.Join(dir, "epp-config.yaml")

	t.Run("watch_enabled_allows_missing_file_in_existing_dir", func(t *testing.T) {
		opts := runserver.NewOptions()
		opts.PoolName = "zero-cfg-pool"
		opts.ConfigFile = missingCfg
		opts.WatchConfigFile = true

		r := NewRunner()
		rawCfg, err := r.parseConfigurationPhaseOne(t.Context(), opts)
		require.NoError(t, err)
		require.NotNil(t, rawCfg)
		assert.False(t, r.initialConfigFileExisted)
		assert.NotEmpty(t, rawCfg.Plugins)
	})

	t.Run("watch_disabled_rejects_missing_file", func(t *testing.T) {
		opts := runserver.NewOptions()
		opts.PoolName = "zero-cfg-pool"
		opts.ConfigFile = missingCfg
		opts.WatchConfigFile = false

		r := NewRunner()
		_, err := r.parseConfigurationPhaseOne(t.Context(), opts)
		require.Error(t, err)
	})

	t.Run("watch_enabled_rejects_missing_parent_directory", func(t *testing.T) {
		opts := runserver.NewOptions()
		opts.PoolName = "zero-cfg-pool"
		opts.ConfigFile = filepath.Join(dir, "missing-subdir", "epp-config.yaml")
		opts.WatchConfigFile = true

		r := NewRunner()
		_, err := r.parseConfigurationPhaseOne(t.Context(), opts)
		require.Error(t, err)
	})
}

func TestRunWithFileDiscovery_LiveReloadAndConcurrentTraffic(t *testing.T) {
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	dir := t.TempDir()
	endpointsPath := filepath.Join(dir, "endpoints.yaml")
	require.NoError(t, os.WriteFile(endpointsPath, []byte(
		"endpoints:\n"+
			"  - name: backend-a\n"+
			"    namespace: test-ns\n"+
			"    address: 127.0.0.1\n"+
			"    port: \"18080\"\n"), 0o600))

	configPath := filepath.Join(dir, "epp-config.yaml")
	makeConfig := func(pickerType string, weight int) []byte {
		return []byte(fmt.Sprintf(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - name: file-discovery
    type: file-discovery
    parameters:
      path: %q
      watchFile: false
  - type: queue-scorer
  - type: %s
  - type: concurrency-detector
  - name: metrics-source
    type: metrics-data-source
  - name: metrics-extractor
    type: core-metrics-extractor
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
        weight: %d
      - pluginRef: %s
flowControl:
  saturationDetector:
    pluginRef: concurrency-detector
dataLayer:
  injectDefaults: false
  discovery:
    endpoints:
      pluginRef: file-discovery
  sources:
    - pluginRef: metrics-source
      extractors:
        - pluginRef: metrics-extractor
`, endpointsPath, pickerType, weight, pickerType))
	}
	require.NoError(t, os.WriteFile(configPath, makeConfig(random.RandomPickerType, 2), 0o600))

	grpcListener, err := fwknet.ReserveListener()
	require.NoError(t, err)
	t.Cleanup(func() { _ = grpcListener.Close() })
	grpcPort := uint16(grpcListener.Addr().(*net.TCPAddr).Port) //#nosec -- OS-assigned ephemeral TCP port

	healthListener, err := fwknet.ReserveListener()
	require.NoError(t, err)
	t.Cleanup(func() { _ = healthListener.Close() })
	healthPort := uint16(healthListener.Addr().(*net.TCPAddr).Port) //#nosec -- OS-assigned ephemeral TCP port

	metricsPort, err := fwknet.GetFreePort()
	require.NoError(t, err)

	opts := runserver.NewOptions()
	opts.GRPCPort = grpcPort
	opts.GRPCHealthPort = healthPort
	opts.MetricsPort = uint16(metricsPort) //#nosec -- OS-assigned ephemeral TCP port
	opts.SecureServing = false
	opts.HealthChecking = true
	opts.EnablePprof = false
	opts.PoolName = "live-reload-pool"
	opts.PoolNamespace = "test-ns"
	opts.ConfigFile = configPath
	opts.WatchConfigFile = true

	r := NewRunner()
	r.grpcListener = grpcListener
	r.healthListener = healthListener
	ctx, cancel := context.WithCancel(t.Context())
	r.servingCtx = ctx
	r.cancelServing = cancel
	defer cancel()

	rawConfig, err := r.parseConfigurationPhaseOne(ctx, opts)
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- r.runWithFileDiscovery(ctx, opts, rawConfig) }()

	healthAddr := fmt.Sprintf("127.0.0.1:%d", healthPort)
	require.Eventually(t, func() bool {
		return checkHealthServing(healthAddr)
	}, 5*time.Second, 25*time.Millisecond, "health gRPC server should reach SERVING")

	httpClient := &http.Client{Timeout: 2 * time.Second}
	debugConfigURL := fmt.Sprintf("http://127.0.0.1:%d%s", metricsPort, runserver.ConfigDebugPath)

	fetchDebugConfig := func() (runserver.ConfigDebugSnapshot, error) {
		resp, reqErr := httpClient.Get(debugConfigURL)
		if reqErr != nil {
			return runserver.ConfigDebugSnapshot{}, reqErr
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return runserver.ConfigDebugSnapshot{}, fmt.Errorf("unexpected status %d", resp.StatusCode)
		}
		body, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			return runserver.ConfigDebugSnapshot{}, readErr
		}
		var snap runserver.ConfigDebugSnapshot
		if unmarshalErr := json.Unmarshal(body, &snap); unmarshalErr != nil {
			return runserver.ConfigDebugSnapshot{}, unmarshalErr
		}
		return snap, nil
	}

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		snap, fetchErr := fetchDebugConfig()
		if assert.NoError(collect, fetchErr) {
			assert.Equal(collect, uint64(1), snap.Generation)
			assert.True(collect, snap.InSync)
			assert.True(collect, snap.WatchEnabled)
		}
	}, 3*time.Second, 25*time.Millisecond)

	// Drive continuous ext_proc streams concurrently while reloading configuration on disk.
	cc, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", grpcPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer cc.Close()
	extProcClient := pb.NewExternalProcessorClient(cc)

	stopTraffic := make(chan struct{})
	trafficErrCh := make(chan error, 1)
	var routedStreams atomic.Int32
	go func() {
		for {
			select {
			case <-stopTraffic:
				trafficErrCh <- nil
				return
			default:
			}
			streamCtx, streamCancel := context.WithTimeout(ctx, 2*time.Second)
			stream, dialErr := extProcClient.Process(streamCtx)
			if dialErr != nil {
				streamCancel()
				trafficErrCh <- dialErr
				return
			}
			if sendErr := stream.Send(&pb.ProcessingRequest{
				Request: &pb.ProcessingRequest_RequestHeaders{
					RequestHeaders: &pb.HttpHeaders{
						Headers: &corev3.HeaderMap{
							Headers: []*corev3.HeaderValue{
								{Key: ":method", RawValue: []byte("POST")},
								{Key: ":path", RawValue: []byte("/v1/completions")},
							},
						},
						EndOfStream: false,
					},
				},
			}); sendErr != nil {
				streamCancel()
				trafficErrCh <- sendErr
				return
			}
			if sendErr := stream.Send(&pb.ProcessingRequest{
				Request: &pb.ProcessingRequest_RequestBody{
					RequestBody: &pb.HttpBody{
						Body:        []byte(`{"model":"test-model","prompt":"hello"}`),
						EndOfStream: true,
					},
				},
			}); sendErr != nil {
				streamCancel()
				trafficErrCh <- sendErr
				return
			}
			if _, recvErr := stream.Recv(); recvErr != nil {
				streamCancel()
				trafficErrCh <- recvErr
				return
			}
			if _, recvErr := stream.Recv(); recvErr != nil {
				streamCancel()
				trafficErrCh <- recvErr
				return
			}
			_ = stream.CloseSend()
			streamCancel()
			routedStreams.Add(1)
		}
	}()

	require.Eventually(t, func() bool {
		return routedStreams.Load() >= 3
	}, 3*time.Second, 15*time.Millisecond)

	// Atomically write updated configuration switching picker to max-score-picker and weight to 5.
	tmpCfg := filepath.Join(dir, ".epp-config.yaml.tmp")
	require.NoError(t, os.WriteFile(tmpCfg, makeConfig(maxscore.MaxScorePickerType, 5), 0o600))
	require.NoError(t, os.Rename(tmpCfg, configPath))

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		snap, fetchErr := fetchDebugConfig()
		if assert.NoError(collect, fetchErr) {
			assert.Equal(collect, uint64(2), snap.Generation)
			assert.True(collect, snap.InSync)
			assert.Equal(collect, metrics.ConfigReloadResultSuccess, snap.LastReloadResult)
		}
	}, 5*time.Second, 50*time.Millisecond)

	beforeStopCount := routedStreams.Load()
	require.Eventually(t, func() bool {
		return routedStreams.Load() >= beforeStopCount+3
	}, 3*time.Second, 15*time.Millisecond)

	close(stopTraffic)
	require.NoError(t, <-trafficErrCh)

	cancel()
	select {
	case runResult := <-runErr:
		if runResult != nil && !errors.Is(runResult, context.Canceled) {
			t.Fatalf("runWithFileDiscovery returned unexpected error: %v", runResult)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runWithFileDiscovery did not terminate after context cancellation")
	}
}

func TestConfigManagerReload_StatefulPluginsShareLifecycleCore(t *testing.T) {
	gen1YAML := `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: approx-prefix-cache-producer
    parameters:
      autoTune: false
      blockSizeTokens: 64
      maxPrefixTokensToMatch: 4096
      lruCapacityPerServer: 1000
  - type: inflight-load-producer
    parameters:
      addEstimatedOutputTokens: false
      maxEstimatedOutputTokens: 256
  - type: prefix-cache-scorer
  - type: no-hit-lru-scorer
    parameters:
      lruSize: 512
  - type: concurrency-detector
    parameters:
      maxConcurrency: 50
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: prefix-cache-scorer
        weight: 2
      - pluginRef: no-hit-lru-scorer
        weight: 1
flowControl:
  saturationDetector:
    pluginRef: concurrency-detector
`
	opts := runserver.NewOptions()
	opts.PoolName = "stateful-reload-pool"
	opts.ConfigText = gen1YAML
	opts.WatchConfigFile = true
	opts.AllowExperimentalPlugins = true

	r, _ := bootReloadTestRunner(t, opts)
	snap1 := r.runtimeState.Current()
	require.NotNil(t, snap1)
	approxCore1 := snap1.ManagedPlugins["approx-prefix-cache-producer"].Core
	inflightCore1 := snap1.ManagedPlugins["inflight-load-producer"].Core
	noHitCore1 := snap1.ManagedPlugins["no-hit-lru-scorer"].Core
	concCore1 := snap1.ManagedPlugins["concurrency-detector"].Core

	// Reload updating hot parameters on all four stateful plugins must retain their lifecycle cores.
	gen2YAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: approx-prefix-cache-producer
    parameters:
      autoTune: false
      blockSizeTokens: 64
      maxPrefixTokensToMatch: 8192
      lruCapacityPerServer: 2000
  - type: inflight-load-producer
    parameters:
      addEstimatedOutputTokens: true
      maxEstimatedOutputTokens: 512
  - type: prefix-cache-scorer
  - type: no-hit-lru-scorer
    parameters:
      lruSize: 1024
  - type: concurrency-detector
    parameters:
      maxConcurrency: 80
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: prefix-cache-scorer
        weight: 3
      - pluginRef: no-hit-lru-scorer
        weight: 1
flowControl:
  saturationDetector:
    pluginRef: concurrency-detector
`)
	require.NoError(t, r.configMgr.Reload(t.Context(), gen2YAML))

	snap2 := r.runtimeState.Current()
	require.NotNil(t, snap2)
	assert.Equal(t, uint64(2), snap2.Generation)
	assert.Same(t, approxCore1, snap2.ManagedPlugins["approx-prefix-cache-producer"].Core)
	assert.Same(t, inflightCore1, snap2.ManagedPlugins["inflight-load-producer"].Core)
	assert.Same(t, noHitCore1, snap2.ManagedPlugins["no-hit-lru-scorer"].Core)
	assert.Same(t, concCore1, snap2.ManagedPlugins["concurrency-detector"].Core)

	debugSnap := r.runtimeState.ConfigDebugSnapshot()
	foundApprox := false
	for _, ps := range debugSnap.Plugins {
		if ps.Name == "approx-prefix-cache-producer" {
			foundApprox = true
			assert.Equal(t, "reloaded", ps.Origin)
			assert.Equal(t, uint64(1), ps.SinceGeneration)
		}
	}
	assert.True(t, foundApprox)
}
