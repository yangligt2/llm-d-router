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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-router/pkg/epp/config"
	"github.com/llm-d/llm-d-router/pkg/epp/datastore"
	fctypes "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/types"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkfc "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkfcmocks "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol/mocks"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol"
	runserver "github.com/llm-d/llm-d-router/pkg/epp/server"
)

type toggleableTestDetector struct {
	typedName fwkplugin.TypedName
	saturated *atomic.Bool
}

func (d *toggleableTestDetector) TypedName() fwkplugin.TypedName { return d.typedName }

func (d *toggleableTestDetector) Saturation(_ context.Context, _ []fwkdl.Endpoint) float64 {
	if d.saturated.Load() {
		return 1.0
	}
	return 0.0
}

func TestConfigManagerReload_FlowControlToggleAndInPlaceReconfiguration(t *testing.T) {
	const detectorType = "reload-test-toggleable-detector"
	var saturated atomic.Bool
	fwkplugin.Register(detectorType, fwkplugin.StabilityBeta, func(name string, _ *json.Decoder, _ fwkplugin.Handle) (fwkplugin.Plugin, error) {
		return &toggleableTestDetector{
			typedName: fwkplugin.TypedName{Type: detectorType, Name: name},
			saturated: &saturated,
		}, nil
	})
	t.Cleanup(func() {
		delete(fwkplugin.Registry, detectorType)
		delete(fwkplugin.RegistryMetadata, detectorType)
	})

	opts := runserver.NewOptions()
	opts.PoolName = "fc-reload-pool"
	opts.WatchConfigFile = true
	opts.ConfigText = `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: queue-scorer
  - type: reload-test-toggleable-detector
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
flowControl:
  saturationDetector:
    pluginRef: reload-test-toggleable-detector
`
	r, ds := bootReloadTestRunner(t, opts)
	ds.EndpointUpsert(t.Context(), &fwkdl.EndpointMetadata{
		ID:      types.NamespacedName{Namespace: "default", Name: "pod-1"},
		Address: "127.0.0.1",
		Port:    "8000",
	})

	// Generation 1 starts with flowControl disabled; cache desired priority 20 on bandControlPlane.
	assert.Nil(t, r.activeFlowControl)
	_, isLegacy := r.activeAdmissionController.(*requestcontrol.LegacyAdmissionController)
	assert.True(t, isLegacy)
	r.bandControlPlane.SubmitDesiredPriorities(map[int]struct{}{20: {}})

	// Generation 2: enable flowControl online with maxRequests=8, static band 10, and enableEviction=true.
	gen2YAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
featureGates:
  - flowControl
plugins:
  - type: queue-scorer
  - type: reload-test-toggleable-detector
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
flowControl:
  maxRequests: "8"
  defaultRequestTTL: 30s
  enableEviction: true
  saturationDetector:
    pluginRef: reload-test-toggleable-detector
  priorityBands:
    - priority: 10
      maxRequests: "4"
`)
	require.NoError(t, r.configMgr.Reload(t.Context(), gen2YAML))
	require.NotNil(t, r.activeFlowControl)
	fc1 := r.activeFlowControl
	assert.Equal(t, []int{20, 10, 0}, fc1.registry.AllOrderedPriorityLevels())
	assert.NotNil(t, r.runtimeState.Current().EvictionLookup)

	snap10, err := fc1.registry.CapacitySnapshot(10)
	require.NoError(t, err)
	assert.Equal(t, uint64(8), snap10.Global.CapacityRequests)
	assert.Equal(t, uint64(4), snap10.Band.CapacityRequests)

	// Generation 3: reconfigure flowControl in place (maxRequests=32, enableEviction=false, band 10 -> band 15).
	gen3YAML := []byte(`apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
featureGates:
  - flowControl
plugins:
  - type: queue-scorer
  - type: reload-test-toggleable-detector
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
flowControl:
  maxRequests: "32"
  defaultRequestTTL: 15s
  enableEviction: false
  saturationDetector:
    pluginRef: reload-test-toggleable-detector
  priorityBands:
    - priority: 15
      maxRequests: "12"
`)
	require.NoError(t, r.configMgr.Reload(t.Context(), gen3YAML))
	require.Same(t, fc1, r.activeFlowControl, "true -> true reload must update FlowControl runtime in place")
	assert.Equal(t, []int{20, 15, 0}, fc1.registry.AllOrderedPriorityLevels())
	assert.Nil(t, r.runtimeState.Current().EvictionLookup)

	snap15, err := fc1.registry.CapacitySnapshot(15)
	require.NoError(t, err)
	assert.Equal(t, uint64(32), snap15.Global.CapacityRequests)
	assert.Equal(t, uint64(12), snap15.Band.CapacityRequests)

	// Saturate detector, pin Generation 3 stream snapshot, and enqueue a live request so it blocks in FlowController.
	saturated.Store(true)
	pinnedStream := r.runtimeState.AcquireStreamSnapshot()
	require.NotNil(t, pinnedStream)

	type waitResult struct {
		outcome fctypes.QueueOutcome
		err     error
	}
	waitCh := make(chan waitResult, 1)
	go func() {
		out, waitErr := fc1.controller.EnqueueAndWait(t.Context(), &fwkfcmocks.MockFlowControlRequest{
			IDV:                "req-draining-1",
			FlowKeyV:           fwkfc.FlowKey{ID: "tenant-drain", Priority: 15},
			ByteSizeV:          128,
			InferencePoolNameV: "fc-reload-pool",
		})
		waitCh <- waitResult{outcome: out, err: waitErr}
	}()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		capSnap, capErr := fc1.registry.CapacitySnapshot(15)
		assert.NoError(c, capErr)
		assert.Equal(c, uint64(1), capSnap.Band.Len)
	}, 2*time.Second, 5*time.Millisecond)

	// Generation 4: disable flowControl while req-draining-1 is still queued on Generation 3!
	gen4YAML := []byte(opts.ConfigText)
	require.NoError(t, r.configMgr.Reload(t.Context(), gen4YAML))
	assert.Nil(t, r.activeFlowControl)
	_, isLegacy = r.activeAdmissionController.(*requestcontrol.LegacyAdmissionController)
	assert.True(t, isLegacy)

	// Clear saturation; pinned Generation 3 FlowController must stay running and dispatch req-draining-1 cleanly.
	saturated.Store(false)
	res := <-waitCh
	require.NoError(t, res.err)
	assert.Equal(t, fctypes.QueueOutcomeDispatched, res.outcome)

	// Releasing the pinned Generation 3 snapshot retires fc1 cleanly.
	pinnedStream.Release()
	assert.Equal(t, int32(0), fc1.refs.Load())

	// Generation 5: re-enable flowControl; a fresh FlowRegistry must be created and seeded with desired priority 20.
	require.NoError(t, r.configMgr.Reload(t.Context(), gen2YAML))
	require.NotNil(t, r.activeFlowControl)
	assert.NotSame(t, fc1, r.activeFlowControl)
	assert.Contains(t, r.activeFlowControl.registry.AllOrderedPriorityLevels(), 20)
}

func TestObjectivesManager_LiveReloadAndWatcher(t *testing.T) {
	dir := t.TempDir()
	objPath := filepath.Join(dir, "objectives.yaml")
	initialContent := []byte("objectives:\n  - name: interactive\n    priority: 10\n  - name: batch\n    priority: -5\n")
	require.NoError(t, os.WriteFile(objPath, initialContent, 0o600))

	ds := datastore.NewDatastore(t.Context(), nil)

	opts := runserver.NewOptions()
	opts.PoolName = "obj-reload-pool"
	opts.WatchConfigFile = true
	opts.ConfigText = `apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
featureGates:
  - flowControl
plugins:
  - type: queue-scorer
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: queue-scorer
`
	r, _ := bootReloadTestRunner(t, opts)
	require.NotNil(t, r.activeFlowControl)

	mgr, initBytes, initPriorities, err := loadInitialObjectives(objPath, ds)
	require.NoError(t, err)
	provisionObjectiveBands(r.bandControlPlane, initPriorities)
	mgr.setControlPlane(r.bandControlPlane)

	assert.Equal(t, int32(10), *ds.ObjectiveGet("interactive").Spec.Priority)
	assert.Equal(t, int32(-5), *ds.ObjectiveGet("batch").Spec.Priority)
	assert.Subset(t, r.activeFlowControl.registry.AllOrderedPriorityLevels(), []int{10, -5})

	// Identical content is a no-op.
	require.NoError(t, mgr.Reload(t.Context(), initBytes))

	// Invalid updates (empty, duplicate, unknown field, >1 MiB) are rejected without mutating Datastore.
	require.Error(t, mgr.Reload(t.Context(), []byte("   \n")))
	require.Error(t, mgr.Reload(t.Context(), []byte("objectives:\n  - name: interactive\n  - name: interactive\n")))
	require.Error(t, mgr.Reload(t.Context(), []byte("objectives:\n  - name: interactive\n    unknown: 1\n")))
	oversized := append([]byte("objectives:\n  - name: "), bytes.Repeat([]byte("a"), maxObjectivesFileSize)...)
	require.ErrorContains(t, mgr.Reload(t.Context(), oversized), "exceeds 1 MiB")

	mgr.OnReadError(errors.New("simulated read error"))
	mgr.OnWatchError(errors.New("simulated watch error"))
	assert.Equal(t, int32(10), *ds.ObjectiveGet("interactive").Spec.Priority)
	assert.Equal(t, int32(-5), *ds.ObjectiveGet("batch").Spec.Priority)

	// Start live FileWatcher with fast debounce and atomically update objectives.yaml:
	// update interactive -> 25, remove batch, add realtime -> 40.
	watcher, err := mgr.buildWatcher(initBytes,
		config.WithDebounce(15*time.Millisecond),
		config.WithMaxDebounceWait(50*time.Millisecond),
		config.WithPollInterval(50*time.Millisecond),
	)
	require.NoError(t, err)

	watchCtx, cancelWatch := context.WithCancel(t.Context())
	defer cancelWatch()
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- watcher.Start(watchCtx)
	}()

	tmpNext := filepath.Join(dir, ".objectives.yaml.tmp")
	require.NoError(t, os.WriteFile(tmpNext, []byte("objectives:\n  - name: interactive\n    priority: 25\n  - name: realtime\n    priority: 40\n"), 0o600))
	require.NoError(t, os.Rename(tmpNext, objPath))

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		inter := ds.ObjectiveGet("interactive")
		if assert.NotNil(c, inter) {
			assert.Equal(c, int32(25), *inter.Spec.Priority)
		}
		rt := ds.ObjectiveGet("realtime")
		if assert.NotNil(c, rt) {
			assert.Equal(c, int32(40), *rt.Spec.Priority)
		}
		assert.Nil(c, ds.ObjectiveGet("batch"))
		assert.Subset(c, r.activeFlowControl.registry.AllOrderedPriorityLevels(), []int{40, 25})
	}, 3*time.Second, 15*time.Millisecond)

	// Explicit empty list clears all objectives from Datastore.
	require.NoError(t, mgr.Reload(t.Context(), []byte("objectives: []\n")))
	assert.Nil(t, ds.ObjectiveGet("interactive"))
	assert.Nil(t, ds.ObjectiveGet("realtime"))

	cancelWatch()
	require.NoError(t, <-watchDone)
}
