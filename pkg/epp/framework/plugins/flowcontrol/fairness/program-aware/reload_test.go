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

package programaware

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol"
	fwkfcmocks "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/flowcontrol/mocks"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/sessionstate"
)

func resetProgramAwareGauges(t *testing.T) {
	t.Helper()
	avgWaitTimeMs.Reset()
	attainedServiceTokens.Reset()
	t.Cleanup(func() {
		avgWaitTimeMs.Reset()
		attainedServiceTokens.Reset()
	})
}

func bandWithQueues(queues ...flowcontrol.FlowQueueAccessor) *fwkfcmocks.MockPriorityBandAccessor {
	return &fwkfcmocks.MockPriorityBandAccessor{
		IterateQueuesFunc: func(cb func(flowcontrol.FlowQueueAccessor) bool) {
			for _, q := range queues {
				if !cb(q) {
					return
				}
			}
		},
	}
}

func TestReload_LASToLAS_PreservesServiceStoreAndInFlightMetrics(t *testing.T) {
	resetProgramAwareGauges(t)

	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()

		gen1Raw, err := ProgramAwarePluginFactory(
			"pa",
			plugin.StrictDecoder([]byte(`{"strategy":"las","evictionTtlSeconds":0,"lasWeightService":1.0,"lasWeightHeadWait":0.0,"lasHalfLifeSeconds":0}`)),
			nil,
		)
		require.NoError(t, err)
		gen1 := gen1Raw.(*ProgramAwarePlugin)

		// Accrue heavy LAS service on alpha and leave beta in flight across the reload boundary.
		alphaReq := &fwksched.InferenceRequest{FairnessID: "alpha"}
		require.NoError(t, gen1.PreRequest(ctx, alphaReq, nil))
		alphaResp := &fwkrh.Response{EndOfStream: true}
		alphaResp.Usage.PromptTokens = 500
		alphaResp.Usage.CompletionTokens = 250
		gen1.ResponseBody(ctx, alphaReq, alphaResp, nil)

		betaReq := &fwksched.InferenceRequest{FairnessID: "beta"}
		require.NoError(t, gen1.PreRequest(ctx, betaReq, nil))
		require.Equal(t, int64(1), gen1.getOrCreateMetrics("beta").InFlight())

		// Gen 1 has lasHalfLifeSeconds=0, so 30s of virtual time does not decay alpha's 1000 service.
		time.Sleep(30 * time.Second)
		now := time.Now()
		b := bandWithQueues(
			makeQueue("alpha", 1, now.Add(-5*time.Second)),
			makeQueue("beta", 1, now),
		)

		// Gen 1 weights only service, so beta (0 service) beats alpha (1000 service).
		pickedGen1, err := gen1.Pick(ctx, b)
		require.NoError(t, err)
		require.NotNil(t, pickedGen1)
		assert.Equal(t, "beta", pickedGen1.FlowKey().ID)

		gen2Raw, commitFn, err := gen1.Reload(
			plugin.StrictDecoder([]byte(`{"strategy":"las","evictionTtlSeconds":0,"lasWeightService":0.0,"lasWeightHeadWait":1.0,"lasHalfLifeSeconds":30}`)),
			nil,
		)
		require.NoError(t, err)
		require.NotNil(t, commitFn)
		commitFn()

		gen2 := gen2Raw.(*ProgramAwarePlugin)
		gen1LAS := gen1.strategy.(*LASStrategy)
		gen2LAS := gen2.strategy.(*LASStrategy)
		assert.Same(t, gen1.core, gen2.core)
		assert.Same(t, gen1LAS.lasStore(), gen2LAS.lasStore())
		assert.InDelta(t, 30.0, gen2LAS.halfLifeSeconds, 1e-9)

		// Gen 2 weights queue wait exclusively, so alpha (waiting 5s) wins while keeping its 1000 service.
		pickedGen2, err := gen2.Pick(ctx, b)
		require.NoError(t, err)
		require.NotNil(t, pickedGen2)
		assert.Equal(t, "alpha", pickedGen2.FlowKey().ID)
		assert.InDelta(t, 1000.0, gen2LAS.getOrCreateState("alpha").Service(time.Now(), gen2LAS.halfLifeSeconds), 1e-6)

		// Advancing one Gen 2 half-life (30s) halves alpha's service on the shared store to 500.
		time.Sleep(30 * time.Second)
		assert.InDelta(t, 500.0, gen2LAS.getOrCreateState("alpha").Service(time.Now(), gen2LAS.halfLifeSeconds), 1e-6)

		// Completing beta's Gen 1 request through Gen 2 decrements shared inFlight to 0 and records LAS cost.
		betaResp := &fwkrh.Response{EndOfStream: true}
		betaResp.Usage.PromptTokens = 40
		betaResp.Usage.CompletionTokens = 10
		gen2.ResponseBody(ctx, betaReq, betaResp, nil)
		assert.Equal(t, int64(0), gen2.getOrCreateMetrics("beta").InFlight())
		assert.InDelta(t, 60.0, gen2LAS.getOrCreateState("beta").Service(time.Now(), gen2LAS.halfLifeSeconds), 1e-6)
	})
}

func TestReload_TurnPriorityToLAS_RegistersCollectorsAndSharesProgramMetrics(t *testing.T) {
	resetProgramAwareGauges(t)
	ctx := t.Context()
	promReg := prometheus.NewRegistry()
	handle := plugin.NewEppHandle(ctx, nil, plugin.WithMetricsRecorder(promReg))

	gen1Raw, err := ProgramAwarePluginFactory(
		"pa",
		plugin.StrictDecoder([]byte(`{"strategy":"turn-priority","evictionTtlSeconds":0}`)),
		handle,
	)
	require.NoError(t, err)
	gen1 := gen1Raw.(*ProgramAwarePlugin)

	req := &fwksched.InferenceRequest{FairnessID: "alpha"}
	require.NoError(t, gen1.PreRequest(ctx, req, nil))
	require.Equal(t, int64(1), gen1.getOrCreateMetrics("alpha").InFlight())

	familiesBefore, err := promReg.Gather()
	require.NoError(t, err)
	for _, fam := range familiesBefore {
		assert.NotEqual(t, "llm_d_epp_program_aware_attained_service_tokens", fam.GetName())
	}

	gen2Raw, commitFn, err := gen1.Reload(
		plugin.StrictDecoder([]byte(`{"strategy":"las","evictionTtlSeconds":0,"lasHalfLifeSeconds":0}`)),
		handle,
	)
	require.NoError(t, err)
	require.NotNil(t, commitFn)
	commitFn()

	gen2 := gen2Raw.(*ProgramAwarePlugin)
	assert.Same(t, gen1.core, gen2.core)
	assert.Empty(t, gen2.Consumes().Optional)

	// Complete the Gen 1 request on Gen 2: inFlight drops to 0 and the newly registered LAS gauge reports cost.
	resp := &fwkrh.Response{EndOfStream: true}
	resp.Usage.PromptTokens = 50
	resp.Usage.CompletionTokens = 25
	gen2.ResponseBody(ctx, req, resp, nil)
	assert.Equal(t, int64(0), gen2.getOrCreateMetrics("alpha").InFlight())

	familiesAfter, err := promReg.Gather()
	require.NoError(t, err)
	var foundLASGauge bool
	for _, fam := range familiesAfter {
		if fam.GetName() == "llm_d_epp_program_aware_attained_service_tokens" {
			foundLASGauge = true
			require.Len(t, fam.GetMetric(), 1)
			assert.InDelta(t, 100.0, fam.GetMetric()[0].GetGauge().GetValue(), 1e-6)
		}
	}
	assert.True(t, foundLASGauge, "reloading from turn-priority to las must register attained_service_tokens")
}

func TestReload_LASToTurnPriority_ResetsLASGaugeOnCommitAndAllocatesFreshLASStoreLater(t *testing.T) {
	resetProgramAwareGauges(t)
	ctx := t.Context()

	gen1Raw, err := ProgramAwarePluginFactory(
		"pa",
		plugin.StrictDecoder([]byte(`{"strategy":"las","evictionTtlSeconds":0,"lasHalfLifeSeconds":0}`)),
		nil,
	)
	require.NoError(t, err)
	gen1 := gen1Raw.(*ProgramAwarePlugin)

	// Deepen "deep" with 3 completed requests and 1 in-flight request on Gen 1.
	for range 3 {
		req := &fwksched.InferenceRequest{FairnessID: "deep"}
		require.NoError(t, gen1.PreRequest(ctx, req, nil))
		resp := &fwkrh.Response{EndOfStream: true}
		resp.Usage.PromptTokens = 100
		gen1.ResponseBody(ctx, req, resp, nil)
	}
	inFlightReq := &fwksched.InferenceRequest{FairnessID: "deep"}
	require.NoError(t, gen1.PreRequest(ctx, inFlightReq, nil))
	require.Equal(t, 1, promtestutil.CollectAndCount(attainedServiceTokens))

	gen2Raw, commitFn, err := gen1.Reload(
		plugin.StrictDecoder([]byte(`{"strategy":"turn-priority","evictionTtlSeconds":0,"turnPriorityTimeWeight":0,"sessionStateProducerName":"sess-prod"}`)),
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, commitFn)

	// Before CommitFunc runs, Gen 1's LAS gauge series must remain intact in case Stage aborts.
	assert.Equal(t, 1, promtestutil.CollectAndCount(attainedServiceTokens))

	commitFn()
	assert.Equal(t, 0, promtestutil.CollectAndCount(attainedServiceTokens))

	gen2 := gen2Raw.(*ProgramAwarePlugin)
	assert.Same(t, gen1.core, gen2.core)
	wantSessKey := sessionstate.SessionStateDataKey.WithNonEmptyProducerName("sess-prod")
	assert.Contains(t, gen2.Consumes().Optional, wantSessKey)

	// Gen 2 turn-priority scores "deep" ahead of "shallow" using dispatched counts accumulated on Gen 1.
	now := time.Now()
	b := bandWithQueues(
		makeQueue("shallow", 1, now.Add(-time.Second)),
		makeQueue("deep", 1, now),
	)
	picked, err := gen2.Pick(ctx, b)
	require.NoError(t, err)
	require.NotNil(t, picked)
	assert.Equal(t, "deep", picked.FlowKey().ID)

	gen2.ResponseBody(ctx, inFlightReq, &fwkrh.Response{EndOfStream: true}, nil)
	assert.Equal(t, int64(0), gen2.getOrCreateMetrics("deep").InFlight())

	// Reloading back from turn-priority to LAS allocates a fresh LAS store without stale Gen 1 service.
	gen3Raw, commitGen3, err := gen2.Reload(
		plugin.StrictDecoder([]byte(`{"strategy":"las","evictionTtlSeconds":0,"lasHalfLifeSeconds":0}`)),
		nil,
	)
	require.NoError(t, err)
	commitGen3()

	gen3 := gen3Raw.(*ProgramAwarePlugin)
	gen1LAS := gen1.strategy.(*LASStrategy)
	gen3LAS := gen3.strategy.(*LASStrategy)
	assert.NotSame(t, gen1LAS.lasStore(), gen3LAS.lasStore())
	assert.Equal(t, 0.0, gen3LAS.getOrCreateState("deep").Service(time.Now(), 0))
}

func TestReload_DynamicEvictionSweeperStartParkAndReschedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		handle := plugin.NewEppHandle(ctx, nil)

		// Gen 1 starts with eviction disabled (TTL = 0), so no sweeper goroutine runs yet.
		gen1Raw, err := ProgramAwarePluginFactory(
			"pa",
			plugin.StrictDecoder([]byte(`{"evictionTtlSeconds":0,"evictionSweepSeconds":10}`)),
			handle,
		)
		require.NoError(t, err)
		gen1 := gen1Raw.(*ProgramAwarePlugin)

		m1 := gen1.getOrCreateMetrics("prog-1")
		m1.RecordDispatched(time.Time{})
		m1.RecordCompletion(time.Now())

		time.Sleep(30 * time.Second)
		synctest.Wait()
		_, exists := gen1.getCore().programMetrics.Load("prog-1")
		assert.True(t, exists, "disabled eviction must keep idle entries")

		// Gen 2 enables eviction (TTL = 5s, sweep = 2s); sweeper starts only once CommitFunc executes.
		gen2Raw, commit2, err := gen1.Reload(
			plugin.StrictDecoder([]byte(`{"evictionTtlSeconds":5,"evictionSweepSeconds":2}`)),
			handle,
		)
		require.NoError(t, err)
		gen2 := gen2Raw.(*ProgramAwarePlugin)

		time.Sleep(10 * time.Second)
		synctest.Wait()
		_, exists = gen2.getCore().programMetrics.Load("prog-1")
		assert.True(t, exists, "uncommitted reload must not start eviction")

		commit2()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		_, exists = gen2.getCore().programMetrics.Load("prog-1")
		assert.False(t, exists, "committed reload must start sweeper and evict idle entry")

		// Gen 3 disables eviction (TTL = 0), parking the running sweeper's ticker.
		gen3Raw, commit3, err := gen2.Reload(
			plugin.StrictDecoder([]byte(`{"evictionTtlSeconds":0,"evictionSweepSeconds":2}`)),
			handle,
		)
		require.NoError(t, err)
		gen3 := gen3Raw.(*ProgramAwarePlugin)
		commit3()
		synctest.Wait()

		m2 := gen3.getOrCreateMetrics("prog-2")
		m2.RecordDispatched(time.Time{})
		m2.RecordCompletion(time.Now().Add(-20 * time.Second))

		time.Sleep(20 * time.Second)
		synctest.Wait()
		_, exists = gen3.getCore().programMetrics.Load("prog-2")
		assert.True(t, exists, "parked sweeper must not evict while TTL is zero")

		// Gen 4 re-enables eviction with a 1s sweep interval on the existing single sweeper goroutine.
		gen4Raw, commit4, err := gen3.Reload(
			plugin.StrictDecoder([]byte(`{"evictionTtlSeconds":4,"evictionSweepSeconds":1}`)),
			handle,
		)
		require.NoError(t, err)
		gen4 := gen4Raw.(*ProgramAwarePlugin)
		commit4()

		time.Sleep(2 * time.Second)
		synctest.Wait()
		_, exists = gen4.getCore().programMetrics.Load("prog-2")
		assert.False(t, exists, "resumed sweeper must evict idle entry at updated interval")
	})
}

func TestReload_InvalidParametersPreservesLivePlugin(t *testing.T) {
	tests := []struct {
		name string
		cfg  string
	}{
		{name: "malformed_json", cfg: `{"strategy":`},
		{name: "unknown_key", cfg: `{"unknownField":1}`},
		{name: "unknown_strategy", cfg: `{"strategy":"wfq"}`},
		{name: "negative_ttl", cfg: `{"evictionTtlSeconds":-1}`},
		{name: "zero_sweep", cfg: `{"evictionSweepSeconds":0}`},
		{name: "negative_las_service_weight", cfg: `{"lasWeightService":-0.5}`},
		{name: "negative_turn_time_weight", cfg: `{"turnPriorityTimeWeight":-0.1}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gen1Raw, err := ProgramAwarePluginFactory(
				"pa",
				plugin.StrictDecoder([]byte(`{"strategy":"las","evictionTtlSeconds":0}`)),
				nil,
			)
			require.NoError(t, err)
			gen1 := gen1Raw.(*ProgramAwarePlugin)

			reloaded, commitFn, err := gen1.Reload(plugin.StrictDecoder([]byte(tc.cfg)), nil)
			require.Error(t, err)
			assert.Nil(t, reloaded)
			assert.Nil(t, commitFn)
		})
	}
}

func TestReload_StagePoolAbortCommitAndConcurrentTraffic(t *testing.T) {
	resetProgramAwareGauges(t)

	const testPluginType = "test-program-aware-reload"
	plugin.Register(testPluginType, plugin.StabilityBeta, ProgramAwarePluginFactory)
	t.Cleanup(func() {
		delete(plugin.Registry, testPluginType)
		delete(plugin.RegistryMetadata, testPluginType)
	})

	ctx := t.Context()
	promReg := prometheus.NewRegistry()
	metricsMgr := loader.NewMetricsManager(promReg)

	h1 := plugin.NewEppHandle(ctx, nil)
	pool1 := loader.NewStagePool(ctx, 1, nil, metricsMgr.BeginStage())
	raw1, err := pool1.Resolve("pa", testPluginType, json.RawMessage(`{"strategy":"las","evictionTtlSeconds":0.05,"evictionSweepSeconds":0.01}`), h1)
	require.NoError(t, err)
	gen1Map, _ := pool1.Commit()
	pa1 := raw1.(*ProgramAwarePlugin)

	seedReq := &fwksched.InferenceRequest{FairnessID: "seed"}
	require.NoError(t, pa1.PreRequest(ctx, seedReq, nil))
	seedResp := &fwkrh.Response{EndOfStream: true}
	seedResp.Usage.PromptTokens = 50
	pa1.ResponseBody(ctx, seedReq, seedResp, nil)
	require.Equal(t, 1, promtestutil.CollectAndCount(attainedServiceTokens))

	// Aborted stage to turn-priority must NOT run CommitFunc or reset attainedServiceTokens.
	hAbort := plugin.NewEppHandle(ctx, nil)
	poolAbort := loader.NewStagePool(ctx, 2, gen1Map, metricsMgr.BeginStage())
	_, err = poolAbort.Resolve("pa", testPluginType, json.RawMessage(`{"strategy":"turn-priority","evictionTtlSeconds":0}`), hAbort)
	require.NoError(t, err)
	poolAbort.Abort()
	assert.Equal(t, 1, promtestutil.CollectAndCount(attainedServiceTokens))

	// Committed reload to turn-priority shares core and runs concurrent traffic without races.
	h2 := plugin.NewEppHandle(ctx, nil)
	pool2 := loader.NewStagePool(ctx, 2, gen1Map, metricsMgr.BeginStage())
	raw2, err := pool2.Resolve("pa", testPluginType, json.RawMessage(`{"strategy":"turn-priority","evictionTtlSeconds":0.05,"evictionSweepSeconds":0.01}`), h2)
	require.NoError(t, err)
	gen2Map, diff2 := pool2.Commit()
	assert.Equal(t, []string{"pa"}, diff2.Reloaded)
	assert.Equal(t, 0, promtestutil.CollectAndCount(attainedServiceTokens))
	pa2 := raw2.(*ProgramAwarePlugin)
	assert.Same(t, pa1.core, pa2.core)

	var wg sync.WaitGroup
	const workers = 8
	const iterations = 40
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			fid := fmt.Sprintf("prog-%d", workerID%4)
			b := bandWithQueues(makeQueue(fid, 1, time.Now().Add(-5*time.Millisecond)))
			for range iterations {
				req := &fwksched.InferenceRequest{FairnessID: fid}
				_, _ = pa1.Pick(ctx, b)
				_ = pa1.PreRequest(ctx, req, nil)
				_, _ = pa2.Pick(ctx, b)
				_, _ = pa2.DumpState()
				resp := &fwkrh.Response{EndOfStream: true}
				resp.Usage.PromptTokens = 10
				pa2.ResponseBody(ctx, req, resp, nil)
			}
		}(w)
	}
	wg.Wait()

	for i := range 4 {
		fid := fmt.Sprintf("prog-%d", i)
		assert.Equal(t, int64(0), pa2.getOrCreateMetrics(fid).InFlight())
	}

	loader.ReleaseManagedPlugins(gen1Map)
	loader.ReleaseManagedPlugins(gen2Map)
}
