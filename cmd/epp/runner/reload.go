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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	configapiv1 "github.com/llm-d/llm-d-router/apix/config/v1"
	"github.com/llm-d/llm-d-router/pkg/epp/config"
	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	"github.com/llm-d/llm-d-router/pkg/epp/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/datastore"
	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol"
	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts"
	fccontroller "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/controller"
	fceviction "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/eviction"
	fcregistry "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/registry"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/discovery/k8speer"
	srckvevents "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/source/kvevents"
	"github.com/llm-d/llm-d-router/pkg/epp/handlers"
	"github.com/llm-d/llm-d-router/pkg/epp/metrics"
	"github.com/llm-d/llm-d-router/pkg/epp/requestcontrol"
	"github.com/llm-d/llm-d-router/pkg/epp/scheduling"
	runserver "github.com/llm-d/llm-d-router/pkg/epp/server"
)

const (
	defaultReloadReadinessTimeout = 10 * time.Second
	readinessPollInterval         = 25 * time.Millisecond
)

// ErrBootstrapOnlyChange reports an online reload attempt that modifies a
// startup-only field requiring an EPP process restart.
var ErrBootstrapOnlyChange = errors.New("configuration change requires EPP restart")

type bootstrapSpec struct {
	haPopulateNonLeaderDatastore bool
	tpotBuckets                  []float64
	itlBuckets                   []float64
	endpointDiscoveryEnabled     bool
	endpointDiscoveryRef         string
	endpointDiscoveryType        string
	endpointDiscoveryParams      []byte
}

func extractBootstrapSpec(raw *configapiv1.EndpointPickerConfig, featureGates map[string]bool) bootstrapSpec {
	spec := bootstrapSpec{
		haPopulateNonLeaderDatastore: featureGates[runserver.HAPopulateNonLeaderDatastoreFeatureGate],
		tpotBuckets:                  slices.Clone(metrics.DefaultRequestTPOTBuckets),
		itlBuckets:                   slices.Clone(metrics.DefaultInterTokenLatencyBuckets),
	}
	if raw == nil {
		return spec
	}
	if raw.Metrics != nil {
		if len(raw.Metrics.RequestTPOTBuckets) > 0 {
			spec.tpotBuckets = slices.Clone(raw.Metrics.RequestTPOTBuckets)
		}
		if len(raw.Metrics.RequestITLBuckets) > 0 {
			spec.itlBuckets = slices.Clone(raw.Metrics.RequestITLBuckets)
		}
	}
	if raw.DataLayer != nil && raw.DataLayer.Discovery != nil && raw.DataLayer.Discovery.Endpoints != nil {
		spec.endpointDiscoveryEnabled = true
		spec.endpointDiscoveryRef = raw.DataLayer.Discovery.Endpoints.PluginRef
		for _, p := range raw.Plugins {
			name := p.Name
			if name == "" {
				name = p.Type
			}
			if name == spec.endpointDiscoveryRef {
				spec.endpointDiscoveryType = p.Type
				spec.endpointDiscoveryParams = loader.CanonicalizeJSON(p.Parameters)
				break
			}
		}
	}
	return spec
}

func checkBootstrapInvariants(active, candidate bootstrapSpec) error {
	if active.haPopulateNonLeaderDatastore != candidate.haPopulateNonLeaderDatastore {
		return fmt.Errorf("%w: featureGates.%s", ErrBootstrapOnlyChange, runserver.HAPopulateNonLeaderDatastoreFeatureGate)
	}
	if !slices.Equal(active.tpotBuckets, candidate.tpotBuckets) {
		return fmt.Errorf("%w: metrics.requestTPOTBuckets", ErrBootstrapOnlyChange)
	}
	if !slices.Equal(active.itlBuckets, candidate.itlBuckets) {
		return fmt.Errorf("%w: metrics.requestITLBuckets", ErrBootstrapOnlyChange)
	}
	if active.endpointDiscoveryEnabled != candidate.endpointDiscoveryEnabled ||
		active.endpointDiscoveryRef != candidate.endpointDiscoveryRef ||
		active.endpointDiscoveryType != candidate.endpointDiscoveryType ||
		!bytes.Equal(active.endpointDiscoveryParams, candidate.endpointDiscoveryParams) {
		return fmt.Errorf("%w: dataLayer.discovery.endpoints", ErrBootstrapOnlyChange)
	}
	return nil
}

type recordingRegistrar struct {
	regs []fwkdl.PendingRegistration
}

func (r *recordingRegistrar) Register(reg fwkdl.PendingRegistration) error {
	if reg.Extractor == nil {
		return fmt.Errorf("plugin %s: PendingRegistration.Extractor must not be nil", reg.Owner)
	}
	r.regs = append(r.regs, reg)
	return nil
}

type stagedGeneration struct {
	generation        uint64
	fullHash          [sha256.Size]byte
	contentHash       string
	defaultedRaw      *configapiv1.EndpointPickerConfig
	effectiveConfig   *configapiv1.EndpointPickerConfig
	featureGates      map[string]bool
	bootstrapSpec     bootstrapSpec
	flowControlSpec   string
	dataLayerSpec     string
	eppCfg            *config.Config
	reqCtrlCfg        *requestcontrol.Config
	handle            fwkplugin.Handle
	stagePool         *loader.StagePool
	pendingRegs       []fwkdl.PendingRegistration
	supporters        []appProtocolSupporter
	readinessCheckers []fwkplugin.ReadinessChecker
}

func (r *Runner) compilePhaseTwo(
	ctx context.Context,
	rawConfig *configapiv1.EndpointPickerConfig,
	featureGates map[string]bool,
	fullHash [sha256.Size]byte,
	shortHash string,
	generation uint64,
	prevManaged map[string]*loader.ManagedPlugin,
	refreshMetricsInterval time.Duration,
	ds datastore.Datastore,
	baseReqCtrl *requestcontrol.Config,
) (*stagedGeneration, error) {
	logger := log.FromContext(ctx)

	workingRaw := rawConfig.DeepCopy()
	bootSpec := extractBootstrapSpec(workingRaw, featureGates)

	metricsSession := r.metricsMgr.BeginStage()
	stagePool := loader.NewStagePool(ctx, generation, prevManaged, metricsSession)
	keepStage := false
	defer func() {
		if !keepStage {
			stagePool.Abort()
		}
	}()

	handle := fwkplugin.NewEppHandle(ctx, makePodListFunc(ds),
		fwkplugin.WithMetricsRecorder(ctrlmetrics.Registry),
		fwkplugin.WithRefreshMetricsInterval(refreshMetricsInterval),
		fwkplugin.WithSchedulingProfileNames(loader.SchedulingProfileNames(workingRaw)))

	eppCfg, err := loader.InstantiateAndConfigureWithOptions(
		workingRaw,
		handle,
		logger,
		loader.WithPluginInstantiator(stagePool.Resolve),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to load the configuration - %w", err)
	}

	pollStatus := datalayer.NewPollStatusProducer(eppCfg.DataConfig)
	handle.AddPlugin(pollStatus.TypedName().Name, pollStatus)

	if err := datalayer.CreateMissingDataProducers(ctx, fwkplugin.DefaultProducerRegistry, stagePool.AutoProducerFactoryRegistry(), handle); err != nil {
		return nil, fmt.Errorf("failed to create missing data producers - %w", err)
	}

	effectiveCfg := buildEffectiveConfigSnapshot(workingRaw, handle, pollStatus.TypedName().Name)

	reqCtrlCfg := baseReqCtrl.Clone()
	reqCtrlCfg.AddPlugins(handle.GetAllPlugins()...)
	producerPhases := datalayer.ResolveDataProducerPhases(handle.GetAllPlugins(), eppCfg.DataProducerPhases)
	reqCtrlCfg.ApplyDataProducerPhases(producerPhases)
	for name, phase := range producerPhases {
		if phase == fwkrh.DataProducerPhaseRequestHandling {
			logger.Info("DataProducer runs before screeners", "plugin", name, "phase", phase)
		}
	}

	var regRecorder recordingRegistrar
	for _, p := range handle.GetAllPlugins() {
		if registrant, ok := p.(fwkdl.Registrant); ok {
			if err := registrant.RegisterDependencies(&regRecorder); err != nil {
				return nil, fmt.Errorf("plugin %s RegisterDependencies: %w", p.TypedName(), err)
			}
		}
	}

	dag, err := datalayer.ValidateAndOrderDataDependencies(handle.GetAllPlugins(), datalayer.WithDataProducerPhases(producerPhases))
	if err != nil {
		return nil, fmt.Errorf("failed to load the configuration - %w", err)
	}
	reqCtrlCfg.OrderPlugins(dag)

	scopeReg := datalayer.NewScopeRegistry(handle.GetAllPlugins())
	if eppCfg.SchedulerConfig != nil {
		eppCfg.SchedulerConfig.WithScopeRegistry(scopeReg)
	}
	reqCtrlCfg.WithScopeRegistry(scopeReg)
	if generation == 1 {
		datalayer.RegisterScopeSpecs(handle.GetAllPlugins())
	}

	reqCtrlCfg.WithPropagatePriority(eppCfg.PropagatePriority)
	reqCtrlCfg.WithComposeFairnessIDs(eppCfg.ComposeFairnessIDs)

	parsers := eppCfg.ParserRegistry.Parsers()
	supporters := make([]appProtocolSupporter, len(parsers))
	for i, p := range parsers {
		supporters[i] = p
	}

	fcSpec := computeFlowControlFingerprint(featureGates, eppCfg)
	dlSpec := computeDataLayerFingerprint(workingRaw, eppCfg.DataConfig, regRecorder.regs, handle, stagePool)

	keepStage = true
	return &stagedGeneration{
		generation:        generation,
		fullHash:          fullHash,
		contentHash:       shortHash,
		defaultedRaw:      workingRaw,
		effectiveConfig:   effectiveCfg,
		featureGates:      featureGates,
		bootstrapSpec:     bootSpec,
		flowControlSpec:   fcSpec,
		dataLayerSpec:     dlSpec,
		eppCfg:            eppCfg,
		reqCtrlCfg:        reqCtrlCfg,
		handle:            handle,
		stagePool:         stagePool,
		pendingRegs:       regRecorder.regs,
		supporters:        supporters,
		readinessCheckers: pluginReadinessCheckers(handle.GetAllPlugins()),
	}, nil
}

func validateGenerationPostPhaseTwo(staged *stagedGeneration, opts *runserver.Options, poolNamespace string) error {
	if err := fwkplugin.ValidatePluginStability(staged.handle, opts.AllowExperimentalPlugins); err != nil {
		return err
	}
	if staged.bootstrapSpec.endpointDiscoveryEnabled {
		if _, err := resolveDiscoveryFromHandle(staged.effectiveConfig, staged.handle); err != nil {
			return fmt.Errorf("failed to resolve discovery plugin: %w", err)
		}
	} else if _, err := resolvePeerDiscoveryFromHandle(staged.effectiveConfig, staged.handle, poolNamespace); err != nil {
		return err
	}
	if staged.eppCfg.SchedulerConfig == nil {
		return errSchedulerConfigMissing
	}
	return nil
}

func buildEffectiveConfigSnapshot(raw *configapiv1.EndpointPickerConfig, handle fwkplugin.Handle, syntheticSkipName string) *configapiv1.EndpointPickerConfig {
	copied := raw.DeepCopy()
	listed := make(map[string]bool, len(copied.Plugins))
	for _, p := range copied.Plugins {
		listed[p.Name] = true
	}
	all := handle.GetAllPluginsWithNames()
	var extraNames []string
	for name, plg := range all {
		if plg == nil || listed[name] || name == syntheticSkipName {
			continue
		}
		extraNames = append(extraNames, name)
	}
	slices.Sort(extraNames)
	for _, name := range extraNames {
		copied.Plugins = append(copied.Plugins, configapiv1.PluginSpec{
			Name: name,
			Type: all[name].TypedName().Type,
		})
	}
	return copied
}

func pluginIdentityToken(p fwkplugin.Plugin) string {
	if p == nil {
		return "nil"
	}
	rv := reflect.ValueOf(p)
	if rv.Kind() == reflect.Pointer {
		return fmt.Sprintf("%s@%x", p.TypedName().String(), rv.Pointer())
	}
	return p.TypedName().String()
}

func computeFlowControlFingerprint(
	featureGates map[string]bool,
	eppCfg *config.Config,
) string {
	if !featureGates[flowcontrol.FeatureGate] {
		return "disabled"
	}
	type bandFP struct {
		Priority            int
		MaxBytes            uint64
		MaxRequests         uint64
		MaxBytesPerFlow     uint64
		MaxRequestsPerFlow  uint64
		DefaultRequestTTLNs int64
		OrderingPolicyToken string
		FairnessPolicyToken string
	}
	type fcFP struct {
		MaxBytes            uint64
		MaxRequests         uint64
		DefaultRequestTTLNs int64
		NoEndpointReqTTLNs  int64
		EnableEviction      bool
		SaturationToken     string
		UsageLimitToken     string
		BandSelectionToken  string
		DefaultBand         *bandFP
		DefaultNegativeBand *bandFP
		Bands               []bandFP
	}
	convertBand := func(b *fcregistry.PriorityBandConfig) *bandFP {
		if b == nil {
			return nil
		}
		var ttlNs int64
		if b.DefaultRequestTTL != nil {
			ttlNs = int64(*b.DefaultRequestTTL)
		}
		return &bandFP{
			Priority:            b.Priority,
			MaxBytes:            b.MaxBytes,
			MaxRequests:         b.MaxRequests,
			MaxBytesPerFlow:     b.MaxBytesPerFlow,
			MaxRequestsPerFlow:  b.MaxRequestsPerFlow,
			DefaultRequestTTLNs: ttlNs,
			OrderingPolicyToken: pluginIdentityToken(b.OrderingPolicy),
			FairnessPolicyToken: pluginIdentityToken(b.FairnessPolicy),
		}
	}
	fp := fcFP{
		SaturationToken: pluginIdentityToken(eppCfg.SaturationDetector),
	}
	if eppCfg.FlowControlConfig != nil {
		reg := eppCfg.FlowControlConfig.Registry
		ctrlCfg := eppCfg.FlowControlConfig.Controller
		fp.MaxBytes = reg.MaxBytes
		fp.MaxRequests = reg.MaxRequests
		fp.DefaultRequestTTLNs = int64(ctrlCfg.DefaultRequestTTL)
		fp.NoEndpointReqTTLNs = int64(ctrlCfg.NoEndpointRequestTTL)
		fp.EnableEviction = ctrlCfg.EnableEviction
		fp.UsageLimitToken = pluginIdentityToken(eppCfg.FlowControlConfig.UsageLimitPolicy)
		fp.BandSelectionToken = pluginIdentityToken(eppCfg.FlowControlConfig.BandSelectionPolicy)
		fp.DefaultBand = convertBand(reg.DefaultPriorityBand)
		fp.DefaultNegativeBand = convertBand(reg.DefaultNegativePriorityBand)
		for _, b := range reg.PriorityBands {
			if converted := convertBand(b); converted != nil {
				fp.Bands = append(fp.Bands, *converted)
			}
		}
		slices.SortFunc(fp.Bands, func(a, b bandFP) int { return a.Priority - b.Priority })
	}
	encoded, _ := json.Marshal(fp)
	return string(encoded)
}

func pluginCoreToken(p fwkplugin.Plugin, stagePool *loader.StagePool) string {
	if p == nil {
		return "nil"
	}
	if stagePool != nil {
		if entry := stagePool.Lookup(p.TypedName().Name); entry != nil && entry.Core != nil {
			return fmt.Sprintf("%s@core:%p", p.TypedName().String(), entry.Core)
		}
	}
	return pluginIdentityToken(p)
}

func computeDataLayerFingerprint(
	raw *configapiv1.EndpointPickerConfig,
	dlCfg *datalayer.Config,
	pendingRegs []fwkdl.PendingRegistration,
	handle fwkplugin.Handle,
	stagePool *loader.StagePool,
) string {
	var parts []string
	if dlCfg != nil {
		parts = append(parts, fmt.Sprintf("syncInterval=%d,pubTimeout=%d,syncer=%s",
			dlCfg.SyncInterval, dlCfg.PublishTimeout, pluginCoreToken(dlCfg.Syncer, stagePool)))
		for _, s := range dlCfg.Sources {
			extTokens := make([]string, len(s.Extractors))
			for i, ext := range s.Extractors {
				extTokens[i] = pluginCoreToken(ext, stagePool)
			}
			parts = append(parts, fmt.Sprintf("src=%s[%s]", pluginCoreToken(s.Plugin, stagePool), strings.Join(extTokens, ",")))
		}
	}
	if raw != nil && raw.DataLayer != nil && raw.DataLayer.Discovery != nil && raw.DataLayer.Discovery.Peers != nil {
		ref := raw.DataLayer.Discovery.Peers.PluginRef
		parts = append(parts, fmt.Sprintf("peers=%s:%s", ref, pluginCoreToken(handle.Plugin(ref), stagePool)))
	}
	regTokens := make([]string, len(pendingRegs))
	for i, reg := range pendingRegs {
		defaultSrcToken := "nil"
		if reg.DefaultSource != nil {
			defaultSrcToken = reg.DefaultSource.TypedName().String()
			if ns, ok := reg.DefaultSource.(fwkdl.NotificationSource); ok {
				defaultSrcToken += "@" + ns.GVK().String()
			}
		}
		regTokens[i] = fmt.Sprintf("pend=%s->%s:%s:%s:%d",
			pluginCoreToken(handle.Plugin(reg.Owner.Name), stagePool),
			reg.SourceType,
			reg.Extractor.TypedName().String(),
			defaultSrcToken,
			reg.IfMissing,
		)
	}
	slices.Sort(regTokens)
	parts = append(parts, regTokens...)
	return strings.Join(parts, ";")
}

func resolveDiscoveryFromHandle(rawConfig *configapiv1.EndpointPickerConfig, handle fwkplugin.Handle) (fwkdl.EndpointDiscovery, error) {
	ref := rawConfig.DataLayer.Discovery.Endpoints.PluginRef
	p := handle.Plugin(ref)
	if p == nil {
		return nil, fmt.Errorf("discovery: no plugin found with name %q", ref)
	}
	disc, ok := p.(fwkdl.EndpointDiscovery)
	if !ok {
		return nil, fmt.Errorf("discovery: plugin %q does not implement EndpointDiscovery", ref)
	}
	return disc, nil
}

func resolvePeerDiscoveryFromHandle(rawConfig *configapiv1.EndpointPickerConfig, handle fwkplugin.Handle, poolNamespace string) (fwkdl.PeerDiscovery, error) {
	dl := rawConfig.DataLayer
	if dl == nil || dl.Discovery == nil || dl.Discovery.Peers == nil {
		syncer := handle.CrossReplicaSyncer()
		if _, ok := syncer.(fwkdl.PeerConsumer); ok {
			return nil, fmt.Errorf("peerDiscovery: cross-replica syncer %q consumes the peer set, but dataLayer.discovery.peers is not configured",
				syncer.TypedName().Name)
		}
		return nil, nil //nolint:nilnil // no peer discovery configured is not an error
	}

	ref := dl.Discovery.Peers.PluginRef
	p := handle.Plugin(ref)
	if p == nil {
		return nil, fmt.Errorf("peerDiscovery: no plugin found with name %q", ref)
	}
	disc, ok := p.(fwkdl.PeerDiscovery)
	if !ok {
		return nil, fmt.Errorf("peerDiscovery: plugin %q does not implement PeerDiscovery", ref)
	}
	if k8sPeers, ok := p.(*k8speer.Plugin); ok && k8sPeers.Namespace() != poolNamespace {
		return nil, fmt.Errorf("peerDiscovery: plugin %q namespace %q must match pool namespace %q: the EPP Pod cache only covers the pool namespace, so peer Pods would never be seen",
			ref, k8sPeers.Namespace(), poolNamespace)
	}
	return disc, nil
}

func waitForPluginReadiness(ctx context.Context, plugins []fwkplugin.Plugin, timeout time.Duration) error {
	checkers := pluginReadinessCheckers(plugins)
	if len(checkers) == 0 {
		return nil
	}
	checkAll := func() error {
		for _, checker := range checkers {
			if err := checker.CheckReady(); err != nil {
				return fmt.Errorf("plugin %s is not ready: %w", checker.TypedName(), err)
			}
		}
		return nil
	}
	if err := checkAll(); err == nil {
		return nil
	}

	if timeout <= 0 {
		timeout = defaultReloadReadinessTimeout
	}
	deadlineCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(readinessPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-deadlineCtx.Done():
			if err := checkAll(); err != nil {
				return fmt.Errorf("readiness verification timed out after %s: %w", timeout, err)
			}
			return nil
		case <-ticker.C:
			if err := checkAll(); err == nil {
				return nil
			}
		}
	}
}

type flowControlRuntime struct {
	cancel     context.CancelFunc
	registry   *fcregistry.FlowRegistry
	controller *fccontroller.FlowController
	admission  *requestcontrol.FlowControlAdmissionController
	evictor    *fceviction.RequestEvictor
	bandPlane  *fcregistry.DynamicPriorityBandControlPlane

	refs       atomic.Int32
	retireOnce sync.Once
}

func newFlowControlRuntime(
	servingCtx context.Context,
	poolName string,
	opts *runserver.Options,
	eppCfg *config.Config,
	endpointCandidates contracts.EndpointCandidates,
	bandPlane *fcregistry.DynamicPriorityBandControlPlane,
) *flowControlRuntime {
	fcCtx, cancel := context.WithCancel(servingCtx)
	registry := fcregistry.NewFlowRegistry(eppCfg.FlowControlConfig.Registry, setupLog)

	ctrlCfg := eppCfg.FlowControlConfig.Controller.Clone()
	deps := fccontroller.Deps{
		Registry:            registry,
		SaturationDetector:  eppCfg.SaturationDetector,
		EndpointCandidates:  endpointCandidates,
		UsageLimitPolicy:    eppCfg.FlowControlConfig.UsageLimitPolicy,
		BandSelectionPolicy: eppCfg.FlowControlConfig.BandSelectionPolicy,
	}

	var requestEvictor *fceviction.RequestEvictor
	if ctrlCfg.EnableEviction {
		var err error
		requestEvictor, err = buildRequestEvictor()
		if err != nil {
			setupLog.Error(err, "Failed to build eviction plumbing; in-flight eviction disabled")
		} else {
			deps.InFlightEvictor = requestEvictor
			grace := deriveEvictionConfirmationGrace(eppCfg.SaturationDetector, opts)
			ctrlCfg.EvictionConfirmationGrace = grace
			eppCfg.FlowControlConfig.Controller.EvictionConfirmationGrace = grace
		}
	}

	fc := fccontroller.NewFlowController(fcCtx, poolName, ctrlCfg, deps)
	admission := requestcontrol.NewFlowControlAdmissionController(fc, poolName, endpointCandidates)
	rt := &flowControlRuntime{
		cancel:     cancel,
		registry:   registry,
		controller: fc,
		admission:  admission,
		evictor:    requestEvictor,
		bandPlane:  bandPlane,
	}
	rt.refs.Store(1)
	if bandPlane != nil {
		bandPlane.SetBackend(registry)
	}
	return rt
}

func (rt *flowControlRuntime) acquire() *flowControlRuntime {
	rt.refs.Add(1)
	return rt
}

func (rt *flowControlRuntime) release() {
	if rt == nil {
		return
	}
	if rt.refs.Add(-1) == 0 {
		rt.retireOnce.Do(func() {
			if rt.bandPlane != nil {
				rt.bandPlane.DetachBackend(rt.registry)
			}
			if rt.cancel != nil {
				rt.cancel()
			}
		})
	}
}

func (rt *flowControlRuntime) attachToSnapshot(snap *RuntimeSnapshot) {
	if rt == nil || snap == nil {
		return
	}
	prev := snap.onRetire
	snap.onRetire = func() {
		if prev != nil {
			prev()
		}
		rt.release()
	}
}

func (rt *flowControlRuntime) activeEvictor(eppCfg *config.Config) *fceviction.RequestEvictor {
	if rt == nil || eppCfg == nil || eppCfg.FlowControlConfig == nil || !eppCfg.FlowControlConfig.Controller.EnableEviction {
		return nil
	}
	return rt.evictor
}

func (rt *flowControlRuntime) update(eppCfg *config.Config, opts *runserver.Options) (*fceviction.RequestEvictor, error) {
	ctrlCfg := eppCfg.FlowControlConfig.Controller.Clone()
	deps := fccontroller.UpdateDeps{
		SaturationDetector:  eppCfg.SaturationDetector,
		UsageLimitPolicy:    eppCfg.FlowControlConfig.UsageLimitPolicy,
		BandSelectionPolicy: eppCfg.FlowControlConfig.BandSelectionPolicy,
	}
	var activeEvictor *fceviction.RequestEvictor
	if ctrlCfg.EnableEviction {
		if rt.evictor == nil {
			evictor, err := buildRequestEvictor()
			if err != nil {
				setupLog.Error(err, "Failed to build eviction plumbing; in-flight eviction disabled")
			} else {
				rt.evictor = evictor
			}
		}
		if rt.evictor != nil {
			activeEvictor = rt.evictor
			deps.InFlightEvictor = rt.evictor
			ctrlCfg.EvictionConfirmationGrace = deriveEvictionConfirmationGrace(eppCfg.SaturationDetector, opts)
		}
	}
	if err := rt.registry.UpdateConfig(eppCfg.FlowControlConfig.Registry); err != nil {
		return nil, err
	}
	if err := rt.controller.UpdateConfig(ctrlCfg, deps); err != nil {
		return nil, err
	}
	return activeEvictor, nil
}

// ConfigManager executes serialized four-stage reload transactions
// (Stage -> WarmAndVerify -> Commit -> ReferenceCountedRetire).
type ConfigManager struct {
	mu               sync.Mutex
	runner           *Runner
	opts             *runserver.Options
	ds               datastore.Datastore
	poolNamespace    string
	poolName         string
	baseReqCtrl      *requestcontrol.Config
	readinessTimeout time.Duration

	lastFailedHash    [sha256.Size]byte
	hasLastFailedHash bool
}

func newConfigManager(
	r *Runner,
	opts *runserver.Options,
	ds datastore.Datastore,
	poolNamespace, poolName string,
	baseReqCtrl *requestcontrol.Config,
) *ConfigManager {
	return &ConfigManager{
		runner:           r,
		opts:             opts,
		ds:               ds,
		poolNamespace:    poolNamespace,
		poolName:         poolName,
		baseReqCtrl:      baseReqCtrl,
		readinessTimeout: defaultReloadReadinessTimeout,
	}
}

// Reload validates, warms, and atomically commits candidate configuration bytes.
func (cm *ConfigManager) Reload(ctx context.Context, content []byte) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	logger := log.FromContext(ctx).WithName("config-reload")
	fullHash, shortHash := hashConfigContent(content)
	active := cm.runner.runtimeState.Current()

	if active != nil && fullHash == active.FullHash {
		cm.hasLastFailedHash = false
		if cm.runner.runtimeState.MarkInSync() {
			metrics.SetConfigInSync(true)
			logger.Info("Configuration file matches active generation; sync restored",
				"generation", active.Generation, "contentHash", active.ContentHash)
		}
		return nil
	}
	if cm.hasLastFailedHash && fullHash == cm.lastFailedHash {
		return errors.New("configuration matches previous failed candidate")
	}

	start := time.Now()
	fail := func(result string, err error) error {
		elapsed := time.Since(start)
		now := time.Now()
		cm.lastFailedHash = fullHash
		cm.hasLastFailedHash = true
		cm.runner.runtimeState.RecordFailure(result, err, now)
		metrics.RecordConfigReloadFailure(result, elapsed)
		logger.Error(err, "Configuration reload rejected; continuing with active generation",
			"result", result,
			"candidateHash", shortHash,
			"activeGeneration", active.Generation,
			"activeHash", active.ContentHash)
		return err
	}

	if len(bytes.TrimSpace(content)) == 0 {
		return fail(metrics.ConfigReloadResultInvalid, errors.New("configuration file is empty"))
	}

	rawConfig, featureGates, err := loader.LoadRawConfig(content, logger, cm.opts.FeatureGates...)
	if err != nil {
		return fail(metrics.ConfigReloadResultInvalid, err)
	}

	candidateBootstrap := extractBootstrapSpec(rawConfig, featureGates)
	if err := checkBootstrapInvariants(active.BootstrapSpec, candidateBootstrap); err != nil {
		return fail(metrics.ConfigReloadResultBootstrapOnly, err)
	}

	var activeKVSources []*srckvevents.Source
	seenKVSource := make(map[*srckvevents.Source]bool)
	for _, entry := range active.ManagedPlugins {
		if entry == nil {
			continue
		}
		if kvSrc, ok := entry.Plugin.(*srckvevents.Source); ok && !seenKVSource[kvSrc] {
			seenKVSource[kvSrc] = true
			kvSrc.BeginConsumerStage()
			activeKVSources = append(activeKVSources, kvSrc)
		}
	}
	kvCommitted := false
	defer func() {
		if !kvCommitted {
			for _, kvSrc := range activeKVSources {
				kvSrc.AbortConsumerStage()
			}
		}
	}()

	nextGen := active.Generation + 1
	staged, err := cm.runner.compilePhaseTwo(
		cm.runner.servingCtx,
		rawConfig,
		featureGates,
		fullHash,
		shortHash,
		nextGen,
		active.ManagedPlugins,
		cm.opts.RefreshMetricsInterval,
		cm.ds,
		cm.baseReqCtrl,
	)
	if err != nil {
		if errors.Is(err, ErrBootstrapOnlyChange) {
			return fail(metrics.ConfigReloadResultBootstrapOnly, err)
		}
		return fail(metrics.ConfigReloadResultInvalid, err)
	}
	if err := validateGenerationPostPhaseTwo(staged, cm.opts, cm.poolNamespace); err != nil {
		staged.stagePool.Abort()
		return fail(metrics.ConfigReloadResultInvalid, err)
	}

	dlChanged := staged.dataLayerSpec != active.DataLayerSpec
	var dlPlan *datalayer.CompiledPlan
	var candidatePeerDisc fwkdl.PeerDiscovery
	if !staged.bootstrapSpec.endpointDiscoveryEnabled {
		candidatePeerDisc, _ = resolvePeerDiscoveryFromHandle(staged.effectiveConfig, staged.handle, cm.poolNamespace)
	}
	if dlChanged && cm.runner.dlRuntime != nil {
		ownerToken := func(name string) string {
			return pluginCoreToken(staged.handle.Plugin(name), staged.stagePool)
		}
		dlPlan, err = cm.runner.dlRuntime.Compile(staged.eppCfg.DataConfig, staged.pendingRegs, logger, ownerToken)
		if err != nil {
			staged.stagePool.Abort()
			return fail(metrics.ConfigReloadResultInvalid, err)
		}
	}

	// Stage 2: WarmAndVerify.
	if err := checkAppProtocolSupport(logger, cm.ds, staged.supporters); err != nil {
		staged.stagePool.Abort()
		return fail(metrics.ConfigReloadResultInvalid, err)
	}
	var stagedPeers *stagedPeerDiscovery
	if dlChanged && cm.runner.peerDiscoveryCtrl != nil {
		stagedPeers, err = cm.runner.peerDiscoveryCtrl.stage(ctx, candidatePeerDisc, cm.readinessTimeout)
		if err != nil {
			staged.stagePool.Abort()
			if errors.Is(err, context.DeadlineExceeded) {
				return fail(metrics.ConfigReloadResultReadinessTimeout, err)
			}
			return fail(metrics.ConfigReloadResultInvalid, err)
		}
	}
	peersCommitted := false
	defer func() {
		if !peersCommitted {
			stagedPeers.abort()
		}
	}()

	if dlPlan != nil {
		if err := cm.runner.dlRuntime.WarmAndVerifyPlan(ctx, dlPlan, cm.readinessTimeout); err != nil {
			staged.stagePool.Abort()
			if errors.Is(err, context.DeadlineExceeded) {
				return fail(metrics.ConfigReloadResultReadinessTimeout, err)
			}
			return fail(metrics.ConfigReloadResultInvalid, err)
		}
	}
	if err := waitForPluginReadiness(ctx, staged.stagePool.NewlyCreatedPlugins(), cm.readinessTimeout); err != nil {
		if dlPlan != nil {
			cm.runner.dlRuntime.AbortPlan(dlPlan)
		}
		staged.stagePool.Abort()
		return fail(metrics.ConfigReloadResultReadinessTimeout, err)
	}

	// Stage 3: Commit.
	committedManaged, diff := staged.stagePool.Commit()

	if len(activeKVSources) > 0 {
		retainedOwners := make(map[fwkplugin.TypedName]bool, len(committedManaged))
		for name, mp := range committedManaged {
			if prev := active.ManagedPlugins[name]; prev != nil && mp.Core != nil && mp.Core == prev.Core {
				retainedOwners[mp.Plugin.TypedName()] = true
			}
		}
		for _, kvSrc := range activeKVSources {
			kvSrc.CommitConsumerStage(retainedOwners)
		}
	}
	kvCommitted = true

	if stagedPeers != nil {
		stagedPeers.commit(staged.handle.CrossReplicaSyncer())
	}
	peersCommitted = true

	if dlPlan != nil {
		if err := cm.runner.dlRuntime.CommitPlan(cm.runner.servingCtx, dlPlan, logger); err != nil {
			logger.Error(err, "Failed to commit datalayer reconfiguration")
		}
	}

	scheduler := scheduling.NewSchedulerWithConfig(staged.eppCfg.SchedulerConfig)
	var admissionController requestcontrol.AdmissionController
	var evictLookup handlers.EvictChannelLookup
	var activeEvictor *fceviction.RequestEvictor
	var snapFlowControl *flowControlRuntime
	if staged.featureGates[flowcontrol.FeatureGate] {
		if cm.runner.activeFlowControl == nil {
			fcRt := newFlowControlRuntime(
				cm.runner.servingCtx,
				cm.poolName,
				cm.opts,
				staged.eppCfg,
				cm.runner.endpointCandidates,
				cm.runner.bandControlPlane,
			)
			cm.runner.activeFlowControl = fcRt
			snapFlowControl = fcRt
			activeEvictor = fcRt.activeEvictor(staged.eppCfg)
		} else {
			fcRt := cm.runner.activeFlowControl
			if staged.flowControlSpec != active.FlowControlSpec {
				ev, err := fcRt.update(staged.eppCfg, cm.opts)
				if err != nil {
					logger.Error(err, "Failed to update flow control runtime in place")
				}
				activeEvictor = ev
			} else {
				activeEvictor = fcRt.activeEvictor(staged.eppCfg)
			}
			snapFlowControl = fcRt.acquire()
		}
		admissionController = cm.runner.activeFlowControl.admission
		cm.runner.activeAdmissionController = admissionController
		cm.runner.activeRequestEvictor = activeEvictor
		if activeEvictor != nil {
			evictLookup = activeEvictor.EvictionRegistry()
		}
	} else {
		if cm.runner.activeFlowControl != nil {
			if cm.runner.bandControlPlane != nil {
				cm.runner.bandControlPlane.SetBackend(nil)
			}
			cm.runner.activeFlowControl = nil
		}
		admissionController = requestcontrol.NewLegacyAdmissionController(staged.eppCfg.SaturationDetector, cm.runner.endpointCandidates)
		cm.runner.activeAdmissionController = admissionController
		cm.runner.activeRequestEvictor = nil
	}

	director := requestcontrol.NewDirectorWithConfig(
		cm.ds,
		scheduler,
		admissionController,
		cm.runner.endpointCandidates,
		staged.reqCtrlCfg,
		cm.poolName,
	)
	if activeEvictor != nil {
		director.SetRequestEvictor(activeEvictor)
	}

	now := time.Now()
	nextSnap := newRuntimeSnapshot()
	snapFlowControl.attachToSnapshot(nextSnap)
	nextSnap.Generation = nextGen
	nextSnap.FullHash = fullHash
	nextSnap.ContentHash = shortHash
	nextSnap.LoadedAt = now
	nextSnap.EffectiveConfig = staged.effectiveConfig
	nextSnap.FeatureGates = staged.featureGates
	nextSnap.BootstrapSpec = staged.bootstrapSpec
	nextSnap.FlowControlSpec = staged.flowControlSpec
	nextSnap.DataLayerSpec = staged.dataLayerSpec
	nextSnap.Handle = staged.handle
	nextSnap.ManagedPlugins = committedManaged
	nextSnap.Director = director
	nextSnap.Scheduler = scheduler
	nextSnap.SchedulerConfig = staged.eppCfg.SchedulerConfig
	nextSnap.ParserRegistry = staged.eppCfg.ParserRegistry
	nextSnap.Responders = staged.reqCtrlCfg.Responders()
	nextSnap.EvictionLookup = evictLookup
	nextSnap.Supporters = staged.supporters
	nextSnap.ReadinessCheckers = staged.readinessCheckers

	cm.runner.schedulerConfig = staged.eppCfg.SchedulerConfig
	cm.runner.parserRegistry = staged.eppCfg.ParserRegistry
	cm.runner.runtimeState.Swap(nextSnap)
	cm.hasLastFailedHash = false

	elapsed := now.Sub(start)
	metrics.RecordConfigReloadSuccess(nextSnap.Generation, nextSnap.ContentHash, elapsed, now)
	logger.Info("Reloaded EPP configuration",
		"generation", nextSnap.Generation,
		"contentHash", nextSnap.ContentHash,
		"duration", elapsed,
		"scheduler-config", nextSnap.SchedulerConfig,
		"reusedPlugins", diff.Reused,
		"reloadedPlugins", diff.Reloaded,
		"addedPlugins", diff.Added,
		"removedPlugins", diff.Removed,
	)
	return nil
}

// OnReadError records a configuration file read failure.
func (cm *ConfigManager) OnReadError(err error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.hasLastFailedHash = false
	now := time.Now()
	cm.runner.runtimeState.RecordFailure(metrics.ConfigReloadResultReadError, err, now)
	metrics.RecordConfigReloadFailure(metrics.ConfigReloadResultReadError, 0)
	setupLog.Error(err, "Failed to read configuration file during watch")
}

// OnWatchError records an fsnotify watcher error.
func (cm *ConfigManager) OnWatchError(err error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	metrics.RecordConfigReloadAttempt(metrics.ConfigReloadResultWatchError, 0)
	setupLog.Error(err, "Configuration watcher reported filesystem error")
}

func (r *Runner) initRuntimeState(
	servingCtx context.Context,
	opts *runserver.Options,
	ds datastore.Datastore,
	poolNamespace, poolName string,
	director *requestcontrol.Director,
	scheduler *scheduling.Scheduler,
	evictLookup handlers.EvictChannelLookup,
	extraCheckers ...fwkplugin.ReadinessChecker,
) {
	initSnap := newRuntimeSnapshot()
	if r.activeFlowControl != nil {
		r.activeFlowControl.attachToSnapshot(initSnap)
	}
	initSnap.Generation = 1
	initSnap.FullHash = r.initialStaged.fullHash
	initSnap.ContentHash = r.initialStaged.contentHash
	initSnap.LoadedAt = time.Now()
	initSnap.EffectiveConfig = r.initialStaged.effectiveConfig
	initSnap.FeatureGates = r.initialStaged.featureGates
	initSnap.BootstrapSpec = r.initialStaged.bootstrapSpec
	initSnap.FlowControlSpec = r.initialStaged.flowControlSpec
	initSnap.DataLayerSpec = r.initialStaged.dataLayerSpec
	initSnap.Handle = r.initialStaged.handle
	initSnap.ManagedPlugins = r.initialManaged
	initSnap.Director = director
	initSnap.Scheduler = scheduler
	initSnap.SchedulerConfig = r.schedulerConfig
	initSnap.ParserRegistry = r.parserRegistry
	initSnap.Responders = r.requestControlConfig.Responders()
	initSnap.EvictionLookup = evictLookup
	initSnap.Supporters = r.initialStaged.supporters
	initSnap.ReadinessCheckers = r.initialStaged.readinessCheckers

	r.runtimeState = newRuntimeState(initSnap, r.metricsMgr, opts.WatchConfigFile, extraCheckers...)
	r.PluginHandle = r.runtimeState.DynamicHandle(servingCtx)
	r.configMgr = newConfigManager(r, opts, ds, poolNamespace, poolName, r.baseRequestControlConfig)
	metrics.InitConfigReloadMetrics(initSnap.ContentHash)
}

func (r *Runner) buildConfigWatcher(opts *runserver.Options, watcherOpts ...config.WatcherOption) (*config.FileWatcher, error) {
	allOpts := append([]config.WatcherOption{
		config.WithInitialContent(r.initialConfigBytes, r.initialConfigFileExisted),
	}, watcherOpts...)
	return config.NewFileWatcher(opts.ConfigFile, config.WatcherHandler{
		OnChange: func(ctx context.Context, content []byte) {
			_ = r.configMgr.Reload(ctx, content)
		},
		OnReadError:  r.configMgr.OnReadError,
		OnWatchError: r.configMgr.OnWatchError,
	}, allOpts...)
}
