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

package loader

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

type poolTestPlugin struct {
	typedName fwkplugin.TypedName
	ctx       context.Context
	closed    atomic.Bool
	threshold float64
}

func (p *poolTestPlugin) TypedName() fwkplugin.TypedName { return p.typedName }

func (p *poolTestPlugin) Close() error {
	p.closed.Store(true)
	return nil
}

func registerPoolTestPlugins(t *testing.T) (string, string) {
	t.Helper()
	const (
		leafType   = "pool-test-leaf"
		parentType = "pool-test-parent"
	)
	fwkplugin.Register(leafType, fwkplugin.StabilityBeta, func(name string, params *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
		var cfg struct {
			Threshold float64 `json:"threshold"`
			Profile   string  `json:"profile"`
		}
		if params != nil {
			if err := params.Decode(&cfg); err != nil {
				return nil, err
			}
		}
		if cfg.Profile != "" {
			if err := fwkplugin.ValidateProfileName(handle, cfg.Profile); err != nil {
				return nil, err
			}
		}
		gauge := prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "pool_test_leaf_threshold",
			Help:        "Configured threshold for pool test leaf.",
			ConstLabels: prometheus.Labels{"plugin": name},
		})
		gauge.Set(cfg.Threshold)
		if handle != nil && handle.Metrics() != nil {
			if err := handle.Metrics().Register(gauge); err != nil {
				return nil, err
			}
		}
		var ctx context.Context
		if handle != nil {
			ctx = handle.Context()
		}
		return &poolTestPlugin{
			typedName: fwkplugin.TypedName{Type: leafType, Name: name},
			ctx:       ctx,
			threshold: cfg.Threshold,
		}, nil
	})
	fwkplugin.Register(parentType, fwkplugin.StabilityBeta, func(name string, params *json.Decoder, handle fwkplugin.Handle) (fwkplugin.Plugin, error) {
		var cfg struct {
			Dep string `json:"dep"`
		}
		if params != nil {
			if err := params.Decode(&cfg); err != nil {
				return nil, err
			}
		}
		if cfg.Dep != "" && handle != nil {
			_ = handle.Plugin(cfg.Dep)
		}
		var ctx context.Context
		if handle != nil {
			ctx = handle.Context()
		}
		return &poolTestPlugin{
			typedName: fwkplugin.TypedName{Type: parentType, Name: name},
			ctx:       ctx,
		}, nil
	})
	t.Cleanup(func() {
		delete(fwkplugin.Registry, leafType)
		delete(fwkplugin.RegistryMetadata, leafType)
		delete(fwkplugin.Registry, parentType)
		delete(fwkplugin.RegistryMetadata, parentType)
	})
	return leafType, parentType
}

func TestStagePoolReuseReloadAndOutOfOrderRetire(t *testing.T) {
	leafType, parentType := registerPoolTestPlugins(t)
	promReg := prometheus.NewRegistry()
	metricsMgr := NewMetricsManager(promReg)

	// Generation 1: instantiate leaf and parent.
	h1 := fwkplugin.NewEppHandle(t.Context(), nil, fwkplugin.WithSchedulingProfileNames(sets.New("default")))
	pool1 := NewStagePool(t.Context(), 1, nil, metricsMgr.BeginStage())
	leaf1Raw, err := pool1.Resolve("leaf", leafType, json.RawMessage(`{"threshold":0.5,"profile":"default"}`), h1)
	require.NoError(t, err)
	h1.AddPlugin("leaf", leaf1Raw)
	parent1Raw, err := pool1.Resolve("parent", parentType, json.RawMessage(`{"dep":"leaf"}`), h1)
	require.NoError(t, err)
	h1.AddPlugin("parent", parent1Raw)
	gen1, diff1 := pool1.Commit()
	assert.Equal(t, []string{"leaf", "parent"}, diff1.Added)

	leaf1 := leaf1Raw.(*poolTestPlugin)
	parent1 := parent1Raw.(*poolTestPlugin)

	// Generation 2: reordered JSON keys with identical values must reuse exact pointers.
	h2 := fwkplugin.NewEppHandle(t.Context(), nil, fwkplugin.WithSchedulingProfileNames(sets.New("default")))
	pool2 := NewStagePool(t.Context(), 2, gen1, metricsMgr.BeginStage())
	leaf2Raw, err := pool2.Resolve("leaf", leafType, json.RawMessage(`{"profile":"default","threshold":0.5}`), h2)
	require.NoError(t, err)
	h2.AddPlugin("leaf", leaf2Raw)
	parent2Raw, err := pool2.Resolve("parent", parentType, json.RawMessage(`{"dep":"leaf"}`), h2)
	require.NoError(t, err)
	h2.AddPlugin("parent", parent2Raw)
	gen2, diff2 := pool2.Commit()
	assert.Same(t, leaf1Raw, leaf2Raw)
	assert.Same(t, parent1Raw, parent2Raw)
	assert.Equal(t, []string{"leaf", "parent"}, diff2.Reused)

	// Generation 3: update leaf threshold -> leaf AND dependent parent must rebuild,
	// while out-of-order retirement of Gen 2 before Gen 1 must NOT cancel leaf1 prematurely!
	h3 := fwkplugin.NewEppHandle(t.Context(), nil, fwkplugin.WithSchedulingProfileNames(sets.New("default")))
	pool3 := NewStagePool(t.Context(), 3, gen2, metricsMgr.BeginStage())
	leaf3Raw, err := pool3.Resolve("leaf", leafType, json.RawMessage(`{"threshold":0.9,"profile":"default"}`), h3)
	require.NoError(t, err)
	h3.AddPlugin("leaf", leaf3Raw)
	parent3Raw, err := pool3.Resolve("parent", parentType, json.RawMessage(`{"dep":"leaf"}`), h3)
	require.NoError(t, err)
	h3.AddPlugin("parent", parent3Raw)
	gen3, diff3 := pool3.Commit()
	assert.NotSame(t, leaf1Raw, leaf3Raw)
	assert.NotSame(t, parent1Raw, parent3Raw)
	assert.Equal(t, []string{"leaf", "parent"}, diff3.Reloaded)

	// Verify delegatingCollector atomically exposes the updated 0.9 gauge without collision.
	families, err := promReg.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	assert.InDelta(t, 0.9, families[0].GetMetric()[0].GetGauge().GetValue(), 1e-9)

	// Retire Gen 2 first while Gen 1 is still serving a slow stream: leaf1 must stay alive.
	ReleaseManagedPlugins(gen2)
	assert.NoError(t, leaf1.ctx.Err(), "Gen 1 still holds a reference to leaf1's core")
	assert.False(t, leaf1.closed.Load())

	// Now Gen 1 finishes draining: leaf1's context cancels and Close() runs immediately,
	// while Gen 3's leaf3 stays alive.
	ReleaseManagedPlugins(gen1)
	assert.ErrorIs(t, leaf1.ctx.Err(), context.Canceled)
	assert.True(t, leaf1.closed.Load())
	assert.ErrorIs(t, parent1.ctx.Err(), context.Canceled)

	leaf3 := leaf3Raw.(*poolTestPlugin)
	assert.NoError(t, leaf3.ctx.Err())

	// Failed Stage 4 (e.g. profile "default" renamed so leaf validation fails) must abort cleanly
	// without perturbing Gen 3 or Prometheus metrics.
	h4 := fwkplugin.NewEppHandle(t.Context(), nil, fwkplugin.WithSchedulingProfileNames(sets.New("renamed-only")))
	pool4 := NewStagePool(t.Context(), 4, gen3, metricsMgr.BeginStage())
	_, err = pool4.Resolve("leaf", leafType, json.RawMessage(`{"threshold":0.9,"profile":"default"}`), h4)
	require.ErrorContains(t, err, "default")
	pool4.Abort()
	assert.NoError(t, leaf3.ctx.Err())

	// Retiring Gen 3 and pruning unreferenced metrics removes the delegator cleanly.
	ReleaseManagedPlugins(gen3)
	metricsMgr.PruneUnreferenced(nil)
	assert.ErrorIs(t, leaf3.ctx.Err(), context.Canceled)
	gatheredAfterPrune, err := promReg.Gather()
	require.NoError(t, err)
	assert.Empty(t, gatheredAfterPrune)
}
