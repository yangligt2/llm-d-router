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

package disaggregatedsetrollout

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
)

func TestRolloutScreenerReload_PreservesPodsAndRecomputesDistribution(t *testing.T) {
	handle := fwkplugin.NewEppHandle(t.Context(), nil)
	raw1, err := Factory("rollout", json.NewDecoder(strings.NewReader(`{
		"scope": {"labelSelector": "disaggregatedset.x-k8s.io/name=my-set"},
		"revisionGating": {
			"mode": "sum",
			"requiredRoles": ["prefill", "decode"],
			"revisionHeaderName": "x-rev-v1"
		}
	}`)), handle)
	require.NoError(t, err)
	c1 := raw1.(*Screener)

	seedPods(t, c1,
		readyPod("p1", "rev-a", "prefill"),
		readyPod("d1", "rev-a", "decode"),
		readyPod("p2", "rev-b", "prefill"),
		readyPod("d2", "rev-b", "decode"),
		readyPod("d3", "rev-b", "decode"),
	)

	// Changing labelSelector signals factory fallback.
	_, _, err = c1.Reload(json.NewDecoder(strings.NewReader(`{
		"scope": {"labelSelector": "disaggregatedset.x-k8s.io/name=other"},
		"revisionGating": {
			"mode": "sum",
			"requiredRoles": ["prefill", "decode"]
		}
	}`)), handle)
	require.ErrorIs(t, err, fwkplugin.ErrReloadFallbackToFactory)

	// Reloading mode from sum to max-role and updating revisionHeaderName shares rolloutCore
	// and recomputes distribution on commitFn without losing seeded Pods.
	raw2, commitFn, err := c1.Reload(json.NewDecoder(strings.NewReader(`{
		"scope": {"labelSelector": "disaggregatedset.x-k8s.io/name=my-set"},
		"revisionGating": {
			"mode": "max-role",
			"requiredRoles": ["prefill", "decode"],
			"revisionHeaderName": "x-rev-v2"
		}
	}`)), handle)
	require.NoError(t, err)
	require.NotNil(t, commitFn)
	c2 := raw2.(*Screener)

	assert.Same(t, c1.rolloutCore, c2.rolloutCore)
	assert.Equal(t, "x-rev-v2", c2.revisionHeaderName)

	c1.mu.RLock()
	assert.Equal(t, GatingModeSum, c1.mode, "before commitFn, core retains prior mode")
	c1.mu.RUnlock()

	commitFn()
	c2.mu.RLock()
	assert.Equal(t, GatingModeMaxRole, c2.mode)
	assert.Len(t, c2.pods, 5)
	c2.mu.RUnlock()
}
