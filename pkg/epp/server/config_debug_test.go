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

package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	configapiv1 "github.com/llm-d/llm-d-router/apix/config/v1"
)

type stubConfigStateProvider struct {
	snap ConfigDebugSnapshot
}

func (s stubConfigStateProvider) ConfigDebugSnapshot() ConfigDebugSnapshot {
	return s.snap
}

type stubMetricsRegistrar struct {
	handlers map[string]http.Handler
}

func (s *stubMetricsRegistrar) AddMetricsServerExtraHandler(path string, handler http.Handler) error {
	if s.handlers == nil {
		s.handlers = make(map[string]http.Handler)
	}
	s.handlers[path] = handler
	return nil
}

func TestConfigDebugHandlerServesSanitizedConfig(t *testing.T) {
	withFrozenNow(t, time.Date(2026, 11, 25, 6, 0, 0, 0, time.UTC))

	provider := stubConfigStateProvider{
		snap: ConfigDebugSnapshot{
			Generation:       3,
			ContentHash:      "abcdef012345",
			LoadedAt:         "2026-11-25T05:59:00Z",
			InSync:           false,
			WatchEnabled:     true,
			LastReloadResult: "bootstrap_only",
			LastError:        "configuration change requires EPP restart: metrics.requestTPOTBuckets",
			LastErrorAt:      "2026-11-25T05:59:30Z",
			EffectiveConfig: &configapiv1.EndpointPickerConfig{
				Plugins: []configapiv1.PluginSpec{
					{
						Name:       "redis-syncer",
						Type:       "redis-syncer",
						Parameters: json.RawMessage(`{"address":"127.0.0.1:6379","passwordEnv":"REDIS_PW","password":"inline-secret","maxPrefixBlocksToMatch":64}`),
					},
				},
			},
			Plugins: []PluginDebugSummary{
				{Name: "redis-syncer", Type: "redis-syncer", Origin: "reused", SinceGeneration: 1},
			},
		},
	}

	reg := &stubMetricsRegistrar{}
	require.NoError(t, SetupConfigDebugHandler(reg, provider))
	require.Contains(t, reg.handlers, ConfigDebugPath)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, ConfigDebugPath, nil)
	reg.handlers[ConfigDebugPath].ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))

	var decoded ConfigDebugSnapshot
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &decoded))
	assert.Equal(t, uint64(3), decoded.Generation)
	assert.Equal(t, "abcdef012345", decoded.ContentHash)
	assert.False(t, decoded.InSync)
	assert.True(t, decoded.WatchEnabled)
	assert.Equal(t, "bootstrap_only", decoded.LastReloadResult)
	require.NotNil(t, decoded.EffectiveConfig)
	require.Len(t, decoded.EffectiveConfig.Plugins, 1)

	var params map[string]any
	require.NoError(t, json.Unmarshal(decoded.EffectiveConfig.Plugins[0].Parameters, &params))
	assert.Equal(t, "[REDACTED]", params["password"])
	assert.Equal(t, "REDIS_PW", params["passwordEnv"])
	assert.InDelta(t, 64.0, params["maxPrefixBlocksToMatch"], 0)
}

func TestConfigDebugHandlerRejectsNonGetAndNilWiring(t *testing.T) {
	provider := stubConfigStateProvider{}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, ConfigDebugPath, nil)
	NewConfigDebugHandler(provider).ServeHTTP(rec, req)
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	assert.Equal(t, http.MethodGet, rec.Header().Get("Allow"))

	require.Error(t, SetupConfigDebugHandler(nil, provider))
	require.Error(t, SetupConfigDebugHandler(&stubMetricsRegistrar{}, nil))
}
