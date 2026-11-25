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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	configapiv1 "github.com/llm-d/llm-d-router/apix/config/v1"
)

// ConfigDebugPath is the metrics/admin HTTP endpoint serving the active in-memory configuration.
const ConfigDebugPath = "/debug/config"

// PluginDebugSummary describes an active plugin instance in ConfigDebugSnapshot.
type PluginDebugSummary struct {
	Name            string `json:"name"`
	Type            string `json:"type"`
	Origin          string `json:"origin"`
	SinceGeneration uint64 `json:"sinceGeneration"`
}

// ConfigDebugSnapshot is the JSON payload served by GET /debug/config.
type ConfigDebugSnapshot struct {
	Timestamp        string                            `json:"timestamp"`
	Generation       uint64                            `json:"generation"`
	ContentHash      string                            `json:"contentHash"`
	LoadedAt         string                            `json:"loadedAt"`
	InSync           bool                              `json:"inSync"`
	WatchEnabled     bool                              `json:"watchEnabled"`
	LastReloadResult string                            `json:"lastReloadResult,omitempty"`
	LastError        string                            `json:"lastError,omitempty"`
	LastErrorAt      string                            `json:"lastErrorAt,omitempty"`
	EffectiveConfig  *configapiv1.EndpointPickerConfig `json:"effectiveConfig,omitempty"`
	Plugins          []PluginDebugSummary              `json:"plugins"`
}

// ConfigStateProvider supplies the active configuration debug snapshot.
type ConfigStateProvider interface {
	ConfigDebugSnapshot() ConfigDebugSnapshot
}

// SetupConfigDebugHandler registers GET /debug/config on the metrics/admin server.
func SetupConfigDebugHandler(registrar MetricsHandlerRegistrar, provider ConfigStateProvider) error {
	if registrar == nil {
		return errors.New("metrics handler registrar is not configured")
	}
	if provider == nil {
		return errors.New("config state provider is not configured")
	}
	return registrar.AddMetricsServerExtraHandler(ConfigDebugPath, NewConfigDebugHandler(provider))
}

// NewConfigDebugHandler returns an HTTP handler serving GET /debug/config.
func NewConfigDebugHandler(provider ConfigStateProvider) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if provider == nil {
			http.Error(w, "config state provider is not configured", http.StatusInternalServerError)
			return
		}

		snap := provider.ConfigDebugSnapshot()
		if snap.Timestamp == "" {
			snap.Timestamp = nowFunc().UTC().Format(time.RFC3339Nano)
		}
		snap.EffectiveConfig = sanitizeConfigForDebug(snap.EffectiveConfig)
		if snap.Plugins == nil {
			snap.Plugins = []PluginDebugSummary{}
		}

		payload, err := json.Marshal(snap)
		if err != nil {
			http.Error(w, fmt.Sprintf("failed to encode config debug state: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	})
}

var sensitiveParamKeys = map[string]struct{}{
	"password":      {},
	"secret":        {},
	"clientsecret":  {},
	"client_secret": {},
	"accesstoken":   {},
	"access_token":  {},
	"bearertoken":   {},
	"bearer_token":  {},
	"apikey":        {},
	"api_key":       {},
	"privatekey":    {},
	"private_key":   {},
}

func sanitizeConfigForDebug(cfg *configapiv1.EndpointPickerConfig) *configapiv1.EndpointPickerConfig {
	if cfg == nil {
		return nil
	}
	copied := cfg.DeepCopy()
	for i := range copied.Plugins {
		if len(copied.Plugins[i].Parameters) == 0 {
			continue
		}
		copied.Plugins[i].Parameters = redactJSONValueBytes(copied.Plugins[i].Parameters)
	}
	return copied
}

func redactJSONValueBytes(raw json.RawMessage) json.RawMessage {
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return raw
	}
	redacted, changed := redactJSONNode(parsed)
	if !changed {
		return raw
	}
	out, err := json.Marshal(redacted)
	if err != nil {
		return raw
	}
	return out
}

func redactJSONNode(v any) (any, bool) {
	switch node := v.(type) {
	case map[string]any:
		changed := false
		for k, val := range node {
			if _, sensitive := sensitiveParamKeys[strings.ToLower(k)]; sensitive {
				if val != nil {
					node[k] = "[REDACTED]"
					changed = true
				}
				continue
			}
			next, subChanged := redactJSONNode(val)
			if subChanged {
				node[k] = next
				changed = true
			}
		}
		return node, changed
	case []any:
		changed := false
		for i, elem := range node {
			next, subChanged := redactJSONNode(elem)
			if subChanged {
				node[i] = next
				changed = true
			}
		}
		return node, changed
	default:
		return v, false
	}
}
