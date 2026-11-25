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
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	compbasemetrics "k8s.io/component-base/metrics"

	metricsutil "github.com/llm-d/llm-d-router/pkg/common/observability/metrics"
)

// Outcome label values for llm_d_epp_config_reload_total and
// llm_d_epp_config_reload_duration_seconds.
const (
	ConfigReloadResultSuccess          = "success"
	ConfigReloadResultInvalid          = "invalid"
	ConfigReloadResultBootstrapOnly    = "bootstrap_only"
	ConfigReloadResultReadError        = "read_error"
	ConfigReloadResultWatchError       = "watch_error"
	ConfigReloadResultReadinessTimeout = "readiness_timeout"
)

var (
	configInfoMu sync.Mutex

	llmdConfigReloadTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Subsystem: LLMDRouterEndpointPickerSubsystem,
			Name:      "config_reload_total",
			Help:      metricsutil.HelpMsgWithStability("Total number of configuration reload attempts partitioned by outcome.", compbasemetrics.ALPHA),
		},
		[]string{"result"},
	)

	llmdConfigReloadDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Subsystem: LLMDRouterEndpointPickerSubsystem,
			Name:      "config_reload_duration_seconds",
			Help:      metricsutil.HelpMsgWithStability("Duration of configuration reload attempts in seconds.", compbasemetrics.ALPHA),
			Buckets:   metricsutil.GeneralLatencyBuckets,
		},
		[]string{"result"},
	)

	llmdConfigActiveGeneration = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Subsystem: LLMDRouterEndpointPickerSubsystem,
			Name:      "config_active_generation",
			Help:      metricsutil.HelpMsgWithStability("Monotonic generation number of the active EPP configuration, starting at 1 at startup.", compbasemetrics.ALPHA),
		},
	)

	llmdConfigInSync = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Subsystem: LLMDRouterEndpointPickerSubsystem,
			Name:      "config_in_sync",
			Help:      metricsutil.HelpMsgWithStability("1 when the latest observed configuration file matches the active in-memory configuration, 0 when the latest reload attempt failed.", compbasemetrics.ALPHA),
		},
	)

	llmdConfigLastReloadSuccessTimestamp = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Subsystem: LLMDRouterEndpointPickerSubsystem,
			Name:      "config_last_reload_success_timestamp_seconds",
			Help:      metricsutil.HelpMsgWithStability("Unix timestamp in seconds of the most recent committed configuration reload, or 0 before any reload commits.", compbasemetrics.ALPHA),
		},
	)

	llmdConfigInfo = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Subsystem: LLMDRouterEndpointPickerSubsystem,
			Name:      "config_info",
			Help:      metricsutil.HelpMsgWithStability("Active configuration metadata with value 1 for the active generation and 12-character SHA-256 content hash.", compbasemetrics.ALPHA),
		},
		[]string{"generation", "content_hash"},
	)
)

// InitConfigReloadMetrics initializes configuration reload series at startup.
func InitConfigReloadMetrics(contentHash string) {
	for _, result := range []string{
		ConfigReloadResultSuccess,
		ConfigReloadResultInvalid,
		ConfigReloadResultBootstrapOnly,
		ConfigReloadResultReadError,
		ConfigReloadResultWatchError,
		ConfigReloadResultReadinessTimeout,
	} {
		llmdConfigReloadTotal.WithLabelValues(result)
	}
	llmdConfigActiveGeneration.Set(1)
	llmdConfigInSync.Set(1)
	llmdConfigLastReloadSuccessTimestamp.Set(0)
	SetConfigInfo(1, contentHash)
}

// RecordConfigReloadAttempt records one configuration reload attempt under result.
func RecordConfigReloadAttempt(result string, duration time.Duration) {
	llmdConfigReloadTotal.WithLabelValues(result).Inc()
	llmdConfigReloadDuration.WithLabelValues(result).Observe(duration.Seconds())
}

// RecordConfigReloadSuccess records a committed configuration reload.
func RecordConfigReloadSuccess(generation uint64, contentHash string, duration time.Duration, now time.Time) {
	RecordConfigReloadAttempt(ConfigReloadResultSuccess, duration)
	llmdConfigActiveGeneration.Set(float64(generation))
	llmdConfigInSync.Set(1)
	llmdConfigLastReloadSuccessTimestamp.Set(float64(now.UnixNano()) / 1e9)
	SetConfigInfo(generation, contentHash)
}

// RecordConfigReloadFailure records a failed configuration reload and marks the
// active configuration out of sync with disk.
func RecordConfigReloadFailure(result string, duration time.Duration) {
	RecordConfigReloadAttempt(result, duration)
	llmdConfigInSync.Set(0)
}

// SetConfigInSync sets whether the latest observed file matches the active configuration.
func SetConfigInSync(inSync bool) {
	if inSync {
		llmdConfigInSync.Set(1)
		return
	}
	llmdConfigInSync.Set(0)
}

// SetConfigInfo publishes the single active (generation, content_hash) series.
func SetConfigInfo(generation uint64, contentHash string) {
	configInfoMu.Lock()
	defer configInfoMu.Unlock()
	llmdConfigInfo.Reset()
	llmdConfigInfo.WithLabelValues(strconv.FormatUint(generation, 10), contentHash).Set(1)
}

func resetConfigReloadMetrics() {
	configInfoMu.Lock()
	llmdConfigInfo.Reset()
	configInfoMu.Unlock()
	llmdConfigReloadTotal.Reset()
	llmdConfigReloadDuration.Reset()
	llmdConfigActiveGeneration.Set(0)
	llmdConfigInSync.Set(0)
	llmdConfigLastReloadSuccessTimestamp.Set(0)
}
