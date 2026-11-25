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

package config

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
)

const (
	// MaxConfigFileSize caps configuration file reads at 4 MiB so misconfigured
	// binary or large-file mounts fail fast without unbounded allocation.
	MaxConfigFileSize = 4 << 20

	// DefaultReloadDebounce coalesces multi-step file writes and symlink swaps.
	DefaultReloadDebounce = 250 * time.Millisecond

	// DefaultMaxDebounceWait caps trailing debounce deferral under sustained
	// target-file write bursts.
	DefaultMaxDebounceWait = 2 * time.Second

	// DefaultReloadPollInterval is the fallback polling cadence when filesystem
	// notifications are missed (for example on network filesystems).
	DefaultReloadPollInterval = 30 * time.Second
)

// ReadConfigFileBounded reads path up to MaxConfigFileSize bytes.
func ReadConfigFileBounded(path string) ([]byte, error) {
	return ReadFileBounded(path, MaxConfigFileSize)
}

// ReadFileBounded reads path up to maxBytes bytes.
func ReadFileBounded(path string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = MaxConfigFileSize
	}
	cleanPath := filepath.Clean(path)
	f, err := os.Open(cleanPath) // #nosec G304 -- path is the operator-configured file path
	if err != nil {
		return nil, err
	}
	defer f.Close()

	if info, statErr := f.Stat(); statErr == nil && info.Mode().IsRegular() && info.Size() > maxBytes {
		return nil, fmt.Errorf("configuration file %q (%d bytes) exceeds %d-byte limit", cleanPath, info.Size(), maxBytes)
	}

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("configuration file %q exceeds %d-byte limit", cleanPath, maxBytes)
	}
	return data, nil
}

// WatcherHandler receives file content transitions and watcher errors from FileWatcher.
type WatcherHandler struct {
	OnChange     func(ctx context.Context, content []byte)
	OnReadError  func(err error)
	OnWatchError func(err error)
}

// WatcherOption configures a FileWatcher.
type WatcherOption func(*FileWatcher)

// WithDebounce sets the trailing debounce window for fsnotify events.
func WithDebounce(d time.Duration) WatcherOption {
	return func(w *FileWatcher) {
		if d > 0 {
			w.debounce = d
		}
	}
}

// WithMaxDebounceWait sets the maximum time a burst of events can defer a reload.
func WithMaxDebounceWait(d time.Duration) WatcherOption {
	return func(w *FileWatcher) {
		if d > 0 {
			w.maxDebounceWait = d
		}
	}
}

// WithPollInterval sets the fallback polling interval.
func WithPollInterval(d time.Duration) WatcherOption {
	return func(w *FileWatcher) {
		if d > 0 {
			w.pollInterval = d
		}
	}
}

// WithInitialContent seeds the watcher with the startup file snapshot so the
// first poll tick does not re-deliver unchanged startup bytes. When existed is
// false, missing-file errors are suppressed until the file is created.
func WithInitialContent(content []byte, existed bool) WatcherOption {
	return func(w *FileWatcher) {
		if existed {
			w.lastHash = sha256.Sum256(content)
			w.hasLastHash = true
			w.fileEverExisted = true
		}
	}
}

// WithMaxFileSize overrides the maximum accepted file size in bytes.
func WithMaxFileSize(maxBytes int64) WatcherOption {
	return func(w *FileWatcher) {
		if maxBytes > 0 {
			w.maxFileSize = maxBytes
		}
	}
}

// FileWatcher watches a configuration file's parent directory for direct edits,
// atomic renames, and Kubernetes ConfigMap ..data symlink swaps, backed by a
// bounded periodic poll.
type FileWatcher struct {
	path            string
	dir             string
	targetBase      string
	maxFileSize     int64
	debounce        time.Duration
	maxDebounceWait time.Duration
	pollInterval    time.Duration
	handler         WatcherHandler

	lastHash        [sha256.Size]byte
	hasLastHash     bool
	fileEverExisted bool
	inReadError     bool
	lastReadErrMsg  string
}

// NewFileWatcher constructs a FileWatcher for path.
func NewFileWatcher(path string, handler WatcherHandler, opts ...WatcherOption) (*FileWatcher, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("config watcher path must not be empty")
	}
	cleanPath := filepath.Clean(path)
	dir := filepath.Dir(cleanPath)
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("stat config directory %q: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("config parent %q is not a directory", dir)
	}

	w := &FileWatcher{
		path:            cleanPath,
		dir:             dir,
		targetBase:      filepath.Base(cleanPath),
		maxFileSize:     MaxConfigFileSize,
		debounce:        DefaultReloadDebounce,
		maxDebounceWait: DefaultMaxDebounceWait,
		pollInterval:    DefaultReloadPollInterval,
		handler:         handler,
	}
	for _, opt := range opts {
		opt(w)
	}
	if w.maxDebounceWait < w.debounce {
		w.maxDebounceWait = w.debounce
	}
	return w, nil
}

// Start runs the watcher loop until ctx is cancelled. It satisfies controller-runtime's
// manager.Runnable interface.
func (w *FileWatcher) Start(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("config-watcher").WithValues("path", w.path)

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		logger.Error(err, "Failed to create fsnotify watcher; continuing with periodic polling")
		if w.handler.OnWatchError != nil {
			w.handler.OnWatchError(err)
		}
	}
	var eventsCh <-chan fsnotify.Event
	var errorsCh <-chan error
	if fsw != nil {
		defer fsw.Close()
		if addErr := fsw.Add(w.dir); addErr != nil {
			logger.Error(addErr, "Failed to watch config directory; continuing with periodic polling", "dir", w.dir)
			if w.handler.OnWatchError != nil {
				w.handler.OnWatchError(addErr)
			}
		} else {
			eventsCh = fsw.Events
			errorsCh = fsw.Errors
			logger.Info("Watching configuration file for online reload",
				"debounce", w.debounce, "pollInterval", w.pollInterval)
		}
	}

	pollTicker := time.NewTicker(w.pollInterval)
	defer pollTicker.Stop()

	var (
		debounceTimer     *time.Timer
		debounceCh        <-chan time.Time
		firstPendingEvent time.Time
	)
	stopDebounce := func() {
		if debounceTimer != nil {
			if !debounceTimer.Stop() {
				select {
				case <-debounceTimer.C:
				default:
				}
			}
		}
		debounceCh = nil
		firstPendingEvent = time.Time{}
	}
	defer stopDebounce()

	// Catch any file creation or edit that landed between phase-one startup read
	// and watcher registration.
	w.checkAndDeliver(ctx)

	for {
		select {
		case <-ctx.Done():
			return nil

		case ev, ok := <-eventsCh:
			if !ok {
				eventsCh = nil
				continue
			}
			if !w.isRelevantEvent(ev) {
				continue
			}
			logger.V(logutil.TRACE).Info("Observed config filesystem event", "event", ev)
			now := time.Now()
			if firstPendingEvent.IsZero() {
				firstPendingEvent = now
			}
			delay := w.debounce
			if remaining := w.maxDebounceWait - now.Sub(firstPendingEvent); remaining < delay {
				delay = max(remaining, 0)
			}
			if debounceTimer == nil {
				debounceTimer = time.NewTimer(delay)
			} else {
				if !debounceTimer.Stop() {
					select {
					case <-debounceTimer.C:
					default:
					}
				}
				debounceTimer.Reset(delay)
			}
			debounceCh = debounceTimer.C

		case <-debounceCh:
			debounceCh = nil
			firstPendingEvent = time.Time{}
			w.checkAndDeliver(ctx)

		case <-pollTicker.C:
			if firstPendingEvent.IsZero() {
				w.checkAndDeliver(ctx)
			}

		case watchErr, ok := <-errorsCh:
			if !ok {
				errorsCh = nil
				continue
			}
			if watchErr != nil {
				logger.Error(watchErr, "Config filesystem watcher error")
				if w.handler.OnWatchError != nil {
					w.handler.OnWatchError(watchErr)
				}
			}
		}
	}
}

func (w *FileWatcher) isRelevantEvent(ev fsnotify.Event) bool {
	if ev.Op&^fsnotify.Chmod == 0 && !w.inReadError {
		return false
	}
	base := filepath.Base(ev.Name)
	return base == w.targetBase || base == "..data" || strings.HasPrefix(base, "..data")
}

func (w *FileWatcher) checkAndDeliver(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	data, err := ReadFileBounded(w.path, w.maxFileSize)
	if err != nil {
		if !w.fileEverExisted && errors.Is(err, os.ErrNotExist) {
			return
		}
		msg := err.Error()
		if !w.inReadError || msg != w.lastReadErrMsg {
			w.inReadError = true
			w.lastReadErrMsg = msg
			if w.handler.OnReadError != nil {
				w.handler.OnReadError(err)
			}
		}
		return
	}

	w.fileEverExisted = true
	sum := sha256.Sum256(data)
	wasInReadError := w.inReadError
	w.inReadError = false
	w.lastReadErrMsg = ""

	if !wasInReadError && w.hasLastHash && sum == w.lastHash {
		return
	}
	w.lastHash = sum
	w.hasLastHash = true
	if w.handler.OnChange != nil {
		w.handler.OnChange(ctx, data)
	}
}
