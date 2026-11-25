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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeFileAtomic(t *testing.T, targetPath string, data []byte) {
	t.Helper()
	tmpPath := filepath.Join(filepath.Dir(targetPath), ".atomic-write.tmp")
	require.NoError(t, os.WriteFile(tmpPath, data, 0o600))
	require.NoError(t, os.Rename(tmpPath, targetPath))
}

func TestFileWatcherDirectWriteAndConfigMapSwap(t *testing.T) {
	dir := t.TempDir()
	v1Dir := filepath.Join(dir, "..2026_11_25_v1")
	require.NoError(t, os.MkdirAll(v1Dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(v1Dir, "config.yaml"), []byte("version: v1\n"), 0o600))
	require.NoError(t, os.Symlink(v1Dir, filepath.Join(dir, "..data")))
	targetPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.Symlink(filepath.Join("..data", "config.yaml"), targetPath))

	changes := make(chan string, 8)
	watcher, err := NewFileWatcher(
		targetPath,
		WatcherHandler{
			OnChange: func(_ context.Context, content []byte) {
				changes <- string(content)
			},
		},
		WithInitialContent([]byte("version: v1\n"), true),
		WithDebounce(15*time.Millisecond),
		WithMaxDebounceWait(80*time.Millisecond),
		WithPollInterval(500*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- watcher.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Simulate Kubernetes ConfigMap projection update via atomic ..data_tmp -> ..data rename.
	v2Dir := filepath.Join(dir, "..2026_11_25_v2")
	require.NoError(t, os.MkdirAll(v2Dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(v2Dir, "config.yaml"), []byte("version: v2\n"), 0o600))
	tmpLink := filepath.Join(dir, "..data_tmp")
	require.NoError(t, os.Symlink(v2Dir, tmpLink))
	require.NoError(t, os.Rename(tmpLink, filepath.Join(dir, "..data")))

	select {
	case got := <-changes:
		assert.Equal(t, "version: v2\n", got)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ConfigMap ..data symlink swap reload")
	}
}

func TestFileWatcherIgnoresSiblingFilesAndChmod(t *testing.T) {
	dir := t.TempDir()
	targetPath := filepath.Join(dir, "config.yaml")
	siblingPath := filepath.Join(dir, "endpoints.yaml")
	initial := []byte("active: 1\n")
	require.NoError(t, os.WriteFile(targetPath, initial, 0o600))

	var changeCount atomic.Int32
	changes := make(chan string, 8)
	watcher, err := NewFileWatcher(
		targetPath,
		WatcherHandler{
			OnChange: func(_ context.Context, content []byte) {
				changeCount.Add(1)
				changes <- string(content)
			},
		},
		WithInitialContent(initial, true),
		WithDebounce(40*time.Millisecond),
		WithMaxDebounceWait(150*time.Millisecond),
		WithPollInterval(2*time.Second),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- watcher.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Write to sibling file and chmod target file; neither should trigger OnChange
	// or starve a real target edit.
	for range 5 {
		require.NoError(t, os.WriteFile(siblingPath, []byte("endpoints: []\n"), 0o600))
	}
	require.NoError(t, os.Chmod(targetPath, 0o640))
	assert.Zero(t, changeCount.Load())

	// Write target file while sibling churn continues; target update must arrive promptly.
	writeFileAtomic(t, targetPath, []byte("active: 2\n"))
	for range 5 {
		require.NoError(t, os.WriteFile(siblingPath, []byte("endpoints: [1]\n"), 0o600))
	}

	select {
	case got := <-changes:
		assert.Equal(t, "active: 2\n", got)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for target file change amidst sibling writes")
	}

	// Direct in-place overwrite also settles to the final content.
	require.NoError(t, os.WriteFile(targetPath, []byte("active: 3\n"), 0o600))
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		select {
		case got := <-changes:
			assert.Equal(collect, "active: 3\n", got)
		default:
			assert.Fail(collect, "waiting for in-place overwrite delivery")
		}
	}, 3*time.Second, 15*time.Millisecond)
}

func TestFileWatcherBoundedReadAndRecovery(t *testing.T) {
	dir := t.TempDir()
	targetPath := filepath.Join(dir, "config.yaml")
	initial := []byte("small: true\n")
	require.NoError(t, os.WriteFile(targetPath, initial, 0o600))

	readErrs := make(chan error, 4)
	changes := make(chan string, 4)
	watcher, err := NewFileWatcher(
		targetPath,
		WatcherHandler{
			OnChange: func(_ context.Context, content []byte) {
				changes <- string(content)
			},
			OnReadError: func(err error) {
				readErrs <- err
			},
		},
		WithInitialContent(initial, true),
		WithDebounce(15*time.Millisecond),
		WithPollInterval(40*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- watcher.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	oversizedTmp := filepath.Join(dir, "oversized.tmp")
	require.NoError(t, os.WriteFile(oversizedTmp, bytes.Repeat([]byte("a"), MaxConfigFileSize+64), 0o600))
	require.NoError(t, os.Rename(oversizedTmp, targetPath))

	select {
	case gotErr := <-readErrs:
		assert.ErrorContains(t, gotErr, "exceeds")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for oversized file read error")
	}

	// Restoring the exact initial content after a read error must re-deliver it so
	// sync status recovers cleanly.
	recoveryTmp := filepath.Join(dir, "recovery.tmp")
	require.NoError(t, os.WriteFile(recoveryTmp, initial, 0o600))
	require.NoError(t, os.Rename(recoveryTmp, targetPath))
	select {
	case got := <-changes:
		assert.Equal(t, string(initial), got)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for recovery delivery after oversized file")
	}
}

func TestFileWatcherZeroConfigMissingAtBoot(t *testing.T) {
	dir := t.TempDir()
	targetPath := filepath.Join(dir, "config.yaml")

	var readErrCount atomic.Int32
	changes := make(chan string, 4)
	watcher, err := NewFileWatcher(
		targetPath,
		WatcherHandler{
			OnChange: func(_ context.Context, content []byte) {
				changes <- string(content)
			},
			OnReadError: func(_ error) {
				readErrCount.Add(1)
			},
		},
		WithInitialContent(nil, false),
		WithDebounce(15*time.Millisecond),
		WithPollInterval(30*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- watcher.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	writeFileAtomic(t, targetPath, []byte("created: true\n"))
	select {
	case got := <-changes:
		assert.Equal(t, "created: true\n", got)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for newly created config file")
	}
	assert.Zero(t, readErrCount.Load())
}
