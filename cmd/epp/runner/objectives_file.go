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
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/yaml"

	apixv1 "github.com/llm-d/llm-d-router/apix/v1"
	"github.com/llm-d/llm-d-router/pkg/epp/config"
	"github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/contracts"
	fcregistry "github.com/llm-d/llm-d-router/pkg/epp/flowcontrol/registry"
)

const maxObjectivesFileSize = 1 << 20 // 1 MiB

// objectivesFile is the --objectives-file schema: only the InferenceObjective
// fields a file-discovery EPP uses.
type objectivesFile struct {
	Objectives []objectiveEntry `json:"objectives"`
}

type objectiveEntry struct {
	Name string `json:"name"`
	// Priority defaults to 0, as for an InferenceObjective with no priority.
	Priority int32 `json:"priority,omitempty"`
}

type objectiveSetter interface {
	ObjectiveSet(*apixv1.InferenceObjective)
}

type objectiveReconcileStore interface {
	objectiveSetter
	ObjectiveDelete(types.NamespacedName)
}

func readObjectivesFileBounded(path string) ([]byte, error) {
	fh, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	defer fh.Close()
	data, err := io.ReadAll(io.LimitReader(fh, maxObjectivesFileSize+1))
	if err != nil {
		return nil, fmt.Errorf("reading objectives file %s: %w", path, err)
	}
	if len(data) > maxObjectivesFileSize {
		return nil, fmt.Errorf("objectives file %s exceeds 1 MiB limit", path)
	}
	return data, nil
}

func parseObjectivesContent(path string, data []byte) ([]*apixv1.InferenceObjective, map[int]struct{}, error) {
	if len(data) > maxObjectivesFileSize {
		return nil, nil, fmt.Errorf("objectives file %s exceeds 1 MiB limit", path)
	}
	var f objectivesFile
	if err := yaml.UnmarshalStrict(data, &f); err != nil {
		return nil, nil, fmt.Errorf("objectives file %s: %w", path, err)
	}
	seen := make(map[string]bool, len(f.Objectives))
	objs := make([]*apixv1.InferenceObjective, 0, len(f.Objectives))
	priorities := make(map[int]struct{}, len(f.Objectives))
	for i, e := range f.Objectives {
		if e.Name == "" {
			return nil, nil, fmt.Errorf("objectives file %s, objective %d: name is required", path, i)
		}
		if seen[e.Name] {
			return nil, nil, fmt.Errorf("objectives file %s, objective %d: duplicate name %q", path, i, e.Name)
		}
		seen[e.Name] = true
		objs = append(objs, &apixv1.InferenceObjective{
			ObjectMeta: metav1.ObjectMeta{Name: e.Name},
			Spec:       apixv1.InferenceObjectiveSpec{Priority: ptr.To(e.Priority)},
		})
		priorities[int(e.Priority)] = struct{}{}
	}
	return objs, priorities, nil
}

// loadObjectivesFile stores the objectives in path in ds as InferenceObjectives
// and returns their priorities. File-discovery mode has no reconciler to do this.
// Every objective applies to this EPP; there is no pool targeting. An empty path
// is a no-op.
func loadObjectivesFile(path string, ds objectiveSetter) (map[int]struct{}, error) {
	if path == "" {
		return map[int]struct{}{}, nil
	}
	data, err := readObjectivesFileBounded(path)
	if err != nil {
		return nil, err
	}
	objs, priorities, err := parseObjectivesContent(path, data)
	if err != nil {
		return nil, err
	}
	for _, obj := range objs {
		ds.ObjectiveSet(obj)
	}
	return priorities, nil
}

type objectivesManager struct {
	mu             sync.Mutex
	path           string
	ds             objectiveReconcileStore
	plane          contracts.PriorityBandControlPlane
	activeNames    map[string]struct{}
	activeFullHash [sha256.Size]byte
	hasActiveHash  bool
	lastFailedHash [sha256.Size]byte
	hasLastFailed  bool
}

func loadInitialObjectives(
	path string,
	ds objectiveReconcileStore,
) (*objectivesManager, []byte, map[int]struct{}, error) {
	if path == "" {
		return nil, nil, map[int]struct{}{}, nil
	}
	data, err := readObjectivesFileBounded(path)
	if err != nil {
		return nil, nil, nil, err
	}
	objs, priorities, err := parseObjectivesContent(path, data)
	if err != nil {
		return nil, nil, nil, err
	}
	activeNames := make(map[string]struct{}, len(objs))
	for _, obj := range objs {
		ds.ObjectiveSet(obj)
		activeNames[obj.Name] = struct{}{}
	}
	mgr := &objectivesManager{
		path:           path,
		ds:             ds,
		activeNames:    activeNames,
		activeFullHash: sha256.Sum256(data),
		hasActiveHash:  true,
	}
	return mgr, data, priorities, nil
}

func (m *objectivesManager) setControlPlane(plane contracts.PriorityBandControlPlane) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.plane = plane
	m.mu.Unlock()
}

func (m *objectivesManager) Reload(ctx context.Context, content []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	logger := log.FromContext(ctx).WithName("objectives-reload")
	sum := sha256.Sum256(content)
	if m.hasActiveHash && sum == m.activeFullHash {
		m.hasLastFailed = false
		return nil
	}
	if m.hasLastFailed && sum == m.lastFailedHash {
		return errors.New("objectives file matches previous failed candidate")
	}

	if len(bytes.TrimSpace(content)) == 0 {
		err := fmt.Errorf("objectives file %s is empty", m.path)
		m.lastFailedHash = sum
		m.hasLastFailed = true
		logger.Error(err, "Objectives reload rejected; retaining active objectives", "path", m.path)
		return err
	}

	objs, priorities, err := parseObjectivesContent(m.path, content)
	if err != nil {
		m.lastFailedHash = sum
		m.hasLastFailed = true
		logger.Error(err, "Objectives reload rejected; retaining active objectives", "path", m.path)
		return err
	}

	nextNames := make(map[string]struct{}, len(objs))
	for _, obj := range objs {
		m.ds.ObjectiveSet(obj)
		nextNames[obj.Name] = struct{}{}
	}
	for oldName := range m.activeNames {
		if _, keep := nextNames[oldName]; !keep {
			m.ds.ObjectiveDelete(types.NamespacedName{Name: oldName})
		}
	}
	m.activeNames = nextNames
	m.activeFullHash = sum
	m.hasActiveHash = true
	m.hasLastFailed = false

	if m.plane != nil {
		m.plane.SubmitDesiredPriorities(priorities)
	}
	logger.Info("Reloaded objectives file", "path", m.path, "objectiveCount", len(objs))
	return nil
}

func (m *objectivesManager) OnReadError(err error) {
	m.mu.Lock()
	m.hasLastFailed = false
	m.mu.Unlock()
	setupLog.Error(err, "Failed to read objectives file during watch", "path", m.path)
}

func (m *objectivesManager) OnWatchError(err error) {
	setupLog.Error(err, "Objectives watcher reported filesystem error", "path", m.path)
}

func (m *objectivesManager) buildWatcher(initialBytes []byte, watcherOpts ...config.WatcherOption) (*config.FileWatcher, error) {
	allOpts := append([]config.WatcherOption{
		config.WithMaxFileSize(maxObjectivesFileSize),
		config.WithInitialContent(initialBytes, true),
	}, watcherOpts...)
	return config.NewFileWatcher(m.path, config.WatcherHandler{
		OnChange:     func(ctx context.Context, content []byte) { _ = m.Reload(ctx, content) },
		OnReadError:  m.OnReadError,
		OnWatchError: m.OnWatchError,
	}, allOpts...)
}

// provisionObjectiveBands provisions a flow control band for each objective
// priority before the server starts serving. SubmitDesiredPriorities is applied
// asynchronously by the processor loop, so a request arriving in that window
// would find no band and fall back to priority 0. plane is nil when the
// flowControl feature gate is off.
func provisionObjectiveBands(plane contracts.PriorityBandControlPlane, priorities map[int]struct{}) {
	if plane == nil || len(priorities) == 0 {
		return
	}
	if dyn, ok := plane.(*fcregistry.DynamicPriorityBandControlPlane); ok {
		dyn.ApplyInitialPriorities(priorities)
		return
	}
	if registry, ok := plane.(contracts.FlowRegistryBackground); ok {
		registry.ApplyDesiredPriorities(priorities)
		return
	}
	plane.SubmitDesiredPriorities(priorities)
}
