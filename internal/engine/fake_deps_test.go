/*
Copyright (c) 2022 RaptorML authors.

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

package engine

import (
	"context"
	"sync"
	"time"

	"github.com/raptor-ml/raptor/api"
	"github.com/raptor-ml/raptor/internal/historian"
	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// fakeHistorian records write/collect notifications without any external dependency.
type fakeHistorian struct {
	mu            sync.Mutex
	writeNotifs   int
	collectNotifs int
}

func (h *fakeHistorian) AddWriteNotification(_, _, _ string, _ *api.Value) {
	h.mu.Lock()
	h.writeNotifs++
	h.mu.Unlock()
}

func (h *fakeHistorian) AddCollectNotification(_, _, _ string) {
	h.mu.Lock()
	h.collectNotifs++
	h.mu.Unlock()
}

func (h *fakeHistorian) CollectNotifier() historian.NoLeaderRunnableFunc {
	return func(context.Context) error { return nil }
}

func (h *fakeHistorian) WriteNotifier() historian.NoLeaderRunnableFunc {
	return func(context.Context) error { return nil }
}

func (h *fakeHistorian) WithManager(_ manager.Manager) error { return nil }

func (h *fakeHistorian) writes() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.writeNotifs
}

// fakeRuntime is a minimal RuntimeManager whose ExecuteProgram is driven by a configurable
// hook so tests can simulate source computation, latency and failures deterministically.
type fakeRuntime struct {
	// hook returns the value for a source miss. It is invoked per leader computation.
	hook func(keys api.Keys, ts time.Time) (api.Value, error)
	// calls counts how many times the source hook actually ran (coalescing should keep this low).
	mu    sync.Mutex
	calls int
}

func (r *fakeRuntime) LoadProgram(_, _, _ string, _ []string) (*api.ParsedProgram, error) {
	return &api.ParsedProgram{Primitive: api.PrimitiveTypeInteger}, nil
}

func (r *fakeRuntime) ExecuteProgram(_ context.Context, _ string, _ string, keys api.Keys,
	_ map[string]any, ts time.Time, _ bool) (api.Value, api.Keys, error) {
	r.mu.Lock()
	r.calls++
	hook := r.hook
	r.mu.Unlock()
	if hook == nil {
		return api.Value{Value: 1, Timestamp: ts}, keys, nil
	}
	v, err := hook(keys, ts)
	return v, keys, err
}

func (r *fakeRuntime) GetSidecars() []v1.Container { return nil }

func (r *fakeRuntime) GetDefaultEnv() string { return "test" }

func (r *fakeRuntime) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}
