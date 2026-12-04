// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package promutil

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestRegisterOnly(t *testing.T) {
	registry := prometheus.NewRegistry()
	registerer := NewOnlyRegRegister(registry)
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "counter"})
	require.NoError(t, registerer.Register(counter))
	require.Error(t, registerer.Register(counter))
	require.False(t, registerer.Unregister(counter))
	require.True(t, registry.Unregister(counter))

	registerer.MustRegister(counter)
	families, err := registry.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	require.False(t, registerer.Unregister(counter))
}

func TestUnregisterOnly(t *testing.T) {
	registry := prometheus.NewRegistry()
	registerer := NewOnlyUnregRegister(registry)
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "counter"})
	require.NoError(t, registerer.Register(counter))
	registerer.MustRegister(counter)
	families, err := registry.Gather()
	require.NoError(t, err)
	require.Empty(t, families)
	require.False(t, registerer.Unregister(counter))

	registry.MustRegister(counter)
	require.True(t, registerer.Unregister(counter))
	require.False(t, registerer.Unregister(counter))
	families, err = registry.Gather()
	require.NoError(t, err)
	require.Empty(t, families)

	// Re-registering after cleanup must not encounter a duplicate collector.
	registry.MustRegister(counter)
	require.True(t, registerer.Unregister(counter))
}
