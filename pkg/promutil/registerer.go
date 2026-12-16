// Copyright 2022 PingCAP, Inc.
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

import "github.com/prometheus/client_golang/prometheus"

// RegOnlyRegister can Register collectors but can't Unregister. It's only used in tests.
type RegOnlyRegister struct {
	r prometheus.Registerer
}

// NewOnlyRegRegister creates an RegOnlyRegister.
func NewOnlyRegRegister(r prometheus.Registerer) prometheus.Registerer {
	return &RegOnlyRegister{r}
}

// Register implements prometheus.Registerer.
func (o RegOnlyRegister) Register(collector prometheus.Collector) error {
	return o.r.Register(collector)
}

// MustRegister implements prometheus.Registerer.
func (o RegOnlyRegister) MustRegister(collector ...prometheus.Collector) {
	o.r.MustRegister(collector...)
}

// Unregister implements prometheus.Registerer.
func (o RegOnlyRegister) Unregister(collector prometheus.Collector) bool {
	return false
}

// UnregOnlyRegister can Unregister collectors but can't Register. It's used to
// protect the global registry.
type UnregOnlyRegister struct {
	r prometheus.Registerer
}

// NewOnlyUnregRegister creates an UnregOnlyRegister.
func NewOnlyUnregRegister(r prometheus.Registerer) prometheus.Registerer {
	return &UnregOnlyRegister{r}
}

// Register implements prometheus.Registerer.
func (o UnregOnlyRegister) Register(collector prometheus.Collector) error {
	return nil
}

// MustRegister implements prometheus.Registerer.
func (o UnregOnlyRegister) MustRegister(collector ...prometheus.Collector) {}

// Unregister implements prometheus.Registerer.
func (o UnregOnlyRegister) Unregister(collector prometheus.Collector) bool {
	return o.r.Unregister(collector)
}
