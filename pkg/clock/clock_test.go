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

package clock

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMockClock(t *testing.T) {
	clock := NewMock()
	var source Clock = clock
	start := source.Mono()
	now := source.Now()
	timer := source.Timer(time.Second)
	defer timer.Stop()

	clock.Add(2 * time.Second)
	require.Equal(t, now.Add(2*time.Second), source.Now())
	require.Equal(t, 2*time.Second, source.Mono().Sub(start))
	require.Equal(t, ToMono(source.Now()), source.Mono())
	select {
	case fired := <-timer.C:
		require.Equal(t, now.Add(time.Second), fired)
	default:
		t.Fatal("mock timer did not fire")
	}
}

func TestRealMonotonicClock(t *testing.T) {
	start := MonoNow()
	clock := New()
	require.GreaterOrEqual(t, clock.Mono(), start)
	require.False(t, clock.Now().IsZero())
}
