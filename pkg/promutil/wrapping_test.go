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

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestWrapCounterOpts(t *testing.T) {
	t.Parallel()

	cases := []struct {
		prefix      string
		constLabels prometheus.Labels
		inputOpts   *prometheus.CounterOpts
		outputOpts  *prometheus.CounterOpts
	}{
		{
			prefix: "",
			inputOpts: &prometheus.CounterOpts{
				Name: "test",
			},
			outputOpts: &prometheus.CounterOpts{
				Name: "test",
			},
		},
		{
			prefix: "DM",
			inputOpts: &prometheus.CounterOpts{
				Namespace: "ns",
				Name:      "test",
			},
			outputOpts: &prometheus.CounterOpts{
				Namespace: "DM_ns",
				Name:      "test",
			},
		},
		{
			constLabels: prometheus.Labels{
				"k2": "v2",
			},
			inputOpts: &prometheus.CounterOpts{
				ConstLabels: prometheus.Labels{
					"k0": "v0",
					"k1": "v1",
				},
			},
			outputOpts: &prometheus.CounterOpts{
				ConstLabels: prometheus.Labels{
					"k0": "v0",
					"k1": "v1",
					"k2": "v2",
				},
			},
		},
		{
			constLabels: prometheus.Labels{
				"k2": "v2",
			},
			inputOpts: &prometheus.CounterOpts{},
			outputOpts: &prometheus.CounterOpts{
				ConstLabels: prometheus.Labels{
					"k2": "v2",
				},
			},
		},
	}

	for _, c := range cases {
		output := wrapCounterOpts(c.prefix, c.constLabels, c.inputOpts)
		require.Equal(t, c.outputOpts, output)
	}
}

func TestWrapCounterOptsLableDuplicate(t *testing.T) {
	t.Parallel()

	defer func() {
		err := recover()
		require.NotNil(t, err)
		require.Regexp(t, "duplicate label name", err.(string))
	}()

	constLabels := prometheus.Labels{
		"k0": "v0",
	}
	inputOpts := &prometheus.CounterOpts{
		ConstLabels: prometheus.Labels{
			"k0": "v0",
			"k1": "v1",
		},
	}
	_ = wrapCounterOpts("", constLabels, inputOpts)
	// unreachable
	require.True(t, false)
}

func TestFactories(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		name := "plain"
		if wrapped {
			name = "wrapped"
		}
		t.Run(name, func(t *testing.T) {
			factory := NewPromFactory()
			prefix := "dm_syncer_"
			if wrapped {
				factory = NewWrappingFactory(factory, "app", prometheus.Labels{"task": "task1"})
				prefix = "app_" + prefix
			}
			opts := func(name string) prometheus.Opts {
				return prometheus.Opts{
					Namespace: "dm", Subsystem: "syncer", Name: name, Help: "test metric",
					ConstLabels: prometheus.Labels{"user": "user1"},
				}
			}
			counter := factory.NewCounter(prometheus.CounterOpts(opts("counter")))
			counter.Add(2)
			counterVec := factory.NewCounterVec(prometheus.CounterOpts(opts("counter_vec")), []string{"source"})
			counterVec.WithLabelValues("source1").Add(3)
			gauge := factory.NewGauge(prometheus.GaugeOpts(opts("gauge")))
			gauge.Set(4)
			gaugeVec := factory.NewGaugeVec(prometheus.GaugeOpts(opts("gauge_vec")), []string{"source"})
			gaugeVec.WithLabelValues("source1").Set(5)
			histogram := factory.NewHistogram(prometheus.HistogramOpts{
				Namespace: "dm", Subsystem: "syncer", Name: "histogram", Help: "test metric",
				ConstLabels: prometheus.Labels{"user": "user1"},
			})
			histogram.Observe(6)
			histogramVec := factory.NewHistogramVec(prometheus.HistogramOpts{
				Namespace: "dm", Subsystem: "syncer", Name: "histogram_vec", Help: "test metric",
				ConstLabels: prometheus.Labels{"user": "user1"},
			}, []string{"source"})
			histogramVec.WithLabelValues("source1").Observe(7)

			registry := prometheus.NewRegistry()
			registry.MustRegister(counter, counterVec, gauge, gaugeVec, histogram, histogramVec)
			families, err := registry.Gather()
			require.NoError(t, err)
			require.Len(t, families, 6)
			expected := map[string]float64{
				prefix + "counter": 2, prefix + "counter_vec": 3,
				prefix + "gauge": 4, prefix + "gauge_vec": 5,
				prefix + "histogram": 6, prefix + "histogram_vec": 7,
			}
			for _, family := range families {
				value, ok := expected[family.GetName()]
				require.True(t, ok, family.GetName())
				require.Len(t, family.Metric, 1)
				metric := family.Metric[0]
				labels := make(map[string]string)
				for _, label := range metric.Label {
					labels[label.GetName()] = label.GetValue()
				}
				expectedLabels := map[string]string{"user": "user1"}
				if wrapped {
					expectedLabels["task"] = "task1"
				}
				if strings.HasSuffix(family.GetName(), "_vec") {
					expectedLabels["source"] = "source1"
				}
				require.Equal(t, expectedLabels, labels)
				switch {
				case metric.Counter != nil:
					require.Equal(t, value, metric.Counter.GetValue())
				case metric.Gauge != nil:
					require.Equal(t, value, metric.Gauge.GetValue())
				case metric.Histogram != nil:
					require.Equal(t, uint64(1), metric.Histogram.GetSampleCount())
					require.Equal(t, value, metric.Histogram.GetSampleSum())
				default:
					t.Fatal("unexpected metric type")
				}
			}
		})
	}
}
