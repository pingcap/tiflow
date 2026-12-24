// Copyright 2024 PingCAP, Inc.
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

package mysql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFormatQuery(t *testing.T) {
	const clustered = "/*T![clustered_index] CLUSTERED */"
	const addIndex = "ALTER TABLE t ADD INDEX idx_v (v) /*T![auto_presplit] PRE_SPLIT_REGIONS = AUTO */"

	for _, tc := range []struct {
		name     string
		query    string
		expected string
	}{
		{
			name:     "vector column",
			query:    "CREATE TABLE `test` (`id` INT PRIMARY KEY,`data` VECTOR(5))",
			expected: "CREATE TABLE `test` (`id` INT PRIMARY KEY,`data` LONGTEXT)",
		},
		{
			name:     "vector column and clustered primary key",
			query:    "CREATE TABLE `t` (`id` INT PRIMARY KEY " + clustered + ",`v` VECTOR(3))",
			expected: "CREATE TABLE `t` (`id` INT PRIMARY KEY " + clustered + ",`v` LONGTEXT)",
		},
		{
			name:     "add index without vector columns",
			query:    addIndex,
			expected: addIndex,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, formatQuery(tc.query))
		})
	}
}

func BenchmarkFormatQuery(b *testing.B) {
	sql := "CREATE TABLE `test` (`id` INT PRIMARY KEY,`data` LONGTEXT)"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		formatQuery(sql)
	}
}
