// Copyright 2021 PingCAP, Inc.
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

package cli

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestReadCredentialPassword(t *testing.T) {
	readErr := errors.New("terminal unavailable")
	for _, tc := range []struct {
		name     string
		input    string
		readErr  error
		expected string
	}{
		{name: "replace", input: "new-test-password", expected: "new-test-password"},
		{name: "keep", expected: "old-test-password"},
		{name: "preserve spaces", input: "  new-test-password  ", expected: "  new-test-password  "},
		{name: "read error", readErr: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			cmd := &cobra.Command{}
			cmd.SetOut(&output)
			cmd.SetErr(&output)
			called := false
			password, err := readCredentialPassword(cmd, "old-test-password", func(fd int) ([]byte, error) {
				called = true
				require.Equal(t, int(os.Stdin.Fd()), fd)
				return []byte(tc.input), tc.readErr
			})
			require.True(t, called)
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.expected, password)
			require.Contains(t, output.String(), "press Enter to keep current")
			require.NotContains(t, output.String(), "old-test-password")
			require.NotContains(t, output.String(), "new-test-password")
		})
	}
}
