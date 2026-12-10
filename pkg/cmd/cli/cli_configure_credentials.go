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
	"fmt"
	"os"

	"github.com/pingcap/tiflow/pkg/cmd/factory"
	"github.com/pingcap/tiflow/pkg/cmd/util"
	"github.com/pingcap/tiflow/pkg/errors"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

type configureCredentialsOptions struct{}

func (o *configureCredentialsOptions) run(cmd *cobra.Command) error {
	cmd.Println("1) TLS Client Certificate")
	cmd.Println("2) TiDB User Credentials")
	cmd.Print("Select Credential Type [default 1]:")

	option, err := readInput()
	if err != nil {
		cmd.Printf("Received invalid input: %s, abort the command.\n", err.Error())
		return fmt.Errorf("invalid input")
	}
	if option == "" {
		option = "1"
	}

	res, err := factory.ReadFromDefaultPath()
	if err != nil {
		mag := "the default config file contains invalid data"
		return fmt.Errorf("%s: %w", mag, err)
	}

	switch option {
	case "1":
		cmd.Printf("CA Certificate path [%s]:", res.CaPath)
		caPath, err := readInput()
		if err != nil {
			cmd.Printf("Received invalid input: %s, abort the command.\n", err.Error())
			return fmt.Errorf("invalid input")
		}
		if caPath != "" {
			res.CaPath = caPath
		}

		cmd.Printf("Client Certificate path [%s]:", res.CertPath)
		certPath, err := readInput()
		if err != nil {
			cmd.Printf("Received invalid input: %s, abort the command.\n", err.Error())
			return fmt.Errorf("invalid input")
		}
		if certPath != "" {
			res.CertPath = certPath
		}

		cmd.Printf("Client Private Key path [%s]:", res.KeyPath)
		keyPath, err := readInput()
		if err != nil {
			cmd.Printf("Received invalid input: %s, abort the command.\n", err.Error())
			return fmt.Errorf("invalid input")
		}
		if keyPath != "" {
			res.KeyPath = keyPath
		}
	case "2":
		cmd.Printf("TiCDC User name [%s]:", res.User)
		user, err := readInput()
		if err != nil {
			cmd.Printf("Received invalid input: %s, abort the command.\n", err.Error())
			return fmt.Errorf("invalid input")
		}
		if user != "" {
			res.User = user
		}

		password, err := readCredentialPassword(cmd, res.Password, term.ReadPassword)
		if err != nil {
			return err
		}
		res.Password = password
	default:
		cmd.Printf("Received invalid input: %s, abort the command.\n", option)
		return fmt.Errorf("invalid input")
	}

	return res.StoreToDefaultPath()
}

func readCredentialPassword(cmd *cobra.Command, current string, readPassword func(int) ([]byte, error)) (string, error) {
	cmd.Print("TiCDC Password (press Enter to keep current):")
	password, err := readPassword(int(os.Stdin.Fd()))
	cmd.Println()
	if err != nil {
		return "", errors.WrapError(errors.ErrCredentialNotFound, err, "failed to read password")
	}
	if len(password) == 0 {
		return current, nil
	}
	return string(password), nil
}

// newConfigureCredentials creates the `cli configure-credentials` command
func newConfigureCredentials() *cobra.Command {
	o := &configureCredentialsOptions{}

	command := &cobra.Command{
		Use:   "configure-credentials",
		Short: "Configure tls or authentication credentials",
		Args:  cobra.NoArgs,
		Run: func(cmd *cobra.Command, args []string) {
			util.CheckErr(o.run(cmd))
		},
	}

	return command
}
