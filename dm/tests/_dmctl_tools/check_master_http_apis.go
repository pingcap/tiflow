// Copyright 2020 PingCAP, Inc.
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

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tiflow/dm/tests/utils"
)

// Require a successful ListMember response from the TLS HTTP gateway.
func main() {
	addr := os.Args[1]
	sslCA := ""
	sslCert := ""
	sslKey := ""
	transport := http.DefaultTransport.(*http.Transport).Clone()

	if len(os.Args) == 5 {
		sslCA = os.Args[2]
		sslCert = os.Args[3]
		sslKey = os.Args[4]

		tls, err := common.NewTLS(sslCA, sslCert, sslKey, "", nil, nil, nil)
		if err != nil {
			utils.ExitWithError(err)
		}

		tlsCfg := tls.TLSConfig()
		tlsCfg.InsecureSkipVerify = true
		transport.TLSClientConfig = tlsCfg
	}

	client := &http.Client{Transport: transport}

	resp, err := client.Get("https://" + addr + "/apis/v1alpha1/members")
	if err != nil {
		utils.ExitWithError(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		utils.ExitWithError(err)
	}
	if resp.StatusCode != http.StatusOK {
		utils.ExitWithError(fmt.Errorf("gateway returned HTTP %d: %s", resp.StatusCode, body))
	}
	var result struct {
		Result  bool              `json:"result"`
		Members []json.RawMessage `json:"members"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		utils.ExitWithError(err)
	}
	if !result.Result || len(result.Members) == 0 {
		utils.ExitWithError(fmt.Errorf("invalid ListMember response: %s", body))
	}
	fmt.Println(string(body))
}
