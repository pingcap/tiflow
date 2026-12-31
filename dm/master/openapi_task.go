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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package master

import (
	"context"
	"net/url"
	"strings"

	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tiflow/dm/config"
	"github.com/pingcap/tiflow/dm/openapi"
	"github.com/pingcap/tiflow/dm/pkg/etcdutil"
	"github.com/pingcap/tiflow/dm/pkg/terror"
)

// redactTaskForResponse only changes the response copy. Internal callers such as
// deleteTask and task template import still need the original credentials.
func redactTaskForResponse(task openapi.Task) openapi.Task {
	task.TargetConfig.Password = config.ObfuscatedPasswordForFeedback
	task.TargetConfig.Security = redactTaskSecurity(task.TargetConfig.Security)
	if task.SourceConfig.FullMigrateConf != nil {
		full := *task.SourceConfig.FullMigrateConf
		full.Security = redactTaskSecurity(full.Security)
		task.SourceConfig.FullMigrateConf = &full
	}
	return redactTaskDataDir(task)
}

// redactTaskDataDir copies the nested loader settings before changing the URL.
func redactTaskDataDir(task openapi.Task) openapi.Task {
	if full := task.SourceConfig.FullMigrateConf; full != nil && full.DataDir != nil {
		result := *full
		dataDir := redactTaskDataDirURL(*full.DataDir)
		result.DataDir = &dataDir
		task.SourceConfig.FullMigrateConf = &result
	}
	return task
}

func redactTaskDataDirURL(dir string) string {
	redacted := objstore.RedactURL(dir)
	u, err := url.Parse(redacted)
	if err != nil || u.Scheme == "" || u.RawQuery == "" {
		return redacted
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return objstore.InvalidURLPlaceholder
	}
	// Storage redaction can leave userinfo or tokens inside a nested endpoint.
	// Mask the whole value so partial edits still fail validateTaskDataDir.
	changed := false
	for key, values := range query {
		if !strings.EqualFold(key, "endpoint") {
			continue
		}
		for i, endpoint := range values {
			if strings.ContainsAny(endpoint, "@?#") {
				values[i] = ast.RedactedValue
				changed = true
			}
		}
	}
	if changed {
		u.RawQuery = query.Encode()
		return u.String()
	}
	return redacted
}

const restoreDataDirCapability = "restore-data-dir-v1"

// A GET and a subsequent PUT may reach different leaders. Don't issue a
// masked URL until every candidate can restore it. Never fall back to raw
// credentials. Check once per list, and before committing writes that echo a task.
func (s *Server) checkDataDirSupport(ctx context.Context, tasks ...openapi.Task) error {
	for _, task := range tasks {
		full := task.SourceConfig.FullMigrateConf
		if full == nil || full.DataDir == nil || *full.DataDir == redactTaskDataDirURL(*full.DataDir) {
			continue
		}
		ctx, cancel := context.WithTimeout(ctx, etcdutil.DefaultRequestTimeout)
		defer cancel()
		ok, err := s.election.AllMembersSupport(ctx, restoreDataDirCapability)
		if err != nil || !ok {
			return terror.ErrOpenAPICommonError.New("cannot return masked data_dir until all DM masters support credential restoration")
		}
		break
	}
	return nil
}

// Check after restoring exact URL matches. Never persist a partial edit of a
// masked URL or send its placeholders to storage during prechecks.
func validateTaskDataDir(task *openapi.Task) error {
	full := task.SourceConfig.FullMigrateConf
	if full == nil || full.DataDir == nil {
		return nil
	}
	dir := *full.DataDir
	if dir == objstore.InvalidURLPlaceholder {
		return terror.ErrOpenAPICommonError.New("provide a valid data_dir explicitly")
	}
	if !strings.Contains(dir, "?") {
		return nil
	}
	u, err := objstore.ParseRawURL(dir)
	if err != nil {
		return terror.ErrOpenAPICommonError.New("provide a valid data_dir explicitly")
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return terror.ErrOpenAPICommonError.New("provide a valid data_dir query")
	}
	for key, values := range query {
		for _, value := range values {
			if !strings.Contains(key, ast.RedactedValue) && !strings.Contains(value, ast.RedactedValue) {
				continue
			}
			return terror.ErrOpenAPICommonError.New("provide storage credentials explicitly instead of masked data_dir values")
		}
	}
	return nil
}

// redactTaskSecurity keeps the shape of the configured TLS material (so that a
// client can round-trip the task without dropping TLS) but replaces every
// non-empty content with a placeholder. The stored value is restored on write.
func redactTaskSecurity(security *openapi.Security) *openapi.Security {
	if security == nil {
		return nil
	}
	redacted := &openapi.Security{CertAllowedCn: security.CertAllowedCn}
	if security.SslCaContent != "" {
		redacted.SslCaContent = config.ObfuscatedTLSContentForFeedback
	}
	if security.SslCertContent != "" {
		redacted.SslCertContent = config.ObfuscatedTLSContentForFeedback
	}
	if security.SslKeyContent != "" {
		redacted.SslKeyContent = config.ObfuscatedTLSContentForFeedback
	}
	return redacted
}

// Do not send stored secrets to a different endpoint during update prechecks.
// Changing connection parameters requires resubmitting the credentials instead
// of copying the placeholders from a GET response.
func validateTaskCredentialReuse(task, stored openapi.Task) error {
	target, oldTarget := task.TargetConfig, stored.TargetConfig
	if target.Password == config.ObfuscatedPasswordForFeedback || taskSecurityNeedsRestore(target.Security, oldTarget.Security) {
		if target.Host != oldTarget.Host || target.Port != oldTarget.Port || target.User != oldTarget.User {
			return terror.ErrOpenAPICommonError.New("provide credentials explicitly when changing target connection parameters")
		}
	}
	full, oldFull := task.SourceConfig.FullMigrateConf, stored.SourceConfig.FullMigrateConf
	// The loader (lightning) falls back to the target DB TLS when
	// full_migrate_conf has no security, so a PD address change must be
	// validated against the TLS config that the loader will actually use.
	if full != nil && oldFull != nil && taskSecurityNeedsRestore(loaderSecurity(task), loaderSecurity(stored)) {
		pdAddrChanged := (full.PdAddr == nil) != (oldFull.PdAddr == nil) ||
			(full.PdAddr != nil && oldFull.PdAddr != nil && *full.PdAddr != *oldFull.PdAddr)
		if pdAddrChanged {
			return terror.ErrOpenAPICommonError.New("provide TLS content explicitly when changing the PD address")
		}
	}
	return nil
}

// loaderSecurity returns the TLS config the loader will use: its own security
// when configured, otherwise the target DB security (see loader.GetLightningConfig).
func loaderSecurity(task openapi.Task) *openapi.Security {
	if full := task.SourceConfig.FullMigrateConf; full != nil && full.Security != nil {
		return full.Security
	}
	return task.TargetConfig.Security
}

func taskSecurityNeedsRestore(security, stored *openapi.Security) bool {
	return security != nil && stored != nil &&
		(security.SslCaContent == config.ObfuscatedTLSContentForFeedback ||
			security.SslCertContent == config.ObfuscatedTLSContentForFeedback ||
			security.SslKeyContent == config.ObfuscatedTLSContentForFeedback)
}

// restoreTaskCredentials supports editing a redacted GET response. The password
// and TLS placeholders mean unchanged; a nil security object still means
// disabling TLS. Explicit non-empty credentials are left for normal update
// validation. Do not modify objects shared with the request or stored task.
func restoreTaskCredentials(task, stored openapi.Task) openapi.Task {
	if task.TargetConfig.Password == config.ObfuscatedPasswordForFeedback {
		task.TargetConfig.Password = stored.TargetConfig.Password
	}
	task.TargetConfig.Security = restoreTaskSecurity(task.TargetConfig.Security, stored.TargetConfig.Security)
	if task.SourceConfig.FullMigrateConf != nil && stored.SourceConfig.FullMigrateConf != nil {
		full := *task.SourceConfig.FullMigrateConf
		storedFull := stored.SourceConfig.FullMigrateConf
		// Restore only an exact redacted copy of the stored URL. Never reuse
		// credentials when the caller changes the storage endpoint or path.
		if full.DataDir != nil && storedFull.DataDir != nil && *full.DataDir == redactTaskDataDirURL(*storedFull.DataDir) {
			dataDir := *storedFull.DataDir
			full.DataDir = &dataDir
		}
		full.Security = restoreTaskSecurity(full.Security, storedFull.Security)
		task.SourceConfig.FullMigrateConf = &full
	}
	return task
}

func restoreTaskSecurity(security, stored *openapi.Security) *openapi.Security {
	if security == nil || stored == nil {
		return security
	}
	result := *security
	if result.SslCaContent == config.ObfuscatedTLSContentForFeedback {
		result.SslCaContent = stored.SslCaContent
	}
	if result.SslCertContent == config.ObfuscatedTLSContentForFeedback {
		result.SslCertContent = stored.SslCertContent
	}
	if result.SslKeyContent == config.ObfuscatedTLSContentForFeedback {
		result.SslKeyContent = stored.SslKeyContent
	}
	return &result
}
