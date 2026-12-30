# DM-master HTTP API upgrade notes

DM-master now applies the `openapi` setting to the legacy gRPC-gateway routes
under `/apis/`, in addition to the OpenAPI routes under `/api/v1/` and the web UI
under `/dashboard/`.

## Compatibility impact

The default is still `openapi = false`, but the behavior of the legacy gateway
has changed:

| Setting | Before this change: `/apis/` | After this change: `/apis/` |
| --- | --- | --- |
| Omitted or `false` | Available | Not registered; requests return HTTP 404 |
| `true` | Available | Available |

This affects HTTP clients using `/apis/v1alpha1/`, including
sync-diff-inspector's `--dm-addr` option or `dm-addr` configuration setting.
Native gRPC clients such as dmctl are not disabled by this setting. The
`/status`, `/debug/`, and `/metrics` endpoints are also unaffected. Setting
`openapi = false` does not disable the whole HTTP listener or all administrative
access.

## Before upgrading

If you rely on the legacy HTTP gateway, explicitly set this top-level option in
**every DM-master configuration** before rolling out the new binaries:

```toml
openapi = true
```

Restart each DM-master with the updated configuration using your normal rolling
restart procedure. Do not rely on a single member having the gateway enabled:
clients can contact different members during failover.

Enabling this option also enables `/api/v1/` and `/dashboard/`; it is not a
legacy-gateway-only option and does not add API authentication. Review access to
the DM-master listener before enabling it. Restrict it to trusted clients and
configure TLS/client-certificate verification where required. For TLS connections
from sync-diff-inspector, see its [connection guide](../../sync_diff_inspector/README.md#connecting-to-dm-with-tls).

If you do not need the HTTP APIs or Dashboard, keep `openapi = false` (or omit
it). Existing dmctl and other native gRPC workflows continue to use gRPC; HTTP
calls to `/apis/` must not be treated as health checks in this configuration.
Use `/status` for the HTTP process-status endpoint instead.
