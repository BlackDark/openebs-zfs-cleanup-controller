# Configuration

The controller is configured through environment variables. Invalid values stop it at startup, for example:

```
invalid configuration for RECONCILE_INTERVAL=0s: must be greater than 0
```

| Variable | Default | Description |
| --- | --- | --- |
| `DRY_RUN` | `false` (Helm chart: `true`) | Log only, delete nothing |
| `RECONCILE_INTERVAL` | `1h` | Interval in controller mode, at least `1s` |
| `MAX_CONCURRENT_RECONCILES` | `1` | 1 to 100 |
| `RETRY_BACKOFF_BASE` | `1s` | At least `100ms` |
| `MAX_RETRY_ATTEMPTS` | `3` | 0 to 10 |
| `API_RATE_LIMIT` | `10` | Requests per second, up to 1000 |
| `API_BURST` | `15` | Up to 1000 |
| `RECONCILE_TIMEOUT` | `5m` | At least `30s` |
| `LIST_OPERATION_TIMEOUT` | `2m` | At least `10s` |
| `NAMESPACE_FILTER` | empty | One namespace; empty means all |
| `LABEL_SELECTOR` | empty | Label selector for ZFSVolumes |
| `PV_LABEL_SELECTOR` | empty | Label selector for PersistentVolumes |
| `METRICS_PORT` | `8080` | Prometheus metrics |
| `PROBE_PORT` | `8081` | Health probes |
| `ENABLE_LEADER_ELECTION` | `false` | Leader election |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `LOG_FORMAT` | `json` | `json` or `text` |

## Modes

One binary and image serve both:

```bash
./bin/manager --mode=controller            # long-running service (default)
./bin/manager --mode=cronjob --timeout=5m  # clean up once and exit
```

## Troubleshooting

- **❌ Controller fails to start:**
	- 📋 Check logs for configuration validation errors.
	- ✅ Ensure all required environment variables are set and valid.
- **🔍 No orphaned volumes detected:**
	- 🔍 Verify that ZFSVolume, PV, and PVC resources exist and are not associated.
	- 🏷️ Check label and namespace filters.
- **🔐 Permission errors:**
	- 🔐 Ensure RBAC roles and ServiceAccount are correctly configured.
	- 📄 See `deploy/rbac.yaml` for minimal required permissions.
- **⚡ API rate limiting:**
	- ⚙️ Adjust `API_RATE_LIMIT` and `API_BURST` settings if you see throttling errors.
- **📊 Metrics not exposed:**
	- 🔌 Confirm `METRICS_PORT` is set and port is open in your deployment.
