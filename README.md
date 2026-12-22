<div align="center">

# OpenEBS ZFS Cleanup Controller

**A Kubernetes controller that removes orphaned ZFSVolume resources left behind by OpenEBS ZFS.**<br>
It finds ZFSVolumes with no PersistentVolume or claim and deletes them, on a loop or on a schedule.

[![CI](https://github.com/BlackDark/openebs-zfs-cleanup-controller/actions/workflows/ci.yml/badge.svg)](https://github.com/BlackDark/openebs-zfs-cleanup-controller/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/BlackDark/openebs-zfs-cleanup-controller)](https://github.com/BlackDark/openebs-zfs-cleanup-controller/releases/latest)
[![License](https://img.shields.io/github/license/BlackDark/openebs-zfs-cleanup-controller)](LICENSE)
[![Docker Pulls](https://img.shields.io/docker/pulls/blackdark93/openebs-zfs-cleanup-controller)](https://hub.docker.com/r/blackdark93/openebs-zfs-cleanup-controller)

[Configuration](docs/configuration.md) · [Helm chart](charts/openebs-zfs-cleanup-controller) · [Contributing](CONTRIBUTING.md)

</div>

## Why

ZFSVolume resources can outlive their PersistentVolumes and pile up in the cluster.

- **No manual cleanup**: orphans are found and removed for you.
- **Dry run first**: see what would be deleted before anything is.
- **Two modes**: a long-running controller, or a CronJob that exits when done.
- **Observable**: Prometheus metrics and health probes in controller mode.

## Install

Needs a cluster with the OpenEBS ZFS CSI driver.

```bash
git clone https://github.com/BlackDark/openebs-zfs-cleanup-controller && cd openebs-zfs-cleanup-controller
helm install zfs-cleanup ./charts/openebs-zfs-cleanup-controller --namespace openebs --create-namespace
```

> [!NOTE]
> The chart starts in dry-run mode. Check the logs, then enable deletion and restart the controller:
>
> ```bash
> helm upgrade zfs-cleanup ./charts/openebs-zfs-cleanup-controller -n openebs --set config.dryRun=false
> kubectl rollout restart -n openebs deployment/zfs-cleanup-openebs-zfs-cleanup-controller
> ```

Plain manifests are in [deploy/](deploy). Images: `ghcr.io/blackdark/openebs-zfs-cleanup-controller` and `blackdark93/openebs-zfs-cleanup-controller`.

## Features

### Cleanup

- **Orphan detection**: no PersistentVolume, or a PersistentVolume without a claim unless its reclaim policy is `Retain`.
- **Safety checks**: volumes younger than 5 minutes or annotated `zfs.openebs.io/preserve: "true"` are kept.
- **Filters** by namespace and label selectors.
- **Limits** on API rate, concurrency, retries and timeouts.

All settings and troubleshooting: [docs/configuration.md](docs/configuration.md).

## More

- [Contributing](CONTRIBUTING.md): build, run and test. Issues and PRs are welcome.

---

<p align="center">
<a href="https://github.com/BlackDark/openebs-zfs-cleanup-controller/issues/new">Report a bug</a> · License: <a href="LICENSE">AGPL-3.0</a><br>
<sub>This project is not affiliated with OpenEBS.</sub>
</p>
