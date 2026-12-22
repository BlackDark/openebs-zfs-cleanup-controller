# Contributing

Needs Go (version in `mise.toml`) and Docker. `mise run check` runs format, vet, lint, tests and Helm lint.

## Releasing

release-please keeps a release PR with the next version and changelog. Merging it tags `vX.Y.Z`, pushes the image to GHCR and Docker Hub, and releases the Helm chart. Chart and app share one version.

The release PR starts no CI by itself: close and reopen it. To publish an existing tag again, run `Docker Builds` or `Release Charts` with that `tag`.

If publishing fails, use **Re-run failed jobs**, or run `Docker Builds` and `Release Charts` from `main` with the tag. **Re-run all jobs** publishes nothing, because the release already exists.

## Build and run


```bash
# Build the unified binary (works for both controller and cronjob modes)
make build

# Build Docker image
make docker-build
```

## Running

```bash
# Run as controller (long-running service) - default mode
make run

# Run as one-time job
make run-cronjob

# Or run directly with mode flags
./bin/manager --mode=controller
./bin/manager --mode=cronjob --timeout=10m
```

## Make targets

```bash
# Run tests
make test

# Format code
make fmt

# Run linter
make vet
```

## Local testing

```bash
# build the binaries
make build

# Load envs
echo "DRY_RUN=true" > .env                                     
echo "RECONCILE_INTERVAL=30s" >> .env
echo "LOG_LEVEL=debug" >> .env

export $(cat .env | xargs)

./bin/manager --mode=cronjob
```
