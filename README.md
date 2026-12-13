# Synthetic connector

A deterministic external fixture provider. It produces versioned CSV originals with `event_id`, `event_time` and `value` columns. Each file has a fixed partition ordinal, source locator and version, and each event has a stable ordinal within the view. Changing the seed or fixture shape changes the view identity.

Install the `SyntheticConnection` CRD once through the matching `prokrust-crds` chart. Install the controller chart in the Prokrust installation namespace with immutable image and descriptor digests. Supply `controllerApiServerEndpoints` for Kubernetes API access under system default-deny, namespaced workspace RoleBindings, the runtime ServiceAccount and storage egress. Enable the generated descriptor through platform installation configuration. Connection roots are drained and removed by the controller before controller uninstall.

```yaml
apiVersion: sources.prokrust.ai/v1beta1
kind: SyntheticConnection
metadata:
  name: fixture
spec:
  seed: 42
  partitions: 4
  rowsPerPartition: 10
```

Use selector `{schemaVersion: v1, config: {dataset: events}}`. Staging emits whole CSV files, including a header for an empty partition. The runtime meters generated CSV bytes and data rows. Synthetic discovery makes no remote source requests.

To run a local scan without a cluster, use `cargo test --locked --test scan`.
The fixture plans and stages one partition in memory and checks the exact CSV
bytes for both four rows and an empty partition.

## Build and check

Use Rustup with the toolchain in `rust-toolchain.toml`, Git, CMake, a C/C++
toolchain, Python 3.12 or later, Go 1.23 or later, and Helm 3.19. The tests use local fixtures.
Cargo fetches the [connector SDK](https://github.com/prokrust-ai/connector-sdk)
and protocol at the exact public revision in `Cargo.lock`.

```sh
sh scripts/check.sh
docker build --target runtime --build-arg PROKRUST_BUILD_VERSION=1.0.0-dev -t connector-synthetic:dev .
```

The check runs formatting, Clippy, locked tests and chart renders. The Docker
image runs the connector runtime by default. Pass `controller` for controller
mode. Running either mode requires the corresponding installation resources.

Use `sh scripts/check.sh admission` to exercise the rendered policies against
the Go tests from the locked SDK. Reference checks compare the rendered CRD,
descriptor and committed SDK catalog without recompiling the controller.
CI leaves Dockerfile and binary finalizer validation to the release build.

## Contribute

Edit `descriptor/` and keep the copies in
`charts/connector-synthetic/files/registry/` in sync. The chart under
`charts/prokrust-synthetic-crds/` contains the provider's CRD source.
Coordinate schema changes with the core CRD release before installation.
For SDK updates, change every SDK revision in `Cargo.toml` and update
`Cargo.lock`. From the matching SDK checkout, run
`python3 scripts/export-status-reference.py --provider /path/to/connector-synthetic`.
Review the generated condition catalog and rerun this repository's checks.

## Releases

To cut a release candidate, merge `main` into `pre-release` through a pull
request using a merge commit. For a stable release, merge `main` into
`release` the same way. [Promotion](.github/workflows/promote.yml) tags
the tested `main` commit. [Publication](.github/workflows/publish.yml) uses
one version for the GitHub release, runtime image, descriptor and both signed
Helm charts.

- Install the [controller](charts/connector-synthetic/README.md) from `oci://ar.prokrust.io/charts/connector-synthetic`.
- The shared `prokrust-crds` chart uses `oci://ar.prokrust.io/charts/prokrust-synthetic-crds`
  as an optional dependency. Set `features.connectors.synthetic=true` there.
  Keep a single owner for the CRD in each cluster.

Use a verified release for installation. Local builds are for development.

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.
