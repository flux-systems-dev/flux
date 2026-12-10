# Contributing to Flux

Thank you for your interest in contributing to Flux! Bug reports, Temporal SDK compatibility test cases, documentation improvements, and pull requests are welcome.

## How Changes Work

* Only maintainers of `@flux-systems-dev` have write access to `main`.
* External contributors propose changes by **forking** this repository, pushing a branch to their fork, and opening a **Pull Request** against `main`.
* Every pull request must pass the automated Rust workspace build and test suite (`Build & Test (Ubuntu)`) and maintainer code review before merging.

## Building & Testing Locally

Follow [docs/local-development.md](./docs/local-development.md) to set up `rustc` (`1.85+`) and `protoc`, then run:

```bash
cargo build --release --workspace --locked
cargo test --release --workspace --locked
```

## Contributor License Grant (Inbound = `Apache-2.0`)

Because Flux's single-node server crates are distributed under `BUSL-1.1` (converting automatically to `Apache-2.0` after 4 years) while client SDKs (`sdk/*`), test suites (`tests/*`), and Flux Cloud / Enterprise editions are distributed under `Apache-2.0 OR MIT` and commercial licenses:

By submitting a pull request, patch, or other contribution to this repository, you confirm that:

1. The contribution is your original work (or you have the legal right to submit it), and
2. You license your contribution to **The Flux Authors, operating as Flux Systems (`https://tryflux.dev`), and its corporate successors and assigns**, as well as to all recipients of this repository, under the permissive [**Apache License, Version 2.0**](https://www.apache.org/licenses/LICENSE-2.0) (with no additional terms or conditions), allowing your contribution to be included in both open-source / `BUSL-1.1` releases and commercial Flux distributions.
