# `go.tryflux.dev/temporal` (`fluxtemporal`)

Canonical Go companion for `go.temporal.io/sdk` on Flux (`fluxd` local Docker & Flux Cloud):

- **`fluxtemporal.Dial`**: Zero-boilerplate connection (`FLUX_API_KEY` -> `grpc.tryflux.dev:443` TLS 1.3; local default `127.0.0.1:7233`), 128 MiB CAS gRPC frame limits, 60s WAN large-payload unary deadline floor, and optional AES-256-GCM E2EE.
- **`AesGcmPayloadCodec`**: Cross-language client-side E2EE (`binary/encrypted`) byte-compatible with Python `flux_temporal`, TypeScript `@flux-systems/temporal`, and Flux Web Console Browser Unlock.
- **`ForkWorkflow`, `PruneBranches`, `BestOfN[T]`, `TreeSearch[T]`**: Sub-microsecond Copy-on-Write workflow branching and speculative parallel rollouts.
