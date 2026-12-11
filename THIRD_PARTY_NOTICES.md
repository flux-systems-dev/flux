# Third-Party Notices

Flux (`fluxd`) incorporates or links against open-source software components and protocol definitions from the following projects. Their original copyright notices and license terms apply to those respective components.

---

## 1. Temporal Protocol Definitions (`temporal-api`)

- **Location:** `crates/flux-proto/proto/temporal/`
- **Upstream:** https://github.com/temporalio/api
- **Copyright:** Copyright (c) Temporal Technologies Inc. All rights reserved.
- **License:** MIT License (full text preserved at `crates/flux-proto/proto/LICENSE-temporal-api`).

---

## 2. Protocol Buffers & gRPC Runtime (`prost`, `prost-types`, `tonic`, `protox`)

- **Crates:** `prost`, `prost-types`, `tonic`, `tonic-types`, `tonic-build`, `protox`
- **Upstream:** https://github.com/tokio-rs/prost and https://github.com/hyperium/tonic
- **License:** Apache License, Version 2.0 (`prost`, `prost-types`, `protox`) and MIT License (`tonic`, `tonic-types`, `tonic-build`).
- **Google Well-Known Types:** Protobuf well-known descriptor definitions bundled by `prost-types` / `protox` are Copyright 2008 Google Inc., licensed under the BSD-3-Clause license.

---

## 3. Cryptography & TLS (`ring`, `rustls`, `tokio-rustls`, `rustls-webpki`, `rustls-pki-types`, `blake3`)

- **`ring`:** Copyright Brian Smith and contributors. Licensed under the ISC-style license, MIT, and OpenSSL / BoringSSL BSD-style licenses (includes cryptographic routines derived from BoringSSL, Copyright Google Inc. and the OpenSSL Project Authors).
- **`rustls`, `tokio-rustls`, `rustls-webpki`, `rustls-pki-types`:** Licensed under Apache-2.0 OR ISC OR MIT.
- **`blake3`:** Copyright Jack O'Connor and Samuel Neves. Licensed under CC0-1.0 OR Apache-2.0.

---

## 4. Async Runtime, HTTP, Allocator, Time & Storage (`tokio`, `axum`, `tower`, `mimalloc`, `jiff`, `hashbrown`, `xxhash-rust`, `matchit`, `rusqlite`)

- **`tokio`, `tokio-stream`, `hyper`, `hyper-util`, `axum`, `tower`, `tower-http`, `bytes`:** Copyright Tokio Contributors. Licensed under the MIT License.
- **`matchit`:** Copyright Ibraheem Ahmed. Licensed under MIT AND BSD-3-Clause.
- **`hashbrown`, `serde`, `serde_json`, `clap`, `libc`, `io-uring`, `base64`, `getrandom`, `fs2`, `flate2`:** Licensed under Apache-2.0 OR MIT.
- **`xxhash-rust`:** Licensed under BSL-1.0 (Boost Software License 1.0).
- **`hdrhistogram`:** Dual-licensed under MIT OR Apache-2.0.
- **`jiff` & `jiff-tzdb`:** Copyright Andrew Gallant. Dual-licensed under Unlicense OR MIT (IANA Time Zone Database is dedicated to the Public Domain).
- **`mimalloc` & `libmimalloc-sys`:** Rust wrapper licensed under MIT; Microsoft `mimalloc` allocator Copyright (c) Microsoft Corporation, licensed under the MIT License.
- **`rusqlite` & Bundled SQLite:** `rusqlite` Rust bindings are licensed under the MIT License; the underlying SQLite C library is dedicated to the Public Domain.

---

## 5. Web Console (`ui/`) Frontend Dependencies

- **React & ReactDOM (`react`, `react-dom`):** Copyright Meta Platforms, Inc. and affiliates. Licensed under the MIT License.
- **Vite (`vite`, `@vitejs/plugin-react`):** Copyright Evan You and Vite contributors. Licensed under the MIT License.
- **Tailwind CSS (`tailwindcss`, `tailwind-merge`, `clsx`, `class-variance-authority`):** Licensed under the MIT License / Apache-2.0.
- **Radix UI (`@radix-ui/react-*`):** Copyright WorkOS. Licensed under the MIT License.
- **TanStack Query (`@tanstack/react-query`):** Copyright Tanner Linsley. Licensed under the MIT License.
- **Lucide (`lucide-react`):** Copyright Lucide Contributors. Licensed under the ISC License.
