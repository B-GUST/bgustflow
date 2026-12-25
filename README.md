# `bgustflow`

[![Crates.io](https://img.shields.io/crates/v/bgustflow.svg)](https://crates.io/crates/bgustflow) [![Docs.rs](https://docs.rs/bgustflow/badge.svg)](https://docs.rs/bgustflow) [![License](https://img.shields.io/badge/license-AGPL--3.0%20%7C%20Commercial-orange.svg)](./LICENSE) [![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](https://www.rust-lang.org) [![GitHub](https://img.shields.io/badge/github-B--GUST%2Fbgustflow-181717.svg)](https://github.com/B-GUST/bgustflow) [![Showcase](https://img.shields.io/badge/showcase-bgustops.com-f97316.svg)](https://bgustops.com/portfolio/bgustflow-swarm) [![Docs](https://img.shields.io/badge/docs-mdBook-blue.svg)](https://bgustops.com/docs)

**Declarative YAML DAG Workflow Engine and Asynchronous AI Automation Orchestrator built in Rust (`Axum` + `petgraph` + `SurrealDB`).**

---

## Features

- **Declarative YAML DAGs** — Define multi-step ETL, distillation, evaluation, and inference pipelines with automatic topological sorting and cycle detection (`petgraph`).
- **Asynchronous Execution Engine (`Tokio`)** — Parallel branch execution with persistent state tracking in SurrealDB.
- **REST & OpenAPI Control Plane** — Trigger, monitor, and audit workflow runs via `Axum` + `utoipa-swagger-ui`.

## Installation & Quickstart

```bash
cargo install bgustflow
bgustflow
```

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `JWT_SECRET` | — | JWT signing secret for API authentication |
| `SERVICE_API_KEY` | — | Internal service-to-service API key |
| `SURREALDB_ENDPOINT` | `127.0.0.1:8001` | SurrealDB connection endpoint |
| `SURREALDB_NS` / `SURREALDB_DB` | `bgust` / `bgustflow` | Namespace and database |
| `REDPANDA_ENDPOINT` | `localhost:9094` | Kafka/Redpanda event broker endpoint |
| `ALLOWED_ORIGINS` | `http://localhost:3000` | Allowed CORS origins |
| `RUST_LOG` | `info,bgustflow=debug` | Structured log filter |

## Attributions & Credits

- [`petgraph`](https://github.com/petgraph/petgraph) (MIT / Apache-2.0) — Graph data structures and topological DAG algorithms
- [`surrealdb`](https://github.com/surrealdb/surrealdb) (BSL-1.1 core / Apache-2.0 SDK) — Workflow state persistence
- [`axum`](https://github.com/tokio-rs/axum), [`serde_yaml`](https://github.com/dtolnay/serde-yaml), [`utoipa`](https://github.com/juhaku/utoipa), [`bgust-common`](https://github.com/B-GUST/bgust-common)

---

## Contributing

Contributions from the open-source community are warmly welcome!

1. Fork this repository and create a branch (`git checkout -b feat/your-improvement`).
2. Run formatting, linting, and tests before opening a PR:
   ```bash
   cargo fmt --check
   CARGO_BUILD_JOBS=2 cargo clippy -j 2 --all-targets
   CARGO_BUILD_JOBS=2 cargo test -j 2
   ```
3. Follow the guidelines in [`CONTRIBUTING.md`](./CONTRIBUTING.md) and never commit `.env` files, credentials, or binary model weights.
4. Open a Pull Request describing **why** the change matters, **what** changed, and **how** it was tested.

---

## License

Dual-licensed under **AGPL-3.0-only** ([`LICENSE`](./LICENSE)) and the optional **B-GUST Commercial License** ([`COMMERCIAL_LICENSE.md`](./COMMERCIAL_LICENSE.md)).
