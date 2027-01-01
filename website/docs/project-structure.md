---
sidebar_position: 3
sidebar_label: Project Structure
title: "Project structure: repository and Rust crates"
description: "A map of the QueryFlux repository: what each Rust crate is responsible for, and where to find the examples, Docker files, Helm chart, dashboards and docs."
image: img/queryflux-hero-banner.png
---
# Project structure

High-level layout of the QueryFlux repository. Crate responsibilities also appear in **[Development](/docs/development)**; runnable stacks are in **[Getting started](/docs/getting-started)**.

## Layout

```
queryflux/
├── Cargo.toml · Cargo.lock · rust-toolchain.toml
├── Makefile                      # dev, test, compose helpers
├── requirements.txt              # Python deps (sqlglot) for translation
├── config.example.yaml           # Full config reference
├── config.local.yaml             # Local overrides (compose-oriented; optional in clones)
├── README.md · LICENSE
├── development.md · contribute.md · benchmark.md
│
├── crates/                       # Rust workspace (see below)
├── examples/                     # Docker Compose examples (minimal, observability, full stack)
│   ├── minimal-trino/
│   ├── minimal-inmemory/
│   ├── quickstart/
│   ├── with-prometheus-grafana/
│   ├── full-stack/
│   └── README.md
├── docker/
│   ├── docker-compose.yml        # Stack used by `make env`
│   ├── test/                     # E2E stack (`docker-compose.test.yml`, fakesnow)
│   ├── fixtures/                 # SQL init, TPCH helpers, test data seeds
│   └── queryflux/                # QueryFlux container build
├── website/                      # Documentation site (Next.js)
├── grafana/                      # Dashboards & provisioning
├── prometheus/                   # Example scrape config (host-oriented)
└── .github/workflows/            # CI (tests, benchmarks, images, etc.)
```

## Rust workspace (`crates/`)

| Crate | Role |
| --- | --- |
| `queryflux` | Main binary: config, wiring, admin HTTP, engine registration |
| `queryflux-core` | Shared types, config structs, session & engine registry |
| `queryflux-config` | Loading YAML / env into proxy config |
| `queryflux-frontend` | Trino HTTP, PostgreSQL wire, MySQL wire, Flight SQL, Snowflake, dispatch |
| `queryflux-engine-adapters` | Trino, DuckDB, StarRocks, Athena, ADBC, … |
| `queryflux-cluster-manager` | Cluster groups, load balancing, queueing |
| `queryflux-routing` | Router chain, `routingFallback`, script routing |
| `queryflux-persistence` | In-memory & PostgreSQL stores, Refinery migrations (`queryflux migrate`) |
| `queryflux-sql` | Everything about a SQL text: parsing and classification, fingerprints, access-control extraction, translation (sqlglot via PyO3) |
| `queryflux-metrics` | Prometheus instrumentation |
| `queryflux-auth` | Auth providers & authorization plumbing |
| `queryflux-bench` | Proxy overhead benchmarks (mock backends) |
| `queryflux-e2e-tests` | Integration tests behind Docker |

Authoritative workspace membership is **`Cargo.toml`** `[workspace] members`.

## UI and ops

| Path | Purpose |
| --- | --- |
| [queryflux-studio](https://github.com/lakeops-org/queryflux-studio) | Separate QueryFlux Studio repository: clusters, queries, routing — talks to QueryFlux **admin API** |
| `examples/` | **Self-contained** compose files; run from each subdirectory |
| `docker/` | Compose for **repo development** (`make env` / `make test-e2e`) and **Dockerfile** trees |
| `grafana/` · `prometheus/` | Dashboards and sample Prometheus config |
| `website/` | Documentation site (Next.js); edit **`website/docs/`** for published content |
