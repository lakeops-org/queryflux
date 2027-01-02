---
sidebar_label: When to use QueryFlux
title: When to use a SQL proxy for many engines
description: "When a SQL proxy such as QueryFlux helps: many engines, mixed clients, noisy workloads or AI agents that need SQL. Also when a simpler tool is enough."
keywords: [SQL proxy, query router, multi-engine, Trino, DuckDB, StarRocks, AI agents]
image: img/queryflux-hero-banner.png
---

# When to use QueryFlux

QueryFlux is an open-source SQL proxy and query router. Clients connect to QueryFlux with the drivers they already have — one deployment, a port per protocol — and QueryFlux sends each query to the engine you chose for it. This page helps you decide whether you need that.

## Problems it solves

| What you run into | What QueryFlux does | Where to start |
| --- | --- | --- |
| Every tool has its own connection to every engine | One deployment that speaks Trino HTTP, PostgreSQL, MySQL, Snowflake, Arrow Flight SQL and MCP, each on its own port | [Connect a client](./architecture/frontends/overview.md) |
| Dashboards wait behind heavy ETL queries | Separate groups, each with its own clusters and queue, and a limit on running queries per cluster | [Trino workload isolation](/blog/trino-workload-isolation) |
| Small queries use an expensive warehouse | Rules that send them to Trino, DuckDB or StarRocks on the same Iceberg tables | [Offload Snowflake queries](/blog/offload-snowflake-queries) |
| Moving to another engine means rewriting SQL | Dialect translation with sqlglot, in the proxy | [Query translation](./architecture/query-translation.md) |
| AI agents need data, but not credentials for every engine | One MCP or SQL endpoint with guardrails, limits and a record of each query | [Query from an AI agent](./quickstart/ai-agent-mcp.md) |
| Row filters and masks exist in one app only | Policies from OPA or Cerbos, applied in the proxy for every client | [Access control](./access-control/overview.md) |
| Nobody knows who ran what, and where | Query history, Prometheus metrics and a web UI across all engines | [Studio](./studio.md) |

## When something else is enough

- **You run one engine and one cluster.** Connect to it directly. Trino's own resource groups can already queue and limit queries inside a cluster.
- **You run only Trino clusters and need to balance between them.** Look at [Trino Gateway](https://trinodb.github.io/trino-gateway/) too. See [how the two compare](./trino-gateway-alternative.md).
- **You need one query to join data across engines.** QueryFlux sends each query to one engine. Use an engine with connectors, such as Trino, behind it.
- **You need connection pooling for an application database.** PgBouncer and ProxySQL are made for that. QueryFlux is for analytical engines.

## Check these before you start

- **PostgreSQL clients must use simple-query mode.** The PostgreSQL frontend doesn't support the extended protocol yet, which many drivers and ORMs use for prepared statements. See [the limits of this frontend](./architecture/frontends/postgres-wire.md).
- **Translation doesn't cover everything.** sqlglot covers more than 30 dialects, but test the queries you care about before you move a workload to an engine with another dialect.
- **More than one replica needs Postgres.** It holds the shared limits, config and query history. See [multi-replica operations](./operations/multi-replica.md).

## Try it

[Run it without Docker](./quickstart/local-duckdb.md) to see a Trino client query DuckDB on your laptop, or [start the Docker stack](./quickstart/first-query.md) with Trino and the web UI.

Using an AI coding assistant? Add the QueryFlux skill, and it can write and check your config:

```bash
npx skills add https://queryflux.dev
```
