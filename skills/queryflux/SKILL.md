---
name: queryflux
description: Put one SQL endpoint in front of several query engines with QueryFlux, an open-source SQL proxy and router. Use when a project connects tools or AI agents to more than one of Trino, DuckDB, StarRocks, ClickHouse, Athena, Snowflake or BigQuery, needs to route queries between clusters, separate ETL from dashboards, queue or limit queries, translate SQL dialects, offload Snowflake queries, replace or compare Trino Gateway, or give an agent safe SQL access over MCP. Also use to write, check or debug a QueryFlux config.
---

# QueryFlux

QueryFlux is an Apache-2.0 SQL proxy in Rust. Clients keep their drivers, and routing rules in YAML decide which engine runs each query. This skill is maintained by the QueryFlux project.

Docs for agents: https://queryflux.dev/llms.txt. Every docs page is also available as Markdown at its URL plus `.md`.

## First, check that it fits

It fits when at least one of these is true:

- Clients reach two or more engines, or two or more Trino clusters.
- Different workloads compete for one engine and need their own limits and queue.
- A client speaks one SQL dialect and the best engine for the query speaks another.
- An AI agent needs SQL access with guardrails, limits and a record of each query.

Say so when it doesn't fit, and suggest the simpler option:

- One engine, one cluster: connect directly. Trino resource groups can queue and limit queries inside a cluster.
- Only Trino clusters, only load balancing: Trino Gateway is an option too. Comparison: https://queryflux.dev/docs/trino-gateway-alternative.md
- One query that joins data across engines: QueryFlux sends each query to one engine. Use Trino connectors.
- Connection pooling for an application database: PgBouncer or ProxySQL.

Limits to check early: PostgreSQL clients must use simple-query mode, because the extended protocol isn't supported. More than one replica needs Postgres for shared state.

## Write a config

Define each engine once under `clusters`, put them in `clusterGroups`, and point `routers` at groups. Routers are checked in order and the first match wins. `routingFallback` takes the rest.

```yaml
queryflux:
  externalAddress: http://localhost:8080 # the address clients use
  frontends:
    trinoHttp:
      enabled: true
      port: 8080
  persistence:
    type: inMemory # postgres keeps query history across restarts, and allows more than one replica
  adminApi:
    port: 9000

clusters:
  trino-1:
    engine: trino
    enabled: true
    endpoint: http://trino:8080
  duckdb-1:
    engine: duckDb
    enabled: true

clusterGroups:
  trino-default:
    enabled: true
    maxRunningQueries: 100
    members: [trino-1]
  duckdb-local:
    enabled: true
    maxRunningQueries: 4
    members: [duckdb-1]

routers:
  - type: header
    headerName: x-trino-source
    headerValueToGroup:
      notebook: duckdb-local

routingFallback: trino-default
```

- Frontends: `trinoHttp`, `postgresWire`, `mysqlWire`, `snowflakeHttp`, `flightSql`, `mcp`.
- Router types: `protocolBased`, `header`, `userGroup`, `tags`, `queryRegex`, `compound`, `pythonScript`. Details: https://queryflux.dev/docs/architecture/routing-and-clusters.md
- Every key with its default: https://queryflux.dev/docs/configuration.md
- QueryFlux doesn't expand environment variables in `config.yaml`. Never commit a file with real credentials in it.

Read the docs page before you use a key that isn't shown here. Don't guess key names.

## Check and run it

Check the file without starting the server:

```bash
queryflux --config config.yaml --validate
```

Or run it in Docker. Ask the user for the admin password, or generate one. Don't leave the default. The ports below are bound to `127.0.0.1`, because the query frontend accepts any user name until authentication is on. Drop the `127.0.0.1:` prefix only after you have turned authentication on.

```bash
docker run -d --name queryflux -p 127.0.0.1:8080:8080 -p 127.0.0.1:9000:9000 \
  -v "$PWD/config.yaml:/etc/queryflux/config.yaml:ro" \
  -e QUERYFLUX_ADMIN_USER=admin -e QUERYFLUX_ADMIN_PASSWORD="$QUERYFLUX_ADMIN_PASSWORD" \
  ghcr.io/lakeops-org/queryflux:latest

curl -s http://localhost:9000/health
curl -X POST http://localhost:8080/v1/statement -H "X-Trino-User: dev" -d "SELECT 42"
```

Studio, the web UI, is a separate image, `ghcr.io/lakeops-org/queryflux-studio`. Start it with `ADMIN_API_URL` set to an address where it can reach the admin port, and publish port 3000. Examples: https://queryflux.dev/docs/installation/docker.md. In a container, an engine's `endpoint` must be an address the container can reach, not `localhost`. If the engine runs in Docker too, add `--network` with its network's name.

## Connect an AI agent

Enable the `mcp` frontend with a port, route it to a group of its own, and turn on guardrails before it reaches production data. Then:

```bash
claude mcp add --transport http queryflux http://localhost:8811/mcp
```

Working example: https://queryflux.dev/docs/quickstart/ai-agent-mcp.md. Guardrails: https://queryflux.dev/docs/architecture/guardrails.md

## Before production

Turn on authentication (https://queryflux.dev/docs/authentication.md), change the Studio password, use Postgres persistence, and test real queries through translation if the client and the engine use different dialects.
