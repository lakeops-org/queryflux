---
sidebar_label: Trino Gateway comparison
title: "Trino Gateway alternative: QueryFlux compared"
description: "Trino Gateway routes between Trino clusters. QueryFlux also routes to DuckDB, StarRocks, Athena and ClickHouse. What each one does, and which to choose."
keywords: [Trino Gateway alternative, Trino Gateway, Trino proxy, Trino load balancer, query routing]
image: img/queryflux-hero-banner.png
---

# QueryFlux and Trino Gateway compared

[Trino Gateway](https://trinodb.github.io/trino-gateway/) is the Trino project's load balancer and routing gateway for several Trino clusters. QueryFlux does that job too, and also routes to engines that aren't Trino, translates the SQL for them, and limits and queues queries in the proxy.

**In short:** if every backend is Trino and will stay Trino, Trino Gateway is a good choice. If you run Trino next to DuckDB, StarRocks, Athena, ClickHouse or Snowflake, or you have clients that don't speak Trino, use QueryFlux.

## Side by side

| | Trino Gateway | QueryFlux |
| --- | --- | --- |
| Backends | Clusters that support the Trino client protocol and REST API. Its docs say that Athena doesn't work. | Trino, DuckDB, StarRocks, ClickHouse, Athena, and Snowflake, BigQuery, Databricks and others through ADBC |
| Clients | Trino clients | Trino, PostgreSQL, MySQL, Snowflake, Arrow Flight SQL and MCP clients |
| Routing rules | A routing group header, MVEL rules on the request and query, or an external service | Protocol, header, tags, a regex on the SQL, compound rules or a Python function |
| SQL translation | Not described in its docs | Yes, with sqlglot, when the client and the engine use different dialects |
| Limits and queueing | Not described in its docs. Trino's resource groups do this inside each cluster. | In the proxy: a queue for each group, and a limit on running queries for each cluster in it |
| Health checks | Yes | Yes, and an optional circuit breaker for each cluster |
| Sign-in for queries | Passed through to Trino, with an optional client-certificate bridge | Static users, OIDC or LDAP in the proxy, or passed through to Trino |
| Row filters and masks | Not described in its docs. Trino's own access control applies. | Policies from OPA or Cerbos, for every engine |
| Web UI and query history | Yes | Yes. Postgres keeps the history across restarts. |
| Needs | Java 25, and a MySQL, PostgreSQL or Oracle database | One binary or container. Postgres is optional for a single instance. |
| License | Apache 2.0 | Apache 2.0 |

Checked on January 1, 2027, against the documentation of Trino Gateway 23 and QueryFlux 0.4.0. If something here is out of date, [open an issue](https://github.com/lakeops-org/queryflux/issues).

## The same rule in QueryFlux

A common Trino Gateway rule sends Airflow to an ETL cluster by its `X-Trino-Source` header, and everything else to the main one. In QueryFlux it looks like this:

```yaml title="config.yaml"
queryflux:
  externalAddress: http://localhost:8080
  frontends:
    trinoHttp:
      enabled: true
      port: 8080

clusters:
  trino-main:
    engine: trino
    enabled: true
    endpoint: http://trino-main:8080
  trino-etl:
    engine: trino
    enabled: true
    endpoint: http://trino-etl:8080

clusterGroups:
  main:
    enabled: true
    maxRunningQueries: 50
    members: [trino-main]
  etl:
    enabled: true
    maxRunningQueries: 5
    maxQueuedQueries: 50
    members: [trino-etl]

routers:
  - type: header
    headerName: x-trino-source
    headerValueToGroup:
      airflow: etl

routingFallback: main
```

Trino clients change only the host they connect to. Set `externalAddress` to the address that clients use, because Trino clients follow the links QueryFlux returns.

To add an engine that isn't Trino, define it under `clusters`, give it a group, and point a rule at that group. The clients stay as they are.

## Try both

You can put QueryFlux in front of one cluster and move one client at a time, while the rest stay on Trino Gateway. [Route your first query](./quickstart/first-query.md) starts QueryFlux, Trino and the web UI with Docker Compose.

- [Routing and cluster groups](./architecture/routing-and-clusters.md): every rule type and how a cluster is picked
- [When to use QueryFlux](./when-to-use.md): the problems it solves, and when you don't need it
- [Trino workload isolation](/blog/trino-workload-isolation): ETL and dashboards in two lanes
