---
slug: trino-workload-isolation
title: "Trino workload isolation: ETL and dashboards in two lanes"
seo_title: "Trino workload isolation for ETL and dashboards"
description: Small Trino queries get slow when ETL shares the cluster. We measured resource groups, one proxy queue and two lanes, and only one kept dashboards fast.
summary: A dashboard query that takes 40 ms took seconds while ETL was running. We tried three ways to protect it on the same laptop and measured each one.
authors: [jonathan]
tags: [Guides]
keywords:
  - Trino workload isolation
  - Trino small queries slow
  - Trino resource groups
  - ETL and dashboards
  - query routing
  - query queue
  - QueryFlux
image: img/blog/trino-workload-isolation-hero.jpg
---

Your dashboards load in a blink all morning. At ten o'clock Airflow starts the big joins, and the same dashboards hang. Nobody changed the queries. They just share a Trino cluster with something much bigger.

The usual advice is to add workers or tune resource groups. We wanted to know how far each option gets you, so we took one small dashboard query, ran heavy ETL next to it, and measured four setups on the same laptop.

Two of them use [QueryFlux](/docs/intro), our open-source SQL proxy. It sits between your clients and your engines, sees who sent each query, sends it to the right cluster and holds the extra ones in a queue. Your clients keep one address.

> **A limit on ETL decides when the next big query starts. It does nothing about the big query that's already running, and that's the one your dashboard is waiting for.**

On the shared cluster, the median dashboard query went from 40 ms to 1.6 s. Limiting ETL to one query at a time got it down to 660 ms, but the slow ones still took 2.9 s. With a separate lane for each workload it was 70 ms, and ETL finished about 18% fewer joins per minute than with the limit. The rest of this post is how we got there, what it costs, and the config to copy.

<!-- truncate -->

## How we ran it

We used Trino 484 and QueryFlux 0.4.0. Two kinds of query ran at the same time:

- **The dashboard**: a filter and a `GROUP BY` over 15,000 rows, sent again half a second after each answer.
- **The ETL**: a join of 60 million order lines with their orders. Four loops sent it nonstop, so there was always another one ready. Running alone, one takes about ten seconds.

Every setup was limited to 8 cores in total. The shared cluster had all 8 and an 8 GB heap. When we split it, the dashboard's Trino got 2 cores and 3 GB, and ETL's got 6 cores and 6 GB. We ran each setup with ETL for 75 seconds, three times, and the table shows the median of the three runs.

Three things to know before you read the numbers:

- **It's one laptop.** Look at the differences between the setups, not at the absolute times.
- **The data comes from Trino's built-in TPC-H connector.** So this measures competition for CPU, not object storage or a metastore.
- **ETL ran one query at a time in setups 2, 3 and 4.** In the plain shared cluster, up to four ran together.

| Setup | Dashboard, median | Dashboard, p95 | ETL queries per minute |
| --- | ---: | ---: | ---: |
| No ETL running | 40 ms | 50 ms | none |
| Shared cluster | 1.6 s | 4.2 s | 5.0 |
| Shared cluster, resource groups | 660 ms | 2.9 s | 5.8 |
| Shared cluster, one QueryFlux queue | 43 s | n/a | 5.3 |
| **Two lanes, two clusters** | 70 ms | 130 ms | 4.8 |

*p95 means that 95 of 100 dashboard queries were at least this fast. ETL throughput counts the big joins that finished. With one queue, the dashboard got too few answers for a p95.*

<figure class="blog-figure">
  <img src="/img/blog/trino-workload-isolation-latency.svg" alt="Bar chart of dashboard latency, median and p95. No ETL: 40 ms and 50 ms. Shared cluster: 1.6 s and 4.2 s. Resource groups: 660 ms and 2.9 s. One queue: 43 s. Two lanes: 70 ms and 130 ms." />
  <figcaption>Dashboard latency while ETL runs, with 8 cores in total. The scale is logarithmic: each gridline is ten times the one before.</figcaption>
</figure>

## 1. Shared cluster: small Trino queries get slow behind ETL

With nothing else running, the dashboard query took 40 ms. With ETL next to it, the median was 1.6 s and one in twenty took 4.2 s or more. No query failed and none hit a limit, so nothing shows up in an error log.

We asked Trino where the time went. For the slowest dashboard queries, `system.runtime.queries` showed a few milliseconds in the queue and 10 to 30 ms of planning. The rest was execution, but hardly any of it was work: one query that took 2.9 seconds used 40 ms of CPU. **It was let in right away, and then spent almost all of its time waiting.**

That fits how Trino works. It [shares its worker threads fairly between tasks](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/execution/executor/scheduler/SchedulingQueue.java), but a piece of work that has started can hold its thread for up to about a second. A small query has several stages, each of them may wait, and the waits add up.

We're not the first to see it. [Shopify](https://shopify.engineering/faster-trino-query-execution-infrastructure) found that a query of a few seconds "could take minutes if there were experiment queries running", and moved those to a cluster of their own. A recent [Trino issue](https://github.com/trinodb/trino/issues/30967) reports small Iceberg queries stuck behind large ones for a different reason, on the coordinator.

## 2. Trino resource groups: a better median, a slow tail

[Resource groups](https://trino.io/docs/current/admin/resource-groups.html) are Trino's own answer, and you should start there. They need no new component. We put ETL in a group with `hardConcurrencyLimit: 1` and left the dashboards free. This is the same setup, slightly simplified:

```json
{
  "rootGroups": [
    {
      "name": "etl",
      "softMemoryLimit": "70%",
      "hardConcurrencyLimit": 1,
      "maxQueued": 1000
    },
    {
      "name": "bi",
      "softMemoryLimit": "100%",
      "hardConcurrencyLimit": 50,
      "maxQueued": 1000
    }
  ],
  "selectors": [{ "source": "airflow", "group": "etl" }, { "group": "bi" }]
}
```

It helped. The median fell from 1.6 s to 660 ms, and ETL got faster too: 5.8 joins per minute instead of 5.0, because the joins stopped competing with each other. The slow end moved less. The p95 went from 4.2 s to 2.9 s, which is still a dashboard people notice.

The one ETL query that's allowed in can still use all the threads. Resource groups are, as a [talk from Dune](https://trino.io/assets/blog/trino-fest-2024/dune.pdf) puts it, "only enforced at start of query execution". If your dashboards can live with a few extra seconds now and then, stop at this step.

## 3. One proxy queue for everything

Next we put QueryFlux in front of the shared cluster, with one group for everybody and a limit on running queries. We expected this to be bad, and we ran it because it's the easiest mistake to make with any proxy.

It was much worse than no proxy at all. In each run, the dashboard got only two answers, and each took between 40 and 46 s. The second one arrived after the 75 seconds were over.

The queue is roughly first come, first served. It has no idea that one query needs 40 ms and the next one needs ten seconds, so the dashboard stands in line behind the joins. **A queue protects the cluster. It only protects the dashboard if ETL waits in a different one.**

## 4. Two lanes: separate Trino clusters behind one address

So we gave each workload its own group and its own Trino. The clients keep one address. This is the routing part of the file with real client names (our test clients were called `bi` and `etl`), and the [configuration guide](/docs/configuration) covers the `queryflux:` section with the port and the public address:

```yaml
clusters:
  trino-bi:
    engine: trino
    enabled: true
    endpoint: http://trino-bi:8080
  trino-etl:
    engine: trino
    enabled: true
    endpoint: http://trino-etl:8080

clusterGroups:
  bi:
    enabled: true
    maxRunningQueries: 20
    members: [trino-bi]
  etl:
    enabled: true
    maxRunningQueries: 1 # as in our test; raise it if ETL has room
    maxQueuedQueries: 20
    members: [trino-etl]

routers:
  - type: header
    headerName: x-trino-source
    headerValueToGroup:
      airflow: etl
      Apache Superset: bi

routingFallback: bi
```

Many Trino clients already say who they are. Airflow's Trino hook sends `airflow`, Superset sends `Apache Superset`, and the CLI, the JDBC driver and the Python client all let you set a source. It arrives as the `X-Trino-Source` header, and the [`header` router](/docs/architecture/routing-and-clusters) turns that into a lane. The match is exact, including upper and lower case, so check the `source` column in `system.runtime.queries` first.

In your own scripts it's one argument:

```python
conn = trino.dbapi.connect(
    host="queryflux.internal",
    port=8080,
    user="airflow",
    source="airflow",  # picks the etl lane
)
```

<figure class="blog-figure">
  <img src="/img/blog/trino-workload-isolation-lanes.svg" alt="Dashboards and Airflow connect to one QueryFlux address. Queries with source Apache Superset go to the bi group and its own Trino cluster. Queries with source airflow go to the etl group, where extra queries wait in a queue, and then to a second Trino cluster." />
  <figcaption>One address for the clients, two lanes behind it. Only ETL has to wait.</figcaption>
</figure>

The dashboard's median was 70 ms and its p95 130 ms, while ETL kept its own cluster fully busy. With no ETL at all, the same setup gave 50 ms and 110 ms.

The credit goes to the second cluster, not to the proxy. QueryFlux makes the split practical: clients don't need to know that there are two clusters, extra ETL queries wait [at the proxy](/docs/architecture/routing-and-clusters) instead of piling onto the engine, and moving a workload is one line of config.

ETL pays for it. It has 6 of the 8 cores, so it finished 4.8 joins per minute, compared with 5.8 under resource groups. When no dashboard is open, the other 2 cores sit idle. If that worries you more than a slow dashboard, stay with resource groups.

## Before you split your cluster

1. **Look at where the time goes.** Compare `queued_time_ms` and `planning_time_ms` with the total in `system.runtime.queries`. If it's mostly planning, a second cluster may not be what you need.
2. **Try resource groups first.** They may be enough, and they cost nothing.
3. **Set a source on every client, and give every source a rule.** Then no query lands in a lane by chance. The source is a label the client chooses, so use it for routing and not for security.
4. **Split what you have before you buy more.** Move some of the workers to the second cluster, and give ETL the larger share. You'll also run a second coordinator, and keep catalogs, access rules and upgrades in step on both.
5. **Give each lane its own cluster, and tune the ETL limit there.** Start low, look in the Trino UI at how many ETL queries really run together, and raise the limit until it's the number you want.
6. **Limit the queue, and watch how long queries wait.** The `queryflux_queue_duration_seconds` metric shows it. Without `maxQueuedQueries` it has no end. A query also gives up after five minutes in the queue by default. If your ETL waits longer than that, raise `capacityWaitTimeoutSecs` on the `etl` group, and let the jobs retry.
7. **Set up login and TLS.** The config above is for a test. The [configuration guide](/docs/configuration) has the rest.

QueryFlux isn't the only way to do this. [Trino Gateway](https://trinodb.github.io/trino-gateway/routing-rules/) can also route by source, though a [queue in the gateway](https://github.com/trinodb/trino-gateway/issues/801) is still an open request, and [trino-lb](https://github.com/stackabletech/trino-lb) routes and queues for Trino. QueryFlux does both, and the lanes don't all have to be Trino: the dashboard lane can later be [StarRocks on the same Iceberg tables](/blog/iceberg-trino-starrocks-one-endpoint), behind the same address.

<div class="blog-cta">

Start with the [quickstart](/docs/getting-started), then read [routing and cluster groups](/docs/architecture/routing-and-clusters) to build your own lanes. If you try it on a real workload, [tell us what you measured](https://github.com/lakeops-org/queryflux/discussions).

</div>
