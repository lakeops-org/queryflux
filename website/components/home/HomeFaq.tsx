import type { ReactNode } from "react";
import JsonLd from "@/components/json-ld";
import Link from "@/components/link";
import SectionHeader from "./SectionHeader";
import styles from "./styles.module.css";

type Faq = {
  q: string;
  /** Plain text for FAQPage JSON-LD (no JSX). */
  plain: string;
  a: ReactNode;
};

const FAQS: Faq[] = [
  {
    q: "Do I have to move my data?",
    plain:
      "No. QueryFlux sits in front of the engines you already run and forwards queries to them. Your data stays where it is.",
    a: "No. QueryFlux sits in front of the engines you already run and forwards queries to them. Your data stays where it is.",
  },
  {
    q: "Which engines and clients does it work with?",
    plain:
      "Clients connect over Trino HTTP, PostgreSQL, MySQL, Snowflake, Arrow Flight SQL or MCP. Queries run on Trino, DuckDB, StarRocks, ClickHouse and Athena, and through ADBC on Snowflake, BigQuery, Databricks, Redshift, PostgreSQL, MySQL and more.",
    a: (
      <>
        Clients connect over Trino HTTP, PostgreSQL, MySQL, Snowflake, Arrow Flight SQL or MCP.
        Queries run on Trino, DuckDB, StarRocks, ClickHouse and Athena, and through ADBC on
        Snowflake, BigQuery, Databricks, Redshift, PostgreSQL, MySQL and more.
      </>
    ),
  },
  {
    q: "How does it decide which engine runs a query?",
    plain:
      "Routing rules you write, checked in order: by protocol, user, tags, a SQL pattern, or a Python function. The first match picks a cluster group, and the group spreads queries across its members.",
    a: (
      <>
        Routing rules you write, checked in order: by protocol, user, tags, a SQL pattern, or a
        Python function. The first match picks a cluster group, and the group spreads queries across
        its members. See <Link to="/docs/architecture/routing-and-clusters">routing</Link>.
      </>
    ),
  },
  {
    q: "How is it different from Trino Gateway?",
    plain:
      "Trino Gateway balances and routes queries between Trino clusters. QueryFlux does that too, and also routes to engines such as DuckDB, StarRocks, ClickHouse, Athena and Snowflake, accepts clients that don't speak Trino, translates the SQL dialect, and limits and queues queries for each group.",
    a: (
      <>
        Trino Gateway balances and routes queries between Trino clusters. QueryFlux does that too,
        and also routes to engines such as DuckDB, StarRocks, ClickHouse, Athena and Snowflake,
        accepts clients that don&apos;t speak Trino, translates the SQL dialect, and limits and
        queues queries for each group. See{" "}
        <Link to="/docs/trino-gateway-alternative">the comparison</Link>.
      </>
    ),
  },
  {
    q: "How do I stop an agent from doing damage?",
    plain:
      "Turn on guardrails (read-only, row limits, a required WHERE clause on chosen tables, or your own Python or webhook checks) and access policies with row filters and column masks. They run in the query path for every protocol. Route agents to their own group with its own concurrency limit so they cannot crowd out other work.",
    a: (
      <>
        Turn on guardrails (read-only, row limits, a required WHERE clause on chosen tables, or your
        own Python or webhook checks) and access policies with row filters and column masks. They
        run in the query path for every protocol. Route agents to their own group with its own
        concurrency limit, so they can&apos;t crowd out other work. See{" "}
        <Link to="/docs/architecture/guardrails">guardrails</Link>.
      </>
    ),
  },
  {
    q: "Can I see what an agent did?",
    plain:
      "Yes. Every query records the agent, conversation, step and tool call, and Studio replays a conversation step by step.",
    a: (
      <>
        Yes. Every query records the agent, conversation, step and tool call, and Studio replays a
        conversation step by step. See <Link to="/docs/agentic/overview">agentic AI</Link>.
      </>
    ),
  },
  {
    q: "Where does it run?",
    plain:
      "In your environment. QueryFlux is Apache-2.0 open source: run it with Docker or Helm, as one proxy or a set of replicas. Workers next to your applications are coming in 0.5.0.",
    a: "In your environment. QueryFlux is Apache-2.0 open source: run it with Docker or Helm, as one proxy or a set of replicas. Workers next to your applications are coming in 0.5.0.",
  },
  {
    q: "How much latency does it add?",
    plain: "About 0.12 ms at p50 on the proxy path, measured with the benchmark in the repo.",
    a: (
      <>
        About 0.12 ms at p50 on the proxy path, measured with the benchmark in the repo. See{" "}
        <Link to="/docs/benchmarks">benchmarks</Link>.
      </>
    ),
  },
];

function faqPageJsonLd() {
  return {
    "@context": "https://schema.org",
    "@type": "FAQPage",
    mainEntity: FAQS.map((f) => ({
      "@type": "Question",
      name: f.q,
      acceptedAnswer: {
        "@type": "Answer",
        text: f.plain,
      },
    })),
  };
}

export default function HomeFaq(): ReactNode {
  return (
    <section className={styles.section} aria-labelledby="home-faq">
      <JsonLd data={faqPageJsonLd()} />
      <div className="container">
        <SectionHeader id="home-faq" eyebrow="FAQ" title="Questions teams ask first" center />
        <div className={styles.faqList}>
          {FAQS.map((f) => (
            <details key={f.q} className={styles.faqItem}>
              <summary className={styles.faqQuestion}>{f.q}</summary>
              <p className={styles.faqAnswer}>{f.a}</p>
            </details>
          ))}
        </div>
      </div>
    </section>
  );
}
