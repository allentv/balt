---
title: Connectors
description: How balt connectors work — a structural protocol, fixed stream schemas, bounded windows — plus the full category list and testing guarantee.
---

# Connectors

## How a connector works

A connector is any object that satisfies the structural `Connector` protocol
declared in `balt.contracts` — there are no base classes and no plugin
registry. Three members are required:

- `name` — the connector's identifier.
- `streams()` — returns the fixed `StreamSpec` declarations: stream name,
  exact `pa.Schema`, write mode, primary key, and partition columns. Schemas
  are constants, validated before anything is extracted: a non-UTC timestamp,
  a partition column outside the schema, or `merge` without a primary key
  raises `ValueError` at construction.
- `extract(stream, window)` — returns Arrow record batches for one declared
  stream over one `ExtractWindow`.

The window is the second half of the contract: a half-open `[start, end)`
interval with timezone-aware UTC bounds (`end` must be greater than `start`;
a naive datetime raises). Bounds always come from a declared window — an
orchestrator's interval, a constant, a workflow input — never from wall-clock
time.

## Supported sources

**89 connectors** ship today — all fixed-schema, window-bounded, and
destination-agnostic. 64 of them run on the standard-library HTTP transport
with no extra dependencies; the 25 with native drivers install through their
extra (see [Install](/README#install)). Every connector package carries its own
README documenting the endpoint mapping, environment variables, and exact
stream schemas.

| Category | Connectors |
| --- | --- |
| Databases, warehouses & catalogs | Postgres, MySQL, SQL Server, Redshift, BigQuery, Snowflake, ClickHouse, Elasticsearch, Neo4j, AWS Glue, Iceberg |
| Files & object storage | SFTP, Azure Blob Storage, Google Cloud Storage |
| Messaging & queues | Kafka, RabbitMQ, Amazon SQS, Google Pub/Sub |
| Search, caches & vector | Algolia, Redis, Valkey, Qdrant, Pinecone, Chromadb |
| Advertising & app stores | Apple Ads, Google Ads, Facebook Ads, Facebook Marketing, LinkedIn Ads, X Ads, Instagram, YouTube Analytics, AppsFlyer, App Store Connect, Google Play Console |
| Analytics & product | Amplitude, Mixpanel, PostHog, Segment, Google Analytics, Statsig |
| AI platforms | Fireworks, Cursor |
| Marketing & SEO | Marketo, Iterable, ConvertKit (Kit), Mailgun, SendGrid, OneSignal, Bitly, Twilio, Google Search Console |
| CRM & sales | Salesforce, HubSpot, Pardot, Zoho, Gong |
| E-commerce & finance | Shopify, Square, Commercetools, Xero, Zuora Billing, RevenueCat, Navan |
| HR & people | Ashby, Deputy, Employment Hero, HiBob, Workday |
| Dev tools & CI/CD | GitHub, Jira, Buildkite, Jenkins, dbt, LaunchDarkly, Vercel |
| Support & collaboration | Zendesk, Intercom, ServiceNow, Slack, Zoom, Confluence, Productboard |
| Identity, security & compliance | Okta, Auth0, Kisi, SafetyCulture |
| Forms & web | Typeform, Webflow |

## Standard library vs extras

The 64 stdlib-HTTP connectors need nothing beyond the core install; the 25
connectors with native drivers install through grouped extras — each source
extra also doubles as the writer extra of the same name:

```bash
# sources with native drivers — databases & warehouses
pip install "balt-etl[postgres,redshift,mysql,sqlserver,bigquery,snowflake,clickhouse,neo4j]"

# sources with native drivers — messaging, caches, search & vector
pip install "balt-etl[kafka,rabbitmq,aws-sqs,google-pubsub,redis,valkey,elasticsearch,algolia,qdrant,pinecone,chromadb]"

# sources with native drivers — storage & misc
pip install "balt-etl[sftp,azure-blob-storage,google-cloud-storage,aws-glue,app-store-connect]"
```

The full install table is in [README: Install](/README#install), including the
destination extras (`iceberg`, `delta`, `duckdb`, and others).

## Test guarantee

Every connector ships tests calling `assert_connector_contract` that cover
five cases: a populated window matching `spec.schema`, an empty zero-row
window yielding a valid zero-row stream, an idempotent rerun of the exact same
`ExtractWindow`, error handling (missing CLI binary, non-zero exit, or
malformed payload), and schema drift — a source column added after the spec
was declared leaves the stream unchanged, while a declared column missing from
the source raises with zero batches emitted. See [AGENTS](/AGENTS) for the
checklist in full.

## Find your connector

The [connector catalog](/docs/connectors/catalog) lists every shipped
connector. Each one has its own README with its endpoint mapping, environment
variables, and exact stream schema — for example the
[GitHub connector README](https://github.com/allentv/balt/tree/main/src/balt/connectors/github/README.md).