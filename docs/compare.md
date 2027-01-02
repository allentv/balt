---
title: Compare
description: balt vs Fivetran and Airbyte — where each runs, how each is priced, what each promises, and when the managed tools are the better choice.
---

# Compare

balt, [Fivetran](https://www.fivetran.com), and
[Airbyte](https://airbyte.com) all move data from sources into lakehouse and
warehouse targets — but they are different categories of thing. Fivetran is a
managed service you subscribe to. Airbyte is a source-available platform you
run yourself or buy as a cloud service. balt is a library: a Python package
your existing orchestrator executes, with no server and no control plane.
Every balt claim below links to its evidence; competitor facts are quoted from
their own published pages, current as of January 2027.

## At a glance

<!-- Same restack markup as table.catalog: on ≤768px each row becomes a
     card headed by the dimension, cells labeled BALT / FIVETRAN / AIRBYTE. -->
<table class="catalog">
  <thead>
    <tr>
      <th scope="col"></th>
      <th scope="col">balt</th>
      <th scope="col">Fivetran</th>
      <th scope="col">Airbyte</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td>Form</td>
      <td data-label="balt">Python library, Apache 2.0</td>
      <td data-label="Fivetran">Managed service, proprietary</td>
      <td data-label="Airbyte">Source-available platform (<a href="https://docs.airbyte.com/community/licenses">ELv2</a>, not OSI) + cloud service</td>
    </tr>
    <tr>
      <td>Runs</td>
      <td data-label="balt">Inside your orchestrator's tasks</td>
      <td data-label="Fivetran">Fivetran's cloud</td>
      <td data-label="Airbyte">Your infrastructure (self-hosted) or Airbyte Cloud</td>
    </tr>
    <tr>
      <td>Control plane</td>
      <td data-label="balt">None — the orchestrator is the only scheduler</td>
      <td data-label="Fivetran">Vendor-hosted</td>
      <td data-label="Airbyte">Vendor-hosted (Cloud) or yours (self-hosted)</td>
    </tr>
    <tr>
      <td>Connectors</td>
      <td data-label="balt"><a href="/docs/connectors/catalog">89</a>: 64 on the stdlib HTTP transport, 25 with native-driver extras</td>
      <td data-label="Fivetran">700+ (<a href="https://www.fivetran.com/connectors">vendor-published</a>)</td>
      <td data-label="Airbyte">700+ (<a href="https://airbyte.com/connectors">vendor-published</a>)</td>
    </tr>
    <tr>
      <td>Cost model</td>
      <td data-label="balt">No license fee — runs on compute you already pay for</td>
      <td data-label="Fivetran">Usage-based on <a href="https://fivetran.com/docs/core-concepts/usage-based-pricing">Monthly Active Rows</a>, per-connection minimums (<a href="https://fivetran.com/docs/core-concepts/usage-based-pricing/pricing-updates/2026-pricing-updates">2026 update</a>)</td>
      <td data-label="Airbyte">Self-host: no license fee; Cloud: <a href="https://airbyte.com/compare/fivetran-vs-airbyte">capacity-based pricing</a></td>
    </tr>
    <tr>
      <td>Data path</td>
      <td data-label="balt">Arrow IPC streaming from extract to writer — no staging service</td>
      <td data-label="Fivetran">Managed sync pipeline into your destination</td>
      <td data-label="Airbyte">Sync workers speaking the Airbyte protocol</td>
    </tr>
    <tr>
      <td>Schema contract</td>
      <td data-label="balt">Declared fixed schemas; a source drift fails the stream instead of silently reshaping it (<a href="/SPEC">SPEC §1.2</a>)</td>
      <td data-label="Fivetran">Platform detects and applies source schema changes</td>
      <td data-label="Airbyte">Schema auto-detection with per-connection normalization</td>
    </tr>
    <tr>
      <td>Iceberg / Delta</td>
      <td data-label="balt">First-class writers, plus files, relational tables, and warehouses</td>
      <td data-label="Fivetran">Iceberg and Delta destinations offered</td>
      <td data-label="Airbyte">Iceberg-capable data-lake destinations and a Delta destination</td>
    </tr>
    <tr>
      <td>Maturity</td>
      <td data-label="balt">0.4.0 beta — <a href="/docs/support">support policy</a>, no SLA</td>
      <td data-label="Fivetran">Commercial, generally available</td>
      <td data-label="Airbyte">Commercial offering + community</td>
    </tr>
  </tbody>
</table>

## When Fivetran or Airbyte is the right choice

Honest answer first: managed tools win in common situations.

- **You need breadth beyond 89 connectors, today.** Their catalogs are roughly
  7× larger. If half your sources are long-tail SaaS APIs, a managed platform
  reaches further.
- **You don't want to own pipeline code.** Fivetran in particular is fully
  operated for you: no code in your repo, no upgrades to ship, schema drift
  handled by the vendor.
- **You want a contractual SLA and vendor support.** balt's
  [support policy](/docs/support) is explicit that triage is best-effort and
  there is no SLA; a subscription buys commitments balt does not make.

## When balt is the right choice

- **Your orchestrator already runs the pipeline.** Airflow, Prefect, Dagster,
  Luigi, or Temporal executes `extract()` and `write_*()` as ordinary tasks —
  no additional vendor account, API keys, or hosted control plane sits between
  your source and your lakehouse.
- **Data must stay inside your boundary.** The stream flows source → your
  task → your storage; no third-party sync infrastructure sees the rows.
- **Schemas are a contract, not a suggestion.** Streams are declared as frozen
  `StreamSpec` constants; a column added or dropped upstream raises instead of
  silently reshaping tables mid-window
  ([SPEC](/SPEC), [schema ADR](/docs/adr/0002-schemas-are-streamspec-constants)).
- **You price by compute, not by rows moved.** No per-connector fee and no
  Monthly Active Rows billing — the pipeline runs on infrastructure you
  already operate.
- **The target is Iceberg, Delta, or plain files.** These are the core writers,
  not tiered add-ons ([writers](/ARCHITECTURE#writers)).

## The honest tradeoff

balt is version 0.4.0 and labeled beta: 89 connectors against 700+, best-effort
triage, and an API that may change in any minor release — all stated in the
[support policy](/docs/support). Fivetran and Airbyte are mature commercial
products with years of production mileage. Choose deliberately: balt trades
vendor-operated breadth for ownership of the path, the schema contract, and
the bill.

## Sources

- Fivetran pricing model: [Usage-Based Pricing](https://fivetran.com/docs/core-concepts/usage-based-pricing)
  and the [2026 pricing updates](https://fivetran.com/docs/core-concepts/usage-based-pricing/pricing-updates/2026-pricing-updates)
  (fivetran.com, accessed January 2027).
- Airbyte licensing: [Licenses](https://docs.airbyte.com/community/licenses)
  (docs.airbyte.com, accessed January 2027); pricing shape from Airbyte's
  [comparison page](https://airbyte.com/compare/fivetran-vs-airbyte).
- Competitor connector counts are the vendors' own published figures
  ([fivetran.com/connectors](https://www.fivetran.com/connectors),
  [airbyte.com/connectors](https://airbyte.com/connectors)); balt's count is
  generated from the source tree and shown in the
  [catalog](/docs/connectors/catalog).

---

See also: [What is balt?](/docs/intro) · [Quickstart](/docs/quickstart) ·
[Support & stability policy](/docs/support) ·
[BALT specification](/SPEC) · [Writers](/ARCHITECTURE#writers)
