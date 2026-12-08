# ADR 0007: Zero recurring cost, and how the design changes at scale

- Status: Accepted
- Date: 2026-12-07

## Context

The project has one constraint above the others: it runs at **zero recurring cost**. Anyone should be able to
clone it and run it without a bill, and it should not stop working when a trial or credit expires. That constraint
shapes the architecture, not just the bill.

Databricks Free Edition is the processing environment because it is intended to remain free. It also restricts
outbound internet access, so the workspace cannot download the FDA files directly. The files have to be fetched,
landed, profiled, and parsed outside Databricks, then uploaded to a Unity Catalog volume. The same constraint rules
out paid storage and managed services such as S3, DynamoDB, Lambda, and Step Functions.

The repository is early. Silver and gold are not built yet, and neither are some components expected in a
lakehouse: orchestration, infrastructure as code, status reporting, manifest migrations, and some quality gates.
This ADR records the choices the constraint forces, and describes each area in three stages: today, next while
still free, and at scale or with a budget.

## Decision

1. **Zero recurring cost remains the constraint.** No component may depend on trial credits or introductory free
   tiers that expire. If a free option stops being free, this ADR is revisited rather than quietly paying.

2. **Downloading, landing, profiling, parsing, and uploading run outside Databricks.** Free Edition cannot reach
   the FDA, and a laptop is the zero-cost compute that can. GitHub Actions is the next free runner for monthly
   runs. This is a platform constraint, not a temporary preference. At larger scale, compute that can reach the
   source, or a download to object storage followed by Auto Loader, replaces the laptop.

3. **SQLite is the working manifest.** The pipeline has a single writer, and SQLite needs no service, no network
   connection, and no credentials. Each upload also writes a one-line `upload.json` marker to the volume, and a view
   over the markers is the Databricks-side manifest (ADR 0002). That avoids a cloud database and the shared-writer
   problem. At larger scale, a Delta table in Unity Catalog, or a hosted key-value store or database, replaces it.

4. **Raw zips stay on the laptop for now.** They are large but manageable, and they can be downloaded again.
   Cloudflare R2's free tier is the fallback when runs move to GitHub Actions, whose runners keep no disk between
   runs. Object storage replaces the laptop when the raw data outgrows it or CI needs shared storage.

5. **Databricks Free Edition runs silver and gold.** It is free, and its compute and network limits are accepted.
   A paid workspace removes those limits at a recurring cost, which is the change this decision avoids.

6. **GitHub Actions is the first orchestrator for the outside-Databricks stages.** A `maude-lakehouse run` command
   chains download, parse, and upload locally. A GitHub Actions workflow runs it monthly and on manual dispatch,
   including backfills, with bounded retries, a run summary, and run history, then triggers the silver step. A
   managed orchestrator is for when GitHub Actions' limits bind, not for the first automated run.

7. **Unattended runs use an unattended identity.** A Databricks service principal if Free Edition supports it;
   otherwise a scoped token in GitHub Actions secrets with a rotation plan. Local runs keep the user OAuth session.

8. **The free work is sequenced, not excluded.** Silver and gold, orchestration, infrastructure as code, status
   reporting, manifest migrations, and quality gates are all achievable on the free stack. The table below records
   each area; the README roadmap orders the work.

## Key choices

Free-tier details are as of the date above.

| Area | Today | Next (still free) | At scale or with a budget |
|---|---|---|---|
| Download and parse | Download, land, profile and parse on a laptop. Free Edition cannot reach the FDA; a local Python reader is free and fast enough for 89 million records. Bronze is uploaded to a Unity Catalog volume | A `maude-lakehouse run` command on a GitHub Actions runner for monthly runs, and a documented threshold (file size, runtime, memory) for moving parsing off the laptop | Cloud compute that can reach the source, or download to object storage and Auto Loader, once compute with outbound access is available or parsing outgrows the laptop's time or memory |
| Manifest | SQLite `metadata/ingestion.db`: one writer, no service, no Databricks connection. Each upload writes an `upload.json` marker; a view over the markers is the Databricks-side manifest | Versioned migrations, backup and export, the manifest archived with uploads (the volume, or R2 as the fallback, as its CI home), and a `pipeline_runs` table for run records | A Delta table in Unity Catalog or a hosted key-value store or database, once there's more than one writer or the need for time travel |
| Raw zips | Content-addressed zips on the laptop, re-downloadable from the FDA | R2's free tier, or the volume, when GitHub Actions needs shared storage | Object storage such as S3, when the raw data outgrows R2's free tier or more than one system needs it |
| Silver and gold | Bronze only: no Delta silver tables, dbt project, gold marts or dimensional model | One family end-to-end with a Delta `MERGE`, batch control, and idempotent re-runs (ADR 0005); dbt Core with `dbt-databricks`; tests (`unique`, `not_null`, `relationships`) and source freshness; one gold mart and a sample query. Then the remaining families, including patient and problem codes | A larger dbt project; dbt Cloud only if collaboration or scheduling needs it; SCD2 snapshots in gold; partitioning and cost analysis when data outgrows its current shape |
| Orchestration | CLI commands run by hand; silver will run by hand in Databricks | `maude-lakehouse run` plus a GitHub Actions workflow, monthly and on manual dispatch, with bounded retries, a run summary, and run history, triggering the silver step as a Databricks job (if Free Edition's job limits allow). One end-to-end run is the acceptance test | A managed orchestrator with alerting (Lakeflow, Step Functions, managed Airflow or Dagster) when GitHub Actions' time limits, concurrency or cross-system dependencies bind |
| Infrastructure as code | Catalog, schema, volume, and view are created by hand (ADR 0006); CI doesn't deploy | A checked-in, idempotent SQL bootstrap script for catalog, schemas, volume, and view; a Databricks Asset Bundle for the silver job; CI validates both | Bundle targets for separate dev and prod workspaces with service principals; Terraform only if many workspaces or clouds make it worthwhile |
| Operations and data quality | Pipeline checks fail a run (reconciliation, `_rescued_data`); quarantine counts and upload markers are in the manifest. No status command, freshness check, quality report, or alerting | A `maude-lakehouse status` command (pending and failed versions, upload completeness, last successful run, quarantine rate); a per-run quality report and GitHub Actions step summary; freshness, volume, quarantine-spike, and schema-drift checks | Managed monitoring and alerting (for example Databricks SQL alerts, CloudWatch, PagerDuty), freshness SLAs, dashboards, and on-call, once someone other than the author depends on the data |
| Testing and quality gates | Unit tests with stand-ins for FDA and the volume, at high line coverage, on Linux and Windows CI; the SDK adapter test is skipped there (no Databricks extra); no type checking, coverage reporting, supply-chain checks, or live integration test | Type checking with ty; coverage reported in CI, then a minimum; the Databricks extra installed so the adapter test runs; a manual live smoke test with `foitextthru1995.zip`; Dependabot and a dependency vulnerability scan; input hardening (zip and member-size limits, bounded retries with backoff) | A managed integration environment, contract tests, performance tests, and security scanning, when there are several contributors or downstream consumers |
| Credentials and access | User OAuth through the Databricks CLI; no secrets in the repository; one workspace | A documented unattended path: a service principal if Free Edition supports it, otherwise a scoped token in GitHub Actions secrets with rotation; least-privilege grants on the catalog, schemas, and volume | A service principal per environment, a secret manager, SSO and SCIM, audit logs, and separate dev and prod workspaces, when more than one person or environment needs access |
| Compute and scale | Single-node Python for download and parse (89 million records; the largest file is 6.8 GB uncompressed); silver on Free Edition, not yet benchmarked | Benchmark the silver merge and record runtime and data size; cluster silver on `MDR_REPORT_KEY` (ADR 0005) | Spark or serverless compute for ingestion and parsing; Auto Loader; partitioned and clustered tables; cost analysis and right-sizing, when the benchmarks show Free Edition's limits or the laptop binding |

Three choices carry most of the constraint: laptop ingestion, because Free Edition cannot reach the FDA; SQLite,
because the local pipeline has one writer; and Free Edition for silver and gold, because it is intended to remain
free. None is a placeholder; each has a named replacement above.

## Alternatives considered

- **An AWS-native build:** Glue or Lambda for compute, Step Functions for orchestration, a key-value store such as
  DynamoDB for job configuration and state, CloudFormation for infrastructure, and S3 for storage. A well-proven
  pattern and the most direct way to build this pipeline. Rejected for this project: AWS's free tier and
  introductory credits are time-limited, and S3, while inexpensive, isn't free.
- **A paid Databricks workspace:** removes the compute and network limits, at a recurring cost. Rejected.
- **Cloudflare R2 now:** not needed while a laptop holds the raw zips; useful once runs move to GitHub Actions.

## Consequences

- The design is portable: each area names its replacement, so moving to a funded environment changes components,
  not the shape of the pipeline (raw, bronze, silver, gold; a manifest; idempotent loads).
- Some work stays manual until the "Next" items land: running the commands, backing up the manifest.
- Some "Next" items depend on Free Edition details still to be confirmed: service principal support for automated
  runs, job limits, and Asset Bundle resource support.
- Free-tier terms change. If a free option stops being free, this ADR is revisited.
