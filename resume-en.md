---
layout: page
title: Seunggab Kim Resume
permalink: /resume-en/
lang: en
description: Resume of Seunggab Kim, data engineer. CDC, streaming, lakehouse and open source.
image:
  path: /assets/img/og-profile-en.png
  width: 1200
  height: 630
  alt: "Seunggab Kim, Data Engineering Team Lead"
---

<!-- The PDFs in assets/pdf are printed from this page. Every contribution is listed in Portfolio; keep only highlights here. Styles: .pf-* and .cv-* in assets/css/site-extra.css -->
<div class="cv-head" markdown="1">
Seunggab Kim
{: .cv-name}

Data Engineering Team Lead
{: .cv-title}

Data engineer who designs and runs a data platform, from CDC and streaming to a lakehouse. 10 years in software, 8+ of them in data engineering. Certified Investment Manager (KOFIA, 2025).

{% include cv-contact.html lang="en" %}
</div>

## Core Strengths

- **Streaming and CDC**: design and run CDC from about 200 MySQL tables into Iceberg; replaced hourly batches with CDC that lands changes about every 3 minutes
- **Data accuracy and root causes**: fixed payment data that was missing refunds, and traced an ingestion outage into open-source code and fixed it there
- **Large-scale processing**: extended NAVER's music log system (hundreds of millions of events a day) across Korea and Japan, then unified it as tech lead in a team of 6
- **Right tool, right cost**: choose between a single database, Athena and Spark by workload; cut EMR and S3 costs by 40% at TMAP Mobility (before I joined vs after tuning)

## Experience

<div class="pf-card pf-tint cv-job" style="--h: 260" markdown="1">
Oct 2023 – Present
{: .pf-when}

Orange Square (WOWPASS)
{: .pf-title role="heading" aria-level="3"}

Data Engineering Team Lead · one-person team running the data platform
{: .pf-role}

- Design and run the data platform, from ingestion and storage to processing, serving, observability and CI ([platform map](/posts/data-platform-map/)). Its components include Kafka, Debezium, Flink, Iceberg, Airflow, EMR, Athena, Superset and DataHub; the server for SigNoz, the observability tool, is managed by DevOps

**Data accuracy and CDC design: payment data that was missing refunds** ([payment tables, Korean](/posts/hive-vs-iceberg-partition-pruning/), [CDC, Korean](/posts/cdc-connectors-to-iceberg/))

- **Problem and cause**: payment history was dumped once a day, so it showed up only the next day, and late refunds were missed because the partition of the original payment date was never rebuilt
- **Fix and result**: moved to a hybrid layout with the last 7 days in Iceberg (through CDC) and older history in Hive, and re-dump the affected partitions for later refunds. Changes appear in about 3 minutes, which made near-real-time analysis possible, and late refunds land on the right date
- **Why a hybrid, and why 7 days**: 99.78% of refunds arrive within a week, and keeping 90 days would cost about 10 times more. It also avoids full scans on append-only data and the cost of compacting the full history
- **Debezium on MSK Connect**: captures the deletes and in-between changes that polling missed, with less load on the production database
- **Sink and schema changes**: chose the Databricks connector for its upserts and accepted that it is no longer maintained. New columns flow through Schema Registry
- **3-minute commits**: the commit cycle is how soon data becomes visible, so it is set for analytics. Small files are reduced by S3 Tables compaction and an EMR maintenance job

**An outage traced into Apache Iceberg** ([post, Korean](/posts/iceberg-kafka-connect-mixed-case/))

- **Problem and cause**: a connector stopped with an error that named no table. Removing half of the tables at a time led to a column name whose letter case differed between the config and the table
- **Fix and result**: restored service with a DDL change, then fixed the same problem in Apache Iceberg (merged)

**When to use Spark, and when not to**

- **Without Spark**: SQL aggregation, including the statistics shown to app users and partners, runs on a read database. Short queries go to Athena because an EMR cluster takes minutes to start
- **With Spark**: heavy rewrites such as raw log conversion go to [transient EMR clusters](/posts/transient-emr-from-airflow/) that shut down after 20 idle minutes

**Day-to-day platform**

- **Gaps and late data**: an alarm catches a [CDC source that has stalled](/posts/data-platform-alarms/) even though lag reads zero; replay DAGs recompute the last N days
- **Log ingestion**: about 1.7 million app events a day flow through Avro, Kafka and Flink, so logs from a new app release can be checked within minutes
- **Failure handling**: collectors are redundant, and when Kafka is down they [write to files and resend them](/posts/log-server-kafka-fallback/). An hourly job finds Airflow tasks stuck for over 30 minutes and reruns them, and after an outage missed dates are processed in order
- **External integrations**: built payment and transit card integration APIs; match merchant locations with the Google Places API
- **Batch and serving**: run [1,200+ Airflow DAGs](/posts/airflow-1000-dags/) (including about 750 for SQL aggregation and 370 for replays) and 100+ Superset dashboards, introduced a DataHub catalog and built an internal KPI dashboard
</div>

<div class="pf-card cv-job" markdown="1">
Oct 2022 – Oct 2023
{: .pf-when}

TMAP Mobility
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- **EMR and S3 costs down 40%**: moved from on-demand to Spot instances and combined Spark dynamic allocation, partition pruning and fewer small files
- **Faster development**: proposed and adopted a monorepo with a shared core module for dozens of jobs, cutting new job development from 3 days to a few hours
- **Rewriting 20 million records**: the job mostly waited on a decryption API, so I ran Kotlin coroutines inside the Spark job to make more concurrent calls
</div>

<div class="pf-card cv-job" markdown="1">
Apr 2022 – Oct 2022
{: .pf-when}

Bucketplace (Ohouse)
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- **No more lost changes**: moved OLAP data sync from API calls to Kafka publish/subscribe, so [no changes are lost while a receiver is being deployed](/posts/api-sync-to-kafka-subscribe/). New receivers can be added without touching the sender
- **Monorepo and shared resources**: proposed and adopted a monorepo, and let services share MySQL and Redis instances
- **Batch and containers**: split ad report aggregation into Spark jobs and Spring Batch; deployed Flink jobs to Kubernetes with Docker and Helm
</div>

<div class="pf-card cv-job" markdown="1">
Dec 2016 – Apr 2022
{: .pf-when}

NAVER
{: .pf-title role="heading" aria-level="3"}

Front End Developer → Data Engineer → Data Engineering Tech Lead
{: .pf-role}

- **Data Engineering Tech Lead** (Apr 2021 – Apr 2022): As tech lead in a team of 6, led the work to unify separate logs from the Korean, Japanese and live-streaming services (hundreds of millions of events a day) into one pipeline, and 10+ global dashboards. Designed the data systems, guided teammates' work, reviewed code and mentored
- **Data Engineer, incl. backend** (Oct 2018 – Apr 2021): Extended the [log system](/posts/log-collection-api/) for VIBE, LINE MUSIC and NOW across Korea and Japan, replacing coordinates in location logs with encrypted region codes; built [Spark Streaming ingestion](/posts/spark-streaming-to-hive/), dozens of [metric batches](/posts/pyspark-indicator-batch/), [year-end recap](/posts/year-end-recap-spark/) data for millions of users, and an HBase personalization API
- **Front End Developer** (Dec 2016 – Sep 2018): Smart Editor components for Blog and Post (React, MobX)
</div>

## Open Source

<dl class="pf-stats">
  <div><dt>Merged PRs since 2018</dt><dd>150</dd></div>
  <div><dt>In Apache Superset</dt><dd>45</dd></div>
</dl>

- **Apache Iceberg** (4) · connector failures and repeated reads
  - Made the case-insensitive option in Kafka Connect [apply to key columns too](/posts/iceberg-kafka-connect-mixed-case/) ([#19042](https://github.com/apache/iceberg/pull/19042))
  - PyIceberg reads each manifest once when purging a table: 14,856 → 300 reads with 300 snapshots ([#5035](https://github.com/apache/iceberg-python/pull/5035))
  - Merging a 1,000-column schema went from 529 ms to 36 ms ([#5036](https://github.com/apache/iceberg-python/pull/5036), [#5038](https://github.com/apache/iceberg-python/pull/5038))
- **Apache Spark** (3) · configuration API and test stability
  - Added [`SparkSession.builder.config(Map)`](/posts/spark-session-config-map/), shipped in 3.4.0
  - Fixed a code generation test that failed depending on the compiler ([#61407](https://github.com/apache/spark/pull/61407))
- **Apache Superset** (45) · cache efficiency and query cost
  - Download reason logging, [proposed as SIP-230](/posts/superset-download-reason-sip/) and merged after a dev@ vote with four binding +1s
  - Filters with the same values in a different order now share a cache entry ([#47102](https://github.com/apache/superset/pull/47102))
  - Query cost estimates before running, for Snowflake, ClickHouse and Redshift ([#47179](https://github.com/apache/superset/pull/47179), [#47882](https://github.com/apache/superset/pull/47882), [#47890](https://github.com/apache/superset/pull/47890))
  - Added an MCP server [tool that reports a chart's cache timeout](https://github.com/apache/superset/pull/47185)
  - Three more SIPs in discussion or voting: an admin page that finds and fixes chart cache problems ([SIP-251](https://github.com/apache/superset/discussions/48030)), pluggable multi-factor authentication ([SIP-252](https://github.com/apache/superset/discussions/48033)) and automatic deactivation of departed users ([SIP-253](https://github.com/apache/superset/discussions/48034))
- **Apache Airflow** (3) · operations UI and integrations
  - [Readable long task names](/posts/airflow-long-task-names/), [auto-refresh on the Pools page](/posts/airflow-pools-auto-refresh/) and [templated Tableau targets](/posts/airflow-tableau-template-fields/)
- **PyAthena** (1) · silent data loss
  - Fixed [complex values (MAP, ARRAY, STRUCT) that turned into NULL without an error](/posts/pyathena-complex-types/)

[Other contributions are in the Portfolio (Korean).](/portfolio/)

## Side Projects

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard) + [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): k9s-style terminal UI for Claude Code and Codex sessions (Go), paired with a JetBrains plugin that shows their status and git branch in project tabs (Java)

## Skills

| Area | Tools |
|---|---|
| Ingestion & streaming | Kafka, Kafka Connect, Debezium, Amazon MSK, Flink, Spark Streaming, Avro |
| Storage & query | Iceberg, S3 Tables, Parquet, HDFS, Hive, Spark SQL, Athena, Presto/Trino, MySQL, HBase, Redis |
| Batch & orchestration | Spark, Airflow, EMR, Spring Batch |
| Serving & governance | Superset, DataHub, Spring Boot, Django |
| Languages & infra | Kotlin, Java, Python, Go, TypeScript, SQL · AWS, Terraform, Docker, Kubernetes (Helm), GitHub Actions |

## Education & Certifications

- **Myongji University**, B.S. in Computer Engineering (GPA 4.18/4.5)
- Certified Investment Manager (KOFIA, 2025), Engineer Information Processing (Korean national license, 2016), Oracle OCP 11g Administration (2016), Linux Master Level 2 (2013), Computerized Accounting Level 2 (2010)
