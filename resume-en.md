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

Data engineer who designs and runs a data platform single-handedly, from CDC and streaming to a lakehouse. 10 years in software, 8+ of them in data engineering. Certified Investment Manager (KOFIA, 2025).

{% include cv-contact.html lang="en" %}
</div>

## Core Strengths

- **Streaming and CDC**: sole owner of CDC from about 200 MySQL tables into Iceberg; refresh cycle cut from 1 hour to 3 minutes
- **Large-scale processing**: extended NAVER's music service log system (hundreds of millions of events a day) across Korea and Japan, then, as tech lead in a team of 6, unified the separate service logs into one pipeline
- **Batch and metadata**: run 1,200+ Airflow DAGs and a DataHub catalog
- **Cost**: cut EMR costs by 40% at TMAP Mobility
- **Root causes**: trace failures into open source code and fix them upstream, including Apache Iceberg

## Experience

<div class="pf-card pf-tint cv-job" style="--h: 260" markdown="1">
Oct 2023 – Present
{: .pf-when}

Orange Square (WOWPASS)
{: .pf-title role="heading" aria-level="3"}

Data Engineering Team Lead · one-person team running the data platform
{: .pf-role}

- Design and run 25 components as the only data engineer, from ingestion and storage to processing, serving, observability and CI ([platform map](/posts/data-platform-map/)). Only the server for SigNoz, the observability tool, is managed by DevOps
- **CDC**: [Upsert MySQL changes into Iceberg through Debezium and MSK Connect](/posts/cdc-connectors-to-iceberg/), taking analytics queries off the production database, starting with the heavy ones. Chose the Databricks sink connector for its upsert support, since the Apache Iceberg one only appends. New source columns flow through Schema Registry and schema evolution
- **Commit cycle**: Data is visible only after a commit. Frequent commits add small files and cleanup cost, infrequent ones delay data, so I chose 3 minutes, enough for analytics, and merge small files with an EMR job
- **Data accuracy**: A payment table dumped once a day only showed up the next day and missed later refunds → now [the last 7 days come from CDC in Iceberg and older history from Hive](/posts/hive-vs-iceberg-partition-pruning/), and partitions with refunds after 7 days are dumped again daily → changes show up in about 3 minutes. Chose 7 days because 99.78% of refunds arrive within it
- **Incident**: A connector died with a NullPointerException and no table name in the log → removed half of the tables at a time and found that a column name used different letter case in the config and in the table → restored service with a DDL change → [fixed the letter-case problem that remained in Apache Iceberg](/posts/iceberg-kafka-connect-mixed-case/), where the connector code now lives (merged)
- **Data reliability**: A separate alarm catches a [CDC source that has stalled](/posts/data-platform-alarms/) even though lag reads zero. Raw Avro files stay in S3 so marts can be rebuilt; 370+ replay DAGs recompute the last N days, and a batch removes duplicates in Iceberg
- **Streaming**: Load app event logs (about 1.7 million a day) into Iceberg through Avro, Kafka and Flink; when Kafka is down, the collector [writes to local files and resends them later](/posts/log-server-kafka-fallback/)
- **Batch**: Run [1,200+ Airflow DAGs](/posts/airflow-1000-dags/) on 2 to 4 schedulers (18 DAG factories). About 750 statistics SQL DAGs need no Spark and run on a read database with pool-limited concurrency. Only heavy rewrites, such as raw log conversion and Iceberg deduplication, go to [transient EMR Spark clusters](/posts/transient-emr-from-airflow/); these take minutes to start, so short queries run in Athena
- **External integrations**: Build payment and transit card integration APIs; match merchant locations with the Google Places API
- **Serving and automation**: Introduced a DataHub catalog, built an internal KPI dashboard and run Superset (100+ dashboards); manage alarms with Terraform modules, and reviews and releases with 26 GitHub Actions workflows
</div>

<div class="pf-card cv-job" markdown="1">
Oct 2022 – Oct 2023
{: .pf-when}

TMAP Mobility
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- Proposed and adopted a monorepo with a shared core module for dozens of batch jobs, cutting new job development from 3 days to a few hours
- Cut EMR costs by 40% with Spot instances, Spark dynamic allocation and partition tuning
- Wrote Kotlin batch jobs, including a coroutine job that calls a decryption API and writes 20 million records back
</div>

<div class="pf-card cv-job" markdown="1">
Apr 2022 – Oct 2022
{: .pf-when}

Bucketplace (Ohouse)
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- Moved OLAP data sync from API calls to Kafka publish/subscribe, so [no changes are lost while a receiver is being deployed](/posts/api-sync-to-kafka-subscribe/)
- Proposed and adopted a monorepo, and let services share MySQL and Redis instances through a core module
- Split ad report aggregation into Spark jobs and Spring Batch; deployed Flink jobs to Kubernetes with Docker and Helm
</div>

<div class="pf-card cv-job" markdown="1">
Dec 2016 – Apr 2022
{: .pf-when}

NAVER
{: .pf-title role="heading" aria-level="3"}

Front End Developer → Data Engineer → Data Engineering Tech Lead
{: .pf-role}

- **Data Engineering Tech Lead** (Apr 2021 – Apr 2022): As tech lead in a team of 6, led the work to unify separate logs from the Korean, Japanese and live-streaming services (hundreds of millions of events a day) into one pipeline, and 10+ global dashboards
- **Data Engineer, incl. backend** (Oct 2018 – Apr 2021): Extended the [log system](/posts/log-collection-api/) for VIBE, LINE MUSIC and NOW across Korea and Japan; built [Spark Streaming ingestion](/posts/spark-streaming-to-hive/), dozens of [metric batches](/posts/pyspark-indicator-batch/), [year-end recap](/posts/year-end-recap-spark/) data for millions of users, and an HBase personalization API
- **Front End Developer** (Dec 2016 – Sep 2018): Smart Editor components for Blog and Post (React, MobX)
</div>

## Open Source

<dl class="pf-stats">
  <div><dt>Merged PRs since 2018</dt><dd>144</dd></div>
  <div><dt>In Apache Superset</dt><dd>42</dd></div>
</dl>

- **Apache Superset**: download reason logging, [proposed as SIP-230](/posts/superset-download-reason-sip/), merged after a dev@ vote with four binding +1s; added an MCP server [tool that reports a chart's cache timeout](https://github.com/apache/superset/pull/47185) and made the API key form [offer only the scopes a user can issue](/posts/superset-api-key-scopes/)
- **Apache Spark**: added [`SparkSession.builder.config(Map)`](/posts/spark-session-config-map/), shipped in 3.4.0
- **Apache Iceberg**: [letter-case handling for `id-columns`](/posts/iceberg-kafka-connect-mixed-case/) in Kafka Connect (#19042, merged Dec 2026)
- **Apache Airflow**: [readable long task names](/posts/airflow-long-task-names/); auto-refresh on the Pools page; draft fix for [DAG runs that block each other](/posts/airflow-max-active-runs-deadlock/)
- **PyAthena**: [complex type (MAP, ARRAY, STRUCT) parsing](/posts/pyathena-complex-types/) fix

[Other contributions are in the Portfolio (Korean).](/portfolio/)

## Side Projects

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard): k9s-style terminal UI for Claude Code sessions (Go)
- [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): JetBrains IDE plugin showing the git branch and agent status in window tabs (Java)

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
