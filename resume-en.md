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

Data engineer who cut data latency from 1 hour to 3 minutes and EMR costs by 40%. I design and run data platforms from CDC and streaming to a lakehouse. 10 years in software, 8+ of them in data engineering. When the root cause is in open source, I fix it upstream.

{% include cv-contact.html lang="en" %}
</div>

## Experience

<div class="pf-card pf-tint cv-job" style="--h: 260" markdown="1">
Oct 2023 – Present
{: .pf-when}

Orange Square (WOWPASS)
{: .pf-title role="heading" aria-level="3"}

Data Engineering Team Lead · one-person team running the data platform
{: .pf-role}

- Design and run 25 platform components as the only data engineer, from ingestion and storage to processing, serving, observability and CI ([platform map](/posts/data-platform-map/))
- **CDC**: Stream about 200 MySQL tables into Iceberg [through Debezium and MSK Connect on a 3-minute commit cycle](/posts/cdc-connectors-to-iceberg/) (previously hourly), moving heavy analytics queries off the production database first. Only tables that need minute-level freshness use CDC; the rest stay as daily dumps
- **Streaming**: Load app event logs (about 1.7 million a day) into Iceberg through Kafka and Flink; the collector [falls back to local files](/posts/log-server-kafka-fallback/) when Kafka is down
- **Batch**: Run [1,200+ Airflow DAGs](/posts/airflow-1000-dags/) on 2 to 4 schedulers (18 DAG factories), with EMR Spark on transient clusters
- **Observability**: A separate alarm catches a [stalled CDC source](/posts/data-platform-alarms/) that consumer lag cannot show; MSK and EMR alarms are Terraform modules
- **Serving**: Introduced a DataHub catalog, built an internal KPI dashboard, and co-operate Superset (100+ dashboards)
- **Development**: Build server APIs for payment and transit card integrations; automate reviews and releases with 26 GitHub Actions workflows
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
- Wrote Kotlin batch jobs, including a coroutine job that decrypts 20 million records and writes them back
</div>

<div class="pf-card cv-job" markdown="1">
Apr 2022 – Oct 2022
{: .pf-when}

Bucketplace (Ohouse)
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- Moved OLAP data sync from API calls to Kafka, removing the [changes lost while a receiving service was being deployed](/posts/api-sync-to-kafka-subscribe/)
- Proposed and adopted a monorepo, and consolidated MySQL and Redis instances that each service had provisioned separately
- Split ad report aggregation into Spark jobs and Spring Batch
</div>

<div class="pf-card cv-job" markdown="1">
Dec 2016 – Apr 2022
{: .pf-when}

NAVER
{: .pf-title role="heading" aria-level="3"}

Front End Developer → Data Engineer → Data Engineering Tech Lead
{: .pf-role}

- **Data Engineering Tech Lead** (Apr 2021 – Apr 2022): Tech lead in a team of 6 for the global log system in Korea and Japan (hundreds of millions of events a day) and 10+ global dashboards
- **Data Engineer, incl. backend** (Oct 2018 – Apr 2021): Extended the [log system](/posts/log-collection-api/) for VIBE, LINE MUSIC and NOW; built [Spark Streaming ingestion](/posts/spark-streaming-to-hive/), dozens of [metric batches](/posts/pyspark-indicator-batch/), [year-end recap](/posts/year-end-recap-spark/) data for millions of users, and an HBase personalization API
- **Front End Developer** (Dec 2016 – Sep 2018): Smart Editor components for Blog and Post (React, MobX)
</div>

## Open Source
{: .cv-break}

<dl class="pf-stats">
  <div><dt>Merged PRs since 2018</dt><dd>132</dd></div>
  <div><dt>In Apache Superset</dt><dd>39</dd></div>
</dl>

- **Apache Superset**: download reason logging, [proposed as SIP-230](/posts/superset-download-reason-sip/), merged after a dev@ vote with four binding +1s; [`epoch_us`](/posts/superset-epoch-us/) time format; `superset doctor` cache check command
- **Apache Spark**: added [`SparkSession.builder.config(Map)`](/posts/spark-session-config-map/), shipped in 3.4.0
- **Apache Iceberg**: [case-insensitive `id-columns`](/posts/iceberg-kafka-connect-mixed-case/) in Kafka Connect
- **Apache Airflow**: [`TableauOperator` template fields](/posts/airflow-tableau-template-fields/), [readable long task names](/posts/airflow-long-task-names/); [release name length check](/posts/airflow-helm-release-name/) in the community Helm chart
- **PyAthena**: [complex type (MAP, ARRAY, STRUCT) parsing](/posts/pyathena-complex-types/) fix
- **CI and docs maintenance**: cut [median CI time from 53 to 27 minutes](https://github.com/pblsketch/ieumoffice/pull/944) in IeumOffice by splitting its tests across parallel runners; fixed [CI cache-limit overruns](/posts/ci-cache-limit/), broken builds and dead links in Apache Beam, OpenDAL, Paimon, Pinot and others
- **In progress**: [stalled scheduling](/posts/airflow-max-active-runs-deadlock/) fixes in Apache Airflow (in review), [remote job JARs](/posts/flink-cli-remote-jar/) in Apache Flink (FLINK-6405, under discussion)

[More contributions are in the Portfolio (Korean).](/portfolio/)

## Side Projects

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard): k9s-style terminal UI for Claude Code sessions (Go)
- [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): JetBrains IDE plugin showing the git branch and agent status in window tabs (Java)
- [agent-kakao](https://github.com/seunggabi/agent-kakao): CLI and MCP server that lets AI agents read and send KakaoTalk messages through the desktop app (Python)
- Three Whale browser extensions: 60,000+ users in total (as of Nov 2024)
- [Tech blog](https://seunggabi.github.io/): CDC, Kafka Connect, Iceberg, Flink and Spark internals, system design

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
