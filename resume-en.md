---
layout: page
title: Resume (EN)
permalink: /resume-en/
description: Resume of Seunggab Kim, data engineer. CDC, streaming, lakehouse and open source.
---

<!-- The PDFs in assets/pdf are printed from this page. Every contribution is listed in Portfolio; keep only highlights here. Styles: .pf-* and .cv-* in assets/css/site-extra.css -->
<div class="cv-head" markdown="1">
Seunggab Kim
{: .cv-name}

Data Engineering Team Lead
{: .cv-title}

Data engineer who designs and runs data platforms from CDC and streaming to a lakehouse. 10 years in software, 8+ of them in data engineering. When the root cause is in open source, I fix it upstream.

[seunggabi@gmail.com](mailto:seunggabi@gmail.com) [LinkedIn](https://www.linkedin.com/in/seunggabi/) [GitHub](https://github.com/seunggabi) [Blog](https://seunggabi.github.io/) [한국어](/resume/) [PDF](/assets/pdf/seunggabi-resume-en.pdf?v=20261223r1)
{: .cv-contact}
</div>

## Experience

<div class="pf-card pf-tint cv-job" style="--h: 220" markdown="1">
Oct 2023 – Present
{: .pf-when}

Orange Square (WOWPASS)
{: .pf-title}

Data Engineering Team Lead · sole owner of the data platform
{: .pf-role}

- Design and run all 25 platform components on my own, from ingestion and storage to processing, serving, observability and CI ([platform map](/posts/data-platform-map/))
- **CDC**: Stream 197 MySQL tables into Iceberg through Debezium and MSK Connect, cutting data refresh from 1 hour to 3 minutes and moving analytics queries off the production database
- **Streaming**: Build a Kafka and Flink app event log pipeline (about 1.7 million events a day) and run two Flink 2.1 jobs
- **Batch**: Run 1,300+ Airflow DAGs (18 DAG factories) and EMR Spark; manage MSK and EMR alarms in Terraform
- **Serving**: Introduced a DataHub catalog, help operate Superset (100+ dashboards), and built an internal KPI dashboard
- **Development**: Build server APIs for payment and transit card integrations; automate reviews and releases with 26 GitHub Actions workflows
</div>

<div class="pf-card pf-tint cv-job" style="--h: 265" markdown="1">
Oct 2022 – Oct 2023
{: .pf-when}

TMAP Mobility
{: .pf-title}

Data Engineer
{: .pf-role}

- Proposed and adopted a monorepo with a shared core module for dozens of batch jobs, cutting new job development from 3 days to a few hours
- Cut EMR costs by 40% with Spot instances, Spark dynamic allocation and partition tuning
- Wrote Kotlin batch jobs, including a coroutine job that decrypts and re-saves 20 million records
</div>

<div class="pf-card pf-tint cv-job" style="--h: 195" markdown="1">
Apr 2022 – Oct 2022
{: .pf-when}

Bucketplace (Ohouse)
{: .pf-title}

Data Engineer
{: .pf-role}

- Moved OLAP data sync from API calls to asynchronous Kafka, with zero sync failures after the move
- Proposed and adopted a monorepo, and shared MySQL and Redis instances that each service had been issued separately
- Split ad report aggregation into Spark jobs and Spring Batch
</div>

<div class="pf-card pf-tint cv-job" style="--h: 145" markdown="1">
Dec 2016 – Apr 2022
{: .pf-when}

NAVER
{: .pf-title}

Front End Developer → Data Engineer → Data Engineering Tech Lead
{: .pf-role}

- **Data Engineering Tech Lead** (Apr 2021 – Apr 2022): Tech lead in a team of 6 for the global log system in Korea and Japan (hundreds of millions of events a day) and 10+ global dashboards
- **Data Engineer** (Oct 2018 – Apr 2021): Extended the [log system](/posts/log-collection-api/) for VIBE, LINE MUSIC and NOW; built [Spark Streaming ingestion](/posts/spark-streaming-to-hive/), dozens of [metric batches](/posts/pyspark-indicator-batch/), [year-end recap](/posts/year-end-recap-spark/) data for millions of users, and an HBase personalization API
- **Front End Developer** (Dec 2016 – Sep 2018): Smart Editor components for Blog and Post (React, MobX)
</div>

## Open Source

<dl class="pf-stats">
  <div><dt>Pull requests since 2018</dt><dd>235</dd></div>
  <div><dt>Merged</dt><dd>103</dd></div>
  <div><dt>Repositories</dt><dd>134</dd></div>
</dl>

- **Apache Superset** (32 merged): download reason logging, [proposed as SIP-230](/posts/superset-download-reason-sip/), passed by vote and merged; [`epoch_us`](/posts/superset-epoch-us/) time format; `superset doctor` cache check command
- **Apache Spark**: added [`SparkSession.builder.config(Map)`](/posts/spark-session-config-map/), shipped in 3.4.0
- **Apache Airflow**: [`TableauOperator` template fields](/posts/airflow-tableau-template-fields/), [readable long task names](/posts/airflow-long-task-names/), [Helm chart release name](/posts/airflow-helm-release-name/) fix
- **PyAthena**: [complex type (MAP, ARRAY, STRUCT) parsing](/posts/pyathena-complex-types/) fix
- **Build and CI**: fixed [CI failures and wasted caches](/posts/ci-cache-limit/) in Apache Kafka, Beam, Pinot and Paimon, Faiss and others
- **In review**: [remote job JARs](/posts/flink-cli-remote-jar/) in Apache Flink (FLINK-6405), [stalled scheduling](/posts/airflow-max-active-runs-deadlock/) fixes in Apache Airflow

[More contributions are in the Portfolio (Korean).](/portfolio/)

## Side Projects

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard): k9s-style terminal UI for Claude Code sessions (Go)
- [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): JetBrains IDE plugin showing the git branch and agent status in window tabs (Java)
- [agent-kakao](https://github.com/seunggabi/agent-kakao): CLI and MCP server that lets AI agents read and send KakaoTalk messages through the desktop app (Python)
- Three Whale browser extensions: 60,000+ users in total (as of Nov 2024)
- [Tech blog](https://seunggabi.github.io/), 140+ posts: CDC, Kafka Connect, Iceberg, Flink and Spark internals, system design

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
- Earned 8 IT certifications between ages 12 and 15 (2004–2007)
