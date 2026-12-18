---
layout: page
title: Resume (EN)
permalink: /resume-en/
---

<style>
@media print {
  #sidebar, #topbar-wrapper, #panel-wrapper, footer, #search-result-wrapper, .post-tail-wrapper, #back-to-top, #music-extra, #music-btn, #music-nudge { display: none !important; }
  #main-wrapper, #main-wrapper > .container { margin: 0 !important; padding: 0 !important; max-width: 100% !important; }
  body { font-size: 11px; }
  h1, h2 { margin-top: 0.6em !important; }
}
</style>

**Seunggab Kim** · Data Engineering Team Lead<br>
seunggabi@gmail.com · [LinkedIn](https://www.linkedin.com/in/seunggabi/) · [GitHub](https://github.com/seunggabi) · [Blog](https://seunggabi.github.io/) · [한국어](/resume/) · [PDF](/assets/pdf/seunggabi-resume-en.pdf?v=20261218r20)

Data engineer who designs and runs data platforms from CDC and streaming to a lakehouse. 10 years in software, 8+ of them in data engineering. In my current role I am the sole owner of the whole data platform. When the root cause is in open source, I fix it upstream: my fixes have been merged into Apache Superset (32 merged), Apache Spark and Apache Airflow, and since 2018 I have sent 235 pull requests to 134 repositories, 103 of them merged.

## Experience

**Orange Square (WOWPASS)** · Data Engineering Team Lead (sole owner of the data platform) · Oct 2023 – Present
- Design and run all 25 components of the data platform on my own, from ingestion and streaming to storage, batch, serving, observability and CI ([platform map](/posts/data-platform-map/))
- **CDC pipeline**: Design and run a CDC pipeline that streams changes from 197 production MySQL tables through Debezium and MSK Connect into an Iceberg lakehouse on S3 Tables on a 3-minute commit cycle, cutting data refresh from 1 hour to 3 minutes and moving analytics queries off the production database. Each topic has 6 partitions and replication factor 3, and files are Parquet with zstd at a 128 MB target size
- **Streaming and app event logs**: Build Kafka and Flink streaming and an app event log pipeline on Avro and Schema Registry (about 1.7 million events a day; producers with acks=all, idempotence and lz4)
- **Flink jobs**: Develop and run two Flink 2.1 (Java 21) jobs: one reads real-time logs from Kafka into Iceberg; the other matches merchant locations by calling the Google Places API asynchronously (AsyncDataStream, 1-minute checkpoints). Wrote the Docker-based dev and prod deployment scripts and guide, and fixed a prod outage caused by a missing security group
- **Batch operations**: Run 1,300+ Airflow DAGs (18 standard DAG factories, about 6,000 SQL jobs) and EMR Spark batch; manage 6 MSK and EMR alarm types as Terraform modules, so failures are detected as soon as they happen
- **Catalog and dashboards**: Introduced a DataHub catalog, built an internal KPI dashboard, and help operate Superset on Athena (100+ dashboards, about 50 users)
- **Integrations and workflow automation**: Build server APIs for external payment and transit card integrations; automate the development workflow with 26 GitHub Actions workflows (review assignment, release promotion, dependency audit)

**TMAP Mobility** · Data Engineer · Oct 2022 – Oct 2023
- Proposed and adopted a monorepo with a shared core module that brought dozens of batch jobs together and cut new job development time from 3 days to a few hours; moved Airflow DAGs to repository-based versioning
- Cut EMR costs by 40%: replaced on-demand instances with Spot, applied Spark dynamic allocation, and reduced query time and resource use through partitioning, partition pruning, parallelism tuning and fewer small files; automated batch work with SQL-based DAGs
- Wrote Kotlin batch jobs: decrypt and re-save 20 million records through a decryption API (coroutines), Hive to DynamoDB, JSON to Hive, query results to S3, S3 version recovery, SQL alerts to Slack

**Bucketplace (Ohouse)** · Data Engineer · Apr 2022 – Oct 2022
- Split ad report aggregation into Spark jobs and Spring Batch; built the build and deploy setup for Kotlin and Spring Boot services
- Moved OLAP data sync from API calls to asynchronous Kafka, with zero sync failures after the move
- Proposed and adopted a monorepo: merged per-service repositories into one, with GitHub issue and pull request templates for a common workflow. Through a core module, 3 to 5 services shared the MySQL and Redis instances that each had been issued separately (6 per service: 3 environments × MySQL and Redis)
- Set up Spring Config Server; contributed to the global log schema design

**NAVER** · Dec 2016 – Apr 2022
- Data Engineering Tech Lead (Apr 2021 – Apr 2022): tech lead in a team of 6, leading the global log system for services in Korea and Japan (hundreds of millions of events a day) and the global dashboard project (10+ dashboards); NAVER TV personalization API
- Data Engineer, incl. backend (Oct 2018 – Apr 2021): extended the music services' (VIBE, LINE MUSIC, NOW) log system, hundreds of millions of events a day, to KR, JP and NOW; Spark Streaming to HDFS; dozens of Spark and Hive metric batches; year-end recap data for millions of users
- In the same period: HBase personalization API and Django dashboards; launched the karaoke chart and the "I listen to what I pay for" chart; personalized video recommendations for LINE MUSIC
- Front End Developer (Dec 2016 – Sep 2018): Smart Editor components for Blog and Post (React, MobX)

## Open Source

235 pull requests to 134 repositories since 2018, 103 merged.

- **Apache Superset** (32 merged): `epoch_us` dataset time format, MCP API key scope limits, dropdown-overlap fix in modals, a Done action for multi-selects inside modals, tag chip ellipsis, resizable list columns, multi-select tag filter, viewers and last modified on the tag entities page, chart cache expiry display, dashboard cache data age, IN filter cache key normalization, `superset doctor` cache check command, an event log marker for async read-backs, async chart query duration in the event log, DB engine, cache age, query time and row count in the chart data event log, opt-in `chart_id` tags on chart cache and query metrics, keeping dashboard viewers on save, in-app native filter updates for Markdown links to the same dashboard, an MCP `get_chart_performance` tool reporting a chart's effective cache timeout and its source, CI fixes; download reason logging, proposed as SIP-230, passed the vote and merged
- **Apache Spark**: added `SparkSession.builder.config(Map)`, shipped in 3.4.0
- **Apache Airflow**: `TableauOperator` template fields; Helm chart release name length fix; readable long task names in the UI; auto-refresh on the Pools page ([#78609](https://github.com/apache/airflow/pull/78609))
- **PyAthena**: complex type (MAP, ARRAY, STRUCT) parsing fix
- **Apache Pinot**: fixed the master `pinot-core` test compile break ([#20543](https://github.com/apache/pinot/pull/20543), [#20562](https://github.com/apache/pinot/pull/20562))
- **Apache Paimon**: fixed a flaky pypaimon concurrency test by replacing a sleep with a barrier ([#11848](https://github.com/apache/paimon/pull/11848)), split the slowest Spark 3 and Spark 4 Java CI suites into two jobs each ([#11860](https://github.com/apache/paimon/pull/11860))
- **Roboflow Supervision**: stopped `pull_request` runs from saving uv caches, so PR-scoped caches stop filling the 10 GB cache quota ([#3286](https://github.com/roboflow/supervision/pull/3286))
- **audb**: fixed stream shuffle losing rows with duplicated index entries ([#610](https://github.com/audeering/audb/pull/610))
- **Orca**: dropped a mobile web bundle CI cache that never got a hit ([#67611](https://github.com/stablyai/orca/pull/67611))
- **Apache Hop**: restored the Maven cache on PR builds and saved it only on pushes, so PR runs stop filling the 10 GB Actions cache quota ([#10062](https://github.com/apache/hop/pull/10062))
- **oh-my-claudecode**: moved the lint and path-gate CI jobs from Node 20 to Node 24, where `npm ci` takes under 10 s instead of ~60 s despite a cache hit, saving about 3.5 runner-minutes per run ([#5353](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/5353))
- **ast-grep**: keyed the clippy CI cache on `Cargo.lock` and saved it only on main, so PR runs stop filling the 10 GB cache quota ([#3185](https://github.com/ast-grep/ast-grep/pull/3185))
- **Faiss**: saved the CI ccache only on main, so PR-scoped caches (about half of the 10 GB quota) stop piling up ([#6091](https://github.com/facebookresearch/faiss/commit/3634d63b734440a1bc3895bae9e2293c69799fe2))
- **Pinpoint**: saved the maven workflow's m2 (about 2.4 GB) and node_install caches only on push, so PR runs stop saving their own caches ([#14896](https://github.com/pinpoint-apm/pinpoint/pull/14896))
- **Apache OpenDAL**: stopped caching JDKs and the Dart binding target directory, freeing 5.8 GB of an 11.59 GB Actions cache that was over the 10 GB limit ([#9808](https://github.com/apache/opendal/pull/9808))
- **Apache OpenDAL**: fixed dead documentation links in four integration READMEs and the Lua README ([#9827](https://github.com/apache/opendal/pull/9827))
- **Apache XTable**: saved the Spark validation workflow's Maven cache only on main, so PR runs stop filling the 10 GB Actions cache quota ([#1074](https://github.com/apache/incubator-xtable/pull/1074))
- **Apache Beam**: saved the Gradle, Cargo and tox caches only on push and schedule runs (PRs and re-runs only restore), so PR runs stop filling the 10 GB Actions cache quota ([#42262](https://github.com/apache/beam/pull/42262))
- **Apache Kafka**: fixed the failing ASF Allowlist Check on trunk by moving the docker setup-qemu and setup-buildx actions to allowlisted versions ([#24680](https://github.com/apache/kafka/pull/24680))
- **Apache ShardingSphere ElasticJob**: restored the Maven cache without saving it on pull requests (setup-java v6 `cache-read-only`), so PR runs stop filling the 10 GB Actions cache quota ([#2652](https://github.com/apache/shardingsphere-elasticjob/pull/2652))
- **Rollup**: fixed a React issue link in the docs and a source comment that 404ed after the repository moved ([#6748](https://github.com/rollup/rollup/pull/6748))
- **Rollup**: added three config-file flags (`--bundleConfigAsCjs`, `--configPlugin`, `--configImportAttributesKey`) missing from `rollup --help` ([#6772](https://github.com/rollup/rollup/pull/6772))
- **Apache Hudi (hudi-rs)**: pinned a DataFusion link in the `avro_to_arrow` README that 404ed to tag 53.1.0, the last release that still has that directory ([#1304](https://github.com/apache/hudi-rs/pull/1304))
- **Starship**: saved the CI rust-cache only on pushes to `main` and `v1-main` (`save-if`), so PR runs stop filling the 10 GB Actions cache quota ([#7978](https://github.com/starship/starship/pull/7978))
- **IeumOffice**: split the CI test and e2e jobs over parallel runners (a separate check job, 4 unit-test slices, 3 Playwright shards), cutting wall time on a fork run from 66 to 25 minutes ([#944](https://github.com/pblsketch/ieumoffice/pull/944))
- **Apache GraphAr (incubating)**: replaced the Acero docs link in the README benchmark notes that returned 404 with the moved `acero/overview.html` ([#1080](https://github.com/apache/incubator-graphar/pull/1080))
- **Apache GraphAr (incubating)**: saved the C++ ccache only on pushes to main instead of on every PR run; PR-scoped caches held 6.5 GB of the 10 GB limit ([#1079](https://github.com/apache/incubator-graphar/pull/1079))
- **UnoCSS**: fixed the license link in the `reset` preset README that pointed at a missing `./LICENSE`, now `LICENSE.md` ([#5581](https://github.com/unocss/unocss/pull/5581))
- **Mermaid**: fixed the README logo, book banner image and doc links that 404ed after the docs moved, pointing them at `packages/docs` and removing links with no replacement page ([#9431](https://github.com/mermaid-js/mermaid/pull/9431))
- **Apache IoTDB**: replaced the two CI badges at the top of `README_ZH.md` that pointed at deleted workflows (404) with the `Unit-Test` and `codecov` badges `README.md` already uses ([#19697](https://github.com/apache/iotdb/pull/19697))
- **Apache SkyWalking**: fixed two 404 links in the trace data protocol doc by pointing them at their current locations ([#14327](https://github.com/apache/skywalking/pull/14327))
- **Apache Camel**: replaced the 404 A2A protocol and Camel Karaf doc links in the README with working URLs ([#32138](https://github.com/apache/camel/pull/32138))
- **Oxc**: pointed the `MAINTENANCE.md` Oxlint ecosystem CI link at `oxlint-ci.yml` instead of the removed `ci.yml` that returned 404 ([#31591](https://github.com/oxc-project/oxc/pull/31591))
- **Apache Paimon Rust**: fixed five dead links in the READMEs and the DataFusion crate homepage ([#1708](https://github.com/apache/paimon-rust/pull/1708))
- **Apache Paimon Rust**: saved the integration CI caches only on push so PR caches stop evicting the main ones ([#1707](https://github.com/apache/paimon-rust/pull/1707))
- **Apache brpc**: replaced the HTTP/2 spec link in the overview docs that returned 404 with the RFC 9113 page ([#3823](https://github.com/apache/brpc/pull/3823)), and made CI build caches save only on master push and restore-only on pull requests ([#3822](https://github.com/apache/brpc/pull/3822))
- **Apache Druid**: fixed three dead README links: removed the CodeQL Config badge row for a deleted workflow, and repointed the 404 querying docs link and the website-src `_data` path ([#21222](https://github.com/apache/druid/pull/21222))
- **Bacon**: fixed the README example that used the removed `--path` option, now `--project` ([#476](https://github.com/Canop/bacon/pull/476))
- **delta-rs**: fixed Python docs that called methods `DeltaTable` does not have, using the real public ones ([#5231](https://github.com/delta-io/delta-rs/pull/5231))
- In review: **Apache Flink** let `flink run` fetch and cache the job JAR from S3 and other URIs (FLINK-6405, open since 2017) · **Apache Airflow** two fixes for stalled scheduling, DAG list exclusion filters · **Apache Iceberg** Kafka Connect case-insensitive `id-columns` · **Apache Superset** cache usage stats, `superset doctor` extensions (SIP #47258, under vote; admin Doctor page, apply and undo a suggested `cache_timeout`), in-app native filter updates for Markdown links, Snowflake query cost estimation, an MCP chart performance tool

## Side Projects & Writing

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard): k9s-style terminal UI for Claude Code sessions (Go, Bubble Tea, tmux), shipped on Homebrew, 40 GitHub stars
- [cron-manager](https://github.com/seunggabi/cron-manager): crontab GUI desktop app (Electron, React, TypeScript) with a backup before every write
- [agent-kakao](https://github.com/seunggabi/agent-kakao): CLI and MCP server that lets AI agents read and send KakaoTalk messages through the desktop app on Windows and macOS (Python, MCP), with allowlisted rooms and send limits, 32 GitHub stars
- [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): JetBrains IDE plugin showing the git branch and Claude Code agent status in window tabs, with tab sorting and idle-project sleep (Java, IntelliJ Platform), on JetBrains Marketplace
- [Index Ignore](https://github.com/seunggabi/jetbrains-index-ignore): JetBrains IDE plugin that excludes folders from indexing with a `.indexignore` file in `.gitignore` syntax (Java, IntelliJ Platform), plus a pull request to intellij-community that improves the built-in `.analysisignore` matcher
- [mac-ops](https://github.com/seunggabi/mac-ops): macOS cleanup CLI that keeps removed files for 72 hours so they can be restored (zsh, launchd), shipped on Homebrew, released with [mac-optimize](https://github.com/seunggabi/mac-optimize), a Claude Code skill that checks the Mac with parallel agents
- Three Whale browser extensions (auto-skip, auto-refresh, clip-history): skip ads, auto refresh and clipboard history, 60,000+ users in total (as of Nov 2024)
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

B.S. in Computer Engineering, Myongji University (GPA 4.18/4.5) · Certified Investment Manager (KOFIA, 2025), Engineer Information Processing (Korean national license, 2016), Oracle OCP 11g Administration (2016), Linux Master Level 2 (2013), Computerized Accounting Level 2 (2010) · Earned 8 IT certifications between ages 12 and 15 (2004–2007), including three national Craftsman certificates (Information Processing, Information Equipment Operation, Computer Graphics)
