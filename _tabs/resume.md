---
# the default layout is 'page'
icon: fas fa-file-lines
order: 1
title: 김승갑 이력서
description: 데이터 엔지니어 김승갑의 이력서. CDC, 스트리밍, 레이크하우스 경력과 오픈소스 기여.
image:
  path: /assets/img/og-profile-ko.png
  width: 1200
  height: 630
  alt: "김승갑, Data Engineering Team Lead"
---

<!-- The PDFs in assets/pdf are printed from this page. Every contribution is listed in Portfolio; keep only highlights here. Styles: .pf-* and .cv-* in assets/css/site-extra.css -->
<div class="cv-head" markdown="1">
김승갑 <span>Seunggab Kim</span>
{: .cv-name}

Data Engineering Team Lead
{: .cv-title}

CDC부터 스트리밍, 레이크하우스까지 데이터 플랫폼을 혼자 맡아 설계·운영하는 데이터 엔지니어입니다. 10년 차 개발자이고, 그중 8년 넘게 데이터 엔지니어링을 했습니다. 2025년에 투자자산운용사 자격을 취득했습니다.

{% include cv-contact.html lang="ko" %}
</div>

## 핵심 역량

- **스트리밍·CDC**: MySQL 테이블 약 200개를 Iceberg에 적재하는 CDC를 단독 설계·운영, 반영 주기를 1시간에서 3분으로 단축
- **대규모 처리**: 하루 수억 건을 처리하는 NAVER 음악 서비스 로그 시스템을 한국·일본으로 확장하고, 이후 6명 팀의 기술 리드로 서비스별 로그를 한 파이프라인으로 통합
- **배치·메타데이터**: Airflow DAG 1,200여 개와 DataHub 카탈로그 운영
- **비용 최적화**: 티맵모빌리티에서 EMR 비용 40% 절감
- **근본 원인 해결**: 장애 원인을 오픈소스 코드에서 찾아 Apache Iceberg 등 업스트림에 직접 수정

## 경력

<div class="pf-card pf-tint cv-job" style="--h: 260" markdown="1">
2023.10 – 현재
{: .pf-when}

오렌지스퀘어 (WOWPASS)
{: .pf-title role="heading" aria-level="3"}

Data Engineering Team Lead · 1인 팀으로 데이터 플랫폼 담당
{: .pf-role}

- 수집부터 저장·처리·서빙·관측·CI까지 구성요소 25개를 혼자 설계·운영 ([플랫폼 지도](/posts/data-platform-map/)). 관측 도구 SigNoz의 서버만 DevOps가 관리
- **CDC**: [Debezium·MSK Connect로 MySQL 변경분을 Iceberg에 upsert](/posts/cdc-connectors-to-iceberg/)해 무거운 분석 쿼리부터 운영 DB에서 분리. Apache Iceberg의 sink는 append만 해서 upsert를 지원하는 databricks 커넥터를 선택. 원천에 추가된 컬럼은 Schema Registry와 스키마 진화로 자동 반영
- **커밋 주기**: 커밋이 끝나야 데이터가 조회됨. 잦으면 작은 파일과 정리 비용이 늘고 뜸하면 데이터가 늦게 보여, 분석에 충분한 3분으로 정하고 작은 파일은 EMR 잡으로 병합
- **데이터 정확성**: 하루 한 번 덤프하던 결제 테이블은 다음 날에야 보이고 이후 취소도 빠짐 → [최근 7일은 CDC로 받은 Iceberg, 이전 이력은 Hive](/posts/hive-vs-iceberg-partition-pruning/)에서 읽고, 7일이 지나 취소된 건은 원거래 날짜 파티션을 매일 다시 덤프 → 변경이 약 3분 만에 보임. 취소의 99.78%가 7일 안에 들어오는 것을 확인해 보존 기간을 정함
- **장애 해결**: 커넥터가 로그에 테이블 이름도 남기지 않고 NullPointerException으로 멈춤 → 테이블을 절반씩 빼며 범위를 좁혀 설정과 컬럼 이름의 대소문자 차이가 원인임을 확인 → DDL로 복구 → 커넥터 코드가 옮겨 간 [Apache Iceberg에 남아 있던 대소문자 문제를 고쳐 머지](/posts/iceberg-kafka-connect-mixed-case/)
- **데이터 신뢰성**: lag가 0이어도 데이터가 멈추는 [CDC source 정지를 별도 알람](/posts/data-platform-alarms/)으로 감지. 가공 전 Avro 원본을 S3에 남겨 마트를 다시 만들 수 있게 하고, 최근 N일을 다시 계산하는 DAG 370여 개와 Iceberg 중복 제거 배치 운영
- **스트리밍**: 앱 이벤트 로그(하루 약 170만 건)를 Avro·Kafka·Flink로 Iceberg에 적재. Kafka 장애 때는 [수집 서버가 파일로 받아 재전송](/posts/log-server-kafka-fallback/)
- **배치**: [Airflow DAG 1,200여 개](/posts/airflow-1000-dags/)를 스케줄러 2~4대로 운영(DAG 팩토리 18종). 통계 SQL DAG 750여 개는 Spark 없이 읽기 DB에서 pool로 동시 실행 수를 제한해 실행. 원본 로그 변환과 Iceberg 중복 제거처럼 크게 읽고 다시 쓰는 일만 [일회성 EMR Spark](/posts/transient-emr-from-airflow/)로 보내고, 클러스터 시작에 몇 분이 걸려 짧은 조회는 Athena에서 처리
- **외부 연동**: 외부 결제·교통카드 연동 서버 API 개발, Google Places API 비동기 호출로 가맹점 위치 매칭
- **서빙·자동화**: DataHub 카탈로그 도입, Superset 운영(대시보드 100여 개), 사내 KPI 대시보드 개발, 알람은 Terraform 모듈로, 리뷰·릴리스는 GitHub Actions 26개로 관리
</div>

<div class="pf-card cv-job" markdown="1">
2022.10 – 2023.10
{: .pf-when}

티맵모빌리티
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- 모노레포와 공용 core 모듈을 제안·적용해 배치 잡 수십 개를 통합, 신규 잡 개발 기간을 3일에서 몇 시간으로 단축
- 스팟 인스턴스, Spark dynamic allocation, 파티셔닝 조정으로 EMR 비용 40% 절감
- 복호화 API를 호출해 2천만 건을 다시 저장하는 Kotlin 코루틴 잡 등 배치 잡 개발
</div>

<div class="pf-card cv-job" markdown="1">
2022.04 – 2022.10
{: .pf-when}

버킷플레이스 (오늘의집)
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- OLAP 데이터 동기화를 API 호출에서 Kafka 발행·구독 방식으로 전환해, [받는 쪽 배포 중 변경이 빠지던 문제](/posts/api-sync-to-kafka-subscribe/)를 없앰
- 모노레포를 제안·적용하고, core 모듈로 설정을 공유해 서비스마다 따로 발급받던 MySQL·Redis 인스턴스를 함께 쓰게 함
- 광고 리포트 배치를 Spark 잡과 Spring Batch로 나눠 집계하고, Flink 잡을 Docker 이미지로 만들어 Helm으로 Kubernetes에 배포
</div>

<div class="pf-card cv-job" markdown="1">
2016.12 – 2022.04
{: .pf-when}

NAVER
{: .pf-title role="heading" aria-level="3"}

Front End Developer → Data Engineer → Data Engineering Tech Lead
{: .pf-role}

- **Data Engineering Tech Lead** (2021.04 – 2022.04): 6명 팀의 기술 리드로 한국·일본·라이브 방송 서비스에 나뉘어 있던 로그(하루 수억 건)를 한 파이프라인으로 통합하는 과제와 글로벌 대시보드 10여 종 과제를 이끎
- **Data Engineer** (Back End 포함, 2018.10 – 2021.04): VIBE·LINE MUSIC·NOW [로그 시스템](/posts/log-collection-api/)을 한국·일본으로 확장. [Spark Streaming 적재](/posts/spark-streaming-to-hive/), [지표 배치](/posts/pyspark-indicator-batch/) 수십 개, 사용자 수백만 명의 [연말 결산](/posts/year-end-recap-spark/) 데이터, HBase 개인화 API 개발
- **Front End Developer** (2016.12 – 2018.09): 블로그·포스트 스마트에디터 컴포넌트(React·MobX)
</div>

## 오픈소스

<dl class="pf-stats">
  <div><dt>머지된 PR (2018년부터)</dt><dd>144개</dd></div>
  <div><dt>그중 Apache Superset</dt><dd>42개</dd></div>
</dl>

- **Apache Superset**: 다운로드 사유 기록 기능을 [SIP-230으로 제안](/posts/superset-download-reason-sip/)해 dev@ 투표(binding +1 네 표) 통과 후 머지. MCP 서버에 [차트 캐시 타임아웃 조회 도구](https://github.com/apache/superset/pull/47185)를 추가하고, API 키 화면이 [발급할 수 있는 권한 범위만 보여 주도록](/posts/superset-api-key-scopes/) 수정
- **Apache Spark**: [`SparkSession.builder.config(Map)`](/posts/spark-session-config-map/) 추가, 3.4.0 포함
- **Apache Iceberg**: Kafka Connect [`id-columns` 대소문자 처리](/posts/iceberg-kafka-connect-mixed-case/) 수정(#19042, 2026-12 머지)
- **Apache Airflow**: [긴 task 이름 표시](/posts/airflow-long-task-names/) 수정, Pools 화면 자동 새로고침 추가. [DAG 실행이 서로 기다리며 멈추는 문제](/posts/airflow-max-active-runs-deadlock/)의 수정안 제출(draft)
- **PyAthena**: [복합 타입(MAP·ARRAY·STRUCT) 파싱](/posts/pyathena-complex-types/) 수정

[그 외 기여는 Portfolio에 정리했습니다.](/portfolio/)

## 사이드 프로젝트

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard): Claude Code 세션을 k9s처럼 관리하는 터미널 UI (Go)
- [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): JetBrains IDE 창 탭에 브랜치와 에이전트 상태를 표시하는 플러그인 (Java)

## 기술

| 분야 | 기술 |
|---|---|
| 수집·스트리밍 | Kafka, Kafka Connect, Debezium, Amazon MSK, Flink, Spark Streaming, Avro |
| 저장·쿼리 | Iceberg, S3 Tables, Parquet, HDFS, Hive, Spark SQL, Athena, Presto·Trino, MySQL, HBase, Redis |
| 배치·오케스트레이션 | Spark, Airflow, EMR, Spring Batch |
| 서빙·거버넌스 | Superset, DataHub, Spring Boot, Django |
| 언어·인프라 | Kotlin, Java, Python, Go, TypeScript, SQL · AWS, Terraform, Docker, Kubernetes(Helm), GitHub Actions |

## 학력·자격

- **명지대학교** 컴퓨터공학 학사 (학점 4.18/4.5)
- 투자자산운용사(2025), 정보처리기사(2016), OCP 11g Administration(2016), 리눅스마스터 2급(2013), 전산회계 2급(2010)
