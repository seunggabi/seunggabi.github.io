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

CDC부터 스트리밍, 레이크하우스까지 데이터 플랫폼을 설계·운영하는 데이터 엔지니어입니다. 10년 차 개발자이고, 그중 8년 넘게 데이터 엔지니어링을 했습니다. 2025년에 투자자산운용사 자격을 취득했습니다.

{% include cv-contact.html lang="ko" %}
</div>

## 핵심 역량

- **스트리밍·CDC**: MySQL 테이블 약 200개를 Iceberg에 적재하는 CDC를 설계·운영, 1시간 간격 배치를 약 3분마다 반영하는 CDC로 전환
- **데이터 정확성·근본 원인**: 취소가 빠지던 결제 데이터를 바로잡고, 적재 장애는 원인을 오픈소스 코드까지 추적해 수정
- **대규모 처리**: 하루 수억 건의 NAVER 음악 로그 시스템을 한국·일본으로 확장하고, 6명 팀의 기술 리드로 통합
- **처리 방식 판단·비용**: 작업에 따라 단일 DB, Athena, Spark를 구분, 티맵모빌리티에서 EMR·S3 비용 40% 절감 (입사 전과 튜닝 후 비교)

## 경력

<div class="pf-card pf-tint cv-job" style="--h: 260" markdown="1">
2023.10 – 현재
{: .pf-when}

오렌지스퀘어 (WOWPASS)
{: .pf-title role="heading" aria-level="3"}

Data Engineering Team Lead · 1인 팀으로 데이터 플랫폼 담당
{: .pf-role}

- 데이터 플랫폼의 수집·저장·처리·서빙·관측·CI를 설계·운영 ([플랫폼 지도](/posts/data-platform-map/)). 구성요소는 Kafka, Debezium, Flink, Iceberg, Airflow, EMR, Athena, Superset, DataHub 등이며, 관측 도구 SigNoz의 서버는 DevOps가 관리

**데이터 정확성과 CDC 설계: 취소가 빠지던 결제 데이터** ([결제 테이블 글](/posts/hive-vs-iceberg-partition-pruning/), [CDC 글](/posts/cdc-connectors-to-iceberg/))

- **문제와 원인**: 하루 한 번 덤프하던 결제 이력은 다음 날에야 보이고, 취소가 바꾼 원거래 날짜의 파티션을 다시 만들지 않아 늦은 취소가 빠짐
- **조치와 결과**: 최근 7일은 Iceberg(CDC), 그 이전은 Hive에 두는 혼합 구조로 바꾸고, 7일이 지난 취소는 해당 파티션을 다시 덤프. 변경이 약 3분 만에 보여 실시간에 가까운 분석이 가능해지고, 늦은 취소도 원거래 날짜에 반영
- **혼합 구조와 7일의 근거**: 취소의 99.78%가 7일 안에 들어오고, 90일로 늘리면 비용이 약 10배. append만 할 때의 풀스캔과 전체 이력의 병합 비용도 피함
- **Debezium·MSK Connect**: 조회 배치가 놓치던 삭제와 중간 변경까지 받고, 운영 DB 부하를 줄이려고 선택
- **sink와 컬럼 변경**: 더는 관리되지 않는 부담을 감수하고 upsert가 되는 databricks 커넥터를 선택. 추가된 컬럼은 Schema Registry로 자동 반영
- **커밋 주기 3분**: 데이터가 보이는 간격이라 분석 용도에 맞춰 결정. 작은 파일은 S3 Tables 자동 병합과 EMR 정리 잡으로 줄임

**장애를 추적해 Apache Iceberg까지 수정** ([글](/posts/iceberg-kafka-connect-mixed-case/))

- **문제와 원인**: 커넥터가 테이블 이름도 없는 오류만 남기고 멈춤. 테이블을 절반씩 빼며 좁혀, 설정과 컬럼 이름의 대소문자가 다른 것을 확인
- **조치와 결과**: DDL로 복구하고, 같은 문제가 남아 있던 Apache Iceberg도 고쳐 머지

**분산 처리와 단일 노드 처리의 구분**

- **Spark를 쓰지 않은 일**: 앱과 파트너 화면의 통계 같은 SQL 집계는 읽기 DB에서 처리. 짧은 조회는 시작에 몇 분이 걸리는 EMR 대신 Athena 사용
- **Spark가 필요했던 일**: 크게 읽고 다시 쓰는 원본 로그 변환은 필요할 때만 [일회성 EMR](/posts/transient-emr-from-airflow/)로 처리. 20분 쉬면 자동 종료

**그 밖의 운영**

- **누락과 지연**: lag가 0인데 멈춘 [CDC까지 알람](/posts/data-platform-alarms/)으로 감지. 늦은 데이터는 재계산 DAG로 최근 N일을 다시 집계
- **로그 수집**: 앱 이벤트 하루 약 170만 건을 Avro·Kafka·Flink로 적재해, 새 앱 버전의 로그를 몇 분 안에 확인
- **장애 대비**: 수집 서버를 이중화하고, Kafka 장애 때는 [파일로 받아 재전송](/posts/log-server-kafka-fallback/). 30분 넘게 멈춘 Airflow 태스크는 매시간 찾아 자동으로 다시 실행하고, 서버가 돌아오면 빠진 날짜부터 순서대로 처리
- **외부 연동**: 외부 결제·교통카드 연동 API 개발, Google Places로 가맹점 위치 매칭
- **배치·서빙**: [Airflow DAG 1,200여 개](/posts/airflow-1000-dags/)(그중 SQL 집계 750여 개, 재계산 370여 개)와 Superset 대시보드 100여 개 운영, DataHub 카탈로그 도입, 사내 KPI 대시보드 개발
</div>

<div class="pf-card cv-job" markdown="1">
2022.10 – 2023.10
{: .pf-when}

티맵모빌리티
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- **EMR·S3 비용 40% 절감**: 온디맨드 → 스팟 전환, Spark dynamic allocation, 파티션 프루닝, 작은 파일 줄이기를 함께 적용
- **개발 기간 단축**: 모노레포와 공용 core 모듈을 제안·적용해 잡 수십 개를 통합, 신규 잡 개발 3일 → 몇 시간
- **2천만 건 재저장**: 복호화 API의 응답을 기다리는 시간이 길어, Spark 잡 안에서 Kotlin 코루틴으로 동시 호출 수를 늘림
</div>

<div class="pf-card cv-job" markdown="1">
2022.04 – 2022.10
{: .pf-when}

버킷플레이스 (오늘의집)
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- **변경 누락 해결**: OLAP 동기화를 API 호출에서 Kafka 발행·구독으로 바꿔 [받는 쪽 배포 중 변경이 빠지던 문제](/posts/api-sync-to-kafka-subscribe/)를 없앰. 받는 서비스가 늘어도 보내는 쪽은 고칠 필요가 없음
- **모노레포·자원 공유**: 모노레포를 제안·적용하고, 서비스별 MySQL·Redis를 함께 쓰게 함
- **배치·컨테이너**: 광고 리포트를 Spark와 Spring Batch로 나눠 집계하고, Flink 잡을 Docker와 Helm으로 Kubernetes에 배포
</div>

<div class="pf-card cv-job" markdown="1">
2016.12 – 2022.04
{: .pf-when}

NAVER
{: .pf-title role="heading" aria-level="3"}

Front End Developer → Data Engineer → Data Engineering Tech Lead
{: .pf-role}

- **Data Engineering Tech Lead** (2021.04 – 2022.04): 6명 팀의 기술 리드로 한국·일본·라이브 방송 서비스에 나뉘어 있던 로그(하루 수억 건)를 한 파이프라인으로 통합하는 과제와 글로벌 대시보드 10여 종 과제를 이끎. 데이터 시스템을 설계해 팀원의 작업 방향을 안내하고, 코드 리뷰와 멘토링을 맡음
- **Data Engineer** (Back End 포함, 2018.10 – 2021.04): VIBE·LINE MUSIC·NOW [로그 시스템](/posts/log-collection-api/)을 한국·일본으로 확장하고, 위치 로그의 좌표는 암호화한 지역 코드로 바꾼 뒤 지움. [Spark Streaming 적재](/posts/spark-streaming-to-hive/), [지표 배치](/posts/pyspark-indicator-batch/) 수십 개, 사용자 수백만 명의 [연말 결산](/posts/year-end-recap-spark/) 데이터, HBase 개인화 API 개발
- **Front End Developer** (2016.12 – 2018.09): 블로그·포스트 스마트에디터 컴포넌트(React·MobX)
</div>

## 오픈소스

<dl class="pf-stats">
  <div><dt>머지된 PR (2018년부터)</dt><dd>150개</dd></div>
  <div><dt>그중 Apache Superset</dt><dd>45개</dd></div>
</dl>

- **Apache Iceberg** (4개) · 커넥터 장애와 반복 읽기
  - Kafka Connect에서 대소문자 무시 옵션이 [키 컬럼에는 적용되지 않던 문제](/posts/iceberg-kafka-connect-mixed-case/) 수정 ([#19042](https://github.com/apache/iceberg/pull/19042))
  - PyIceberg 테이블 삭제 때 매니페스트를 한 번씩만 읽게 함. 스냅샷 300개 기준 14,856회 → 300회 ([#5035](https://github.com/apache/iceberg-python/pull/5035))
  - 컬럼 1,000개 스키마 병합을 529ms → 36ms로 단축 ([#5036](https://github.com/apache/iceberg-python/pull/5036), [#5038](https://github.com/apache/iceberg-python/pull/5038))
- **Apache Spark** (3개) · 설정 API와 테스트 안정화
  - [`SparkSession.builder.config(Map)`](/posts/spark-session-config-map/) 추가, 3.4.0 포함
  - 컴파일러에 따라 실패하던 코드 생성 테스트 수정 ([#61407](https://github.com/apache/spark/pull/61407))
- **Apache Superset** (45개) · 캐시 효율과 쿼리 비용
  - 다운로드 사유 기록 기능을 [SIP-230으로 제안](/posts/superset-download-reason-sip/)해 dev@ 투표(binding +1 네 표) 통과 후 머지
  - 필터 값의 순서만 달라도 캐시를 따로 만들던 문제 수정 ([#47102](https://github.com/apache/superset/pull/47102))
  - Snowflake·ClickHouse·Redshift의 실행 전 쿼리 비용 추정 ([#47179](https://github.com/apache/superset/pull/47179), [#47882](https://github.com/apache/superset/pull/47882), [#47890](https://github.com/apache/superset/pull/47890))
  - MCP 서버에 [차트 캐시 타임아웃 조회 도구](https://github.com/apache/superset/pull/47185) 추가
  - 제안 중인 SIP 3건(논의·투표 단계): 캐시 문제를 찾아 고치는 관리자 화면([SIP-251](https://github.com/apache/superset/discussions/48030)), 다중 인증(MFA) 확장 구조([SIP-252](https://github.com/apache/superset/discussions/48033)), 퇴사자 계정 자동 비활성화([SIP-253](https://github.com/apache/superset/discussions/48034))
- **Apache Airflow** (3개) · 운영 화면과 연동
  - [긴 task 이름 표시](/posts/airflow-long-task-names/) 수정, [Pools 화면 자동 새로고침](/posts/airflow-pools-auto-refresh/), [Tableau 작업 대상을 템플릿으로 지정](/posts/airflow-tableau-template-fields/)
- **PyAthena** (1개) · 조용한 데이터 누락
  - [복합 타입(MAP·ARRAY·STRUCT) 값이 오류 없이 빈 값으로 바뀌던 문제](/posts/pyathena-complex-types/) 수정

[그 외 기여는 Portfolio에 정리했습니다.](/portfolio/)

## 사이드 프로젝트

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard) + [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): Claude Code·Codex 세션을 k9s처럼 관리하는 터미널 UI (Go)와, 그 상태와 브랜치를 IDE 프로젝트 탭에 표시하는 JetBrains 플러그인 (Java)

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
