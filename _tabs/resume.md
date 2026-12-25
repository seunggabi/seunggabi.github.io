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

데이터 반영 주기를 1시간에서 3분으로 줄이고, EMR 비용을 40% 절감한 데이터 엔지니어입니다. CDC부터 스트리밍, 레이크하우스까지 데이터 플랫폼을 설계·운영합니다. 10년 차 개발자이고, 그중 8년 넘게 데이터 엔지니어링을 했습니다. 문제의 원인이 오픈소스에 있으면 업스트림에 직접 고쳐서 올립니다.

{% include cv-contact.html lang="ko" %}
</div>

## 경력

<div class="pf-card pf-tint cv-job" style="--h: 260" markdown="1">
2023.10 – 현재
{: .pf-when}

오렌지스퀘어 (WOWPASS)
{: .pf-title role="heading" aria-level="3"}

Data Engineering Team Lead · 1인 팀으로 데이터 플랫폼 담당
{: .pf-role}

- 수집부터 저장·처리·서빙·관측·CI까지 데이터 플랫폼 구성요소 25개를 혼자 설계·운영 ([플랫폼 지도](/posts/data-platform-map/))
- **CDC**: MySQL 테이블 약 200개를 [Debezium·MSK Connect로 Iceberg에 3분마다 커밋](/posts/cdc-connectors-to-iceberg/)해 반영 주기를 1시간에서 3분으로 단축, 무거운 분석 쿼리부터 운영 DB에서 분리. 분 단위 반영이 필요한 테이블만 CDC로 두고 나머지는 일 덤프
- **스트리밍**: 앱 이벤트 로그(하루 약 170만 건)를 Kafka·Flink로 Iceberg에 적재. Kafka 장애 때는 [수집 서버가 파일로 받아 재전송](/posts/log-server-kafka-fallback/)
- **배치**: [Airflow DAG 1,200여 개](/posts/airflow-1000-dags/)를 스케줄러 2~4대로 운영(DAG 팩토리 18종), EMR Spark는 일회성 클러스터로 실행
- **관측**: consumer lag로는 보이지 않는 [CDC source 정지](/posts/data-platform-alarms/)를 별도 알람으로 감지, MSK·EMR 알람을 Terraform 모듈로 관리
- **서빙**: DataHub 카탈로그 도입, Superset 운영 참여(대시보드 100여 개), 사내 KPI 대시보드 개발
- **개발**: 외부 결제·교통카드 연동 서버 API 개발, GitHub Actions 26개로 리뷰·릴리스 자동화
</div>

<div class="pf-card cv-job" markdown="1">
2022.10 – 2023.10
{: .pf-when}

티맵모빌리티
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- 모노 레포와 공용 core 모듈을 제안·적용해 배치 잡 수십 개를 통합, 신규 잡 개발 기간을 3일에서 몇 시간으로 단축
- 스팟 인스턴스, Spark dynamic allocation, 파티셔닝 조정으로 EMR 비용 40% 절감
- 2천만 건을 복호화해 다시 저장하는 코루틴 잡 등 Kotlin 배치 잡 개발
</div>

<div class="pf-card cv-job" markdown="1">
2022.04 – 2022.10
{: .pf-when}

버킷플레이스 (오늘의집)
{: .pf-title role="heading" aria-level="3"}

Data Engineer
{: .pf-role}

- OLAP 데이터 동기화를 API 호출에서 Kafka 비동기 방식으로 전환해, [받는 쪽 배포 중 변경이 빠지던 문제](/posts/api-sync-to-kafka-subscribe/)를 없앰
- 모노레포를 제안·적용하고, 서비스마다 따로 발급받던 MySQL·Redis 인스턴스를 core 모듈로 공유
- 광고 리포트 배치를 Spark 잡과 Spring Batch로 나눠 집계
</div>

<div class="pf-card cv-job" markdown="1">
2016.12 – 2022.04
{: .pf-when}

NAVER
{: .pf-title role="heading" aria-level="3"}

Front End Developer → Data Engineer → Data Engineering TL
{: .pf-role}

- **Data Engineering TL** (2021.04 – 2022.04): 6명 팀의 기술 리드. 한국·일본 서비스의 글로벌 로그 시스템(하루 수억 건)과 글로벌 대시보드 10여 종 과제 리드
- **Data Engineer** (Back End 포함, 2018.10 – 2021.04): VIBE·LINE MUSIC·NOW [로그 시스템](/posts/log-collection-api/) 확장, [Spark Streaming 적재](/posts/spark-streaming-to-hive/), [지표 배치](/posts/pyspark-indicator-batch/) 수십 개, 사용자 수백만 명의 [연말 결산](/posts/year-end-recap-spark/), HBase 개인화 API
- **Front End Developer** (2016.12 – 2018.09): 블로그·포스트 스마트에디터 컴포넌트(React·MobX)
</div>

## 오픈소스
{: .cv-break}

<dl class="pf-stats">
  <div><dt>머지된 PR (2018년부터)</dt><dd>132개</dd></div>
  <div><dt>그중 Apache Superset</dt><dd>39개</dd></div>
</dl>

- **Apache Superset**: 다운로드 사유 기록 기능을 [SIP-230으로 제안](/posts/superset-download-reason-sip/)해 dev@ 투표(binding +1 네 표) 통과 후 머지, 시간 포맷 [`epoch_us`](/posts/superset-epoch-us/), `superset doctor` 캐시 점검 명령
- **Apache Spark**: [`SparkSession.builder.config(Map)`](/posts/spark-session-config-map/) 추가, 3.4.0 포함
- **Apache Iceberg**: Kafka Connect [`id-columns` 대소문자 처리](/posts/iceberg-kafka-connect-mixed-case/) 수정
- **Apache Airflow**: [`TableauOperator` 템플릿 필드](/posts/airflow-tableau-template-fields/), [긴 task 이름 표시](/posts/airflow-long-task-names/) 수정. 커뮤니티 Helm 차트의 [release 이름 길이 검증](/posts/airflow-helm-release-name/) 수정
- **PyAthena**: [복합 타입(MAP·ARRAY·STRUCT) 파싱](/posts/pyathena-complex-types/) 수정
- **CI·문서 유지보수**: 이음오피스의 테스트를 병렬 러너로 나눠 [CI 소요 중앙값을 53분에서 27분으로 단축](https://github.com/pblsketch/ieumoffice/pull/944), Apache Beam·OpenDAL·Paimon·Pinot 등의 [CI 캐시 한도 초과](/posts/ci-cache-limit/), 깨진 빌드, 문서 링크 수정
- **진행 중**: Apache Airflow [스케줄러 멈춤](/posts/airflow-max-active-runs-deadlock/) 수정(리뷰 중), Apache Flink [원격 잡 JAR 실행](/posts/flink-cli-remote-jar/)(FLINK-6405, 논의 중)

[더 많은 기여는 Portfolio에 정리했습니다.](/portfolio/)

## 사이드 프로젝트

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard): Claude Code 세션을 k9s처럼 관리하는 터미널 UI (Go)
- [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): JetBrains IDE 창 탭에 브랜치와 에이전트 상태를 표시하는 플러그인 (Java)
- [agent-kakao](https://github.com/seunggabi/agent-kakao): AI 에이전트가 카카오톡 데스크톱 앱으로 메시지를 읽고 보내는 CLI·MCP 서버 (Python)
- 웨일 브라우저 확장 3종: 누적 사용자 6만 명 이상(2024-11 기준)
- [기술 블로그](/): CDC, Kafka Connect, Iceberg, Flink·Spark 내부 동작, 시스템 디자인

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
- 초·중학교 재학 중 IT 자격증 8개 취득(2004–2007)
