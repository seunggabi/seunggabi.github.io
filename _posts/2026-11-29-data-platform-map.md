---
title: "혼자 맡은 데이터 플랫폼을 한 장에 그려 보니"
date: 2026-11-29 07:20:00 +0900
categories: [Platform & Infra, AWS]
tags: [data-platform, architecture, kafka, iceberg, airflow, flink, emr, athena, superset]
mermaid: true
pin: true
description: "수집, 전송, 저장, 처리, 소비, 관측, 개발 도구까지 혼자 운영하는 데이터 플랫폼 25개 구성요소를 한 장 지도로 그리고, 경로마다 그렇게 나눈 이유와 이중화를 어디에 먼저 했는지 적었다."
image:
  path: /assets/img/posts/data-platform-map/thumb.webp
  alt: 수집, 전송, 저장, 처리, 소비 다섯 칸과 관측, 개발 도구 띠로 그린 데이터 플랫폼 지도
---

지금 맡고 있는 서비스 데이터 플랫폼을 한 장에 그려 보니 상자가 28개 나왔다. 앱, 서비스 DB, Slack처럼 바깥에 있는 셋을 빼면 25개다. 25개 모두 내가 설계하고 운영한다. 다만 SigNoz는 계측만 내가 하고 수집 서버는 DevOps가 관리한다. 상자마다 쓰는 기술과 연결을 같이 적었다.

![데이터 플랫폼 한 장 지도](/assets/img/posts/data-platform-map/map.webp){: width="1600" height="1040" }
_수치와 내부 이름을 뺀 지도다. 점선 상자는 다른 팀이 관리하는 구성요소다._

회사 내부 이름과 서비스 이름은 뺐다.

## 데이터 흐름과 규모

지도는 다섯 칸에 관측과 개발 도구 띠를 붙인 모양이다. 지도의 연결 25개 중 데이터가 실제로 흐르는 길만 남기면 이렇다.

```mermaid
flowchart LR
    APP["앱 · 웹"] -->|HTTP| LOG["로그 수집 API"]
    LOG -->|Avro| K["Kafka"]
    DB["서비스 MySQL"] -->|binlog| KC["Kafka Connect (Debezium)"]
    KC --> K
    K -->|S3 sink| RAW["S3 로그 원본"]
    K -->|Iceberg sink| ICE["Iceberg"]
    K --> FL["Flink"]
    FL -->|실시간 로그| ICE
    RAW --> EMR["EMR Spark"]
    EMR -->|로그 마트| HIVE["Hive · Glue"]
    DB -->|"통계 SQL · 일 덤프"| AF["Airflow"]
    AF --> HIVE
    AF -->|통계 적재| AU["Aurora MySQL"]
    AF -->|클러스터 실행| EMR
    ICE --> ATH["Athena"]
    HIVE --> ATH
    ATH --> SS["Superset"]
    AU --> API["통계 API · 웹"]
```

규모는 대략 이렇다. 숫자는 실제 값이 아니라 규모를 짐작할 수 있게 바꾼 예시다.

| 구간 | 규모 |
|---|---|
| 로그 수집 | 하루 수백만 건 |
| CDC | Iceberg 테이블 수백 개 |
| 저장 | Hive·Glue 테이블 수백 개 |
| 배치 | Airflow DAG 1,000개 이상, EMR 일회성 클러스터 하루 수십 개 이하 |
| 실시간 | Flink 잡 몇 개 |
| 조회 | Athena 하루 수천 건, Superset 대시보드 수십 개 |

## 로그는 한 번 받아 두 갈래로 내린다

앱 로그는 Spring Boot 수집 API가 HTTP로 받아 Avro로 Kafka에 넣는다. Kafka가 응답하지 않으면 파일로 떨어뜨렸다가 다시 보낸다. 수집에서 로그를 잃지 않는 게 가장 먼저라서, 이 부분만 장애 경로를 코드로 따로 뒀다.

S3 sink가 Avro 파일을 그대로 쌓고, EMR 잡이 그 파일을 읽어 일 단위 로그 마트를 Hive에 만든다. Flink는 같은 토픽을 따로 읽어 Iceberg 실시간 로그 테이블에 쓰고, 가맹점·POI 매칭도 이쪽에서 한다.

S3의 Avro 원본은 가공하지 않은 사실 기록이라, 마트 로직이 바뀌거나 잘못 계산된 날이 나오면 이 원본에서 다시 만든다. 실시간 테이블은 몇 분 안에 봐야 하는 지표용이고, 틀리면 원본에서 다시 채울 수 있다. 실시간 경로 하나로 합치면 재처리할 때 Flink 잡의 상태와 오프셋까지 같이 되돌려야 한다.

## 서비스 DB는 CDC와 일 덤프를 같이 쓴다

서비스 MySQL의 변경분은 Debezium source 커넥터가 binlog로 받아 Kafka 토픽에 올리고, Iceberg sink 커넥터가 S3 Tables의 Iceberg 테이블에 반영한다. 분석 쿼리가 운영 DB에 붙지 않게 하려고 CDC를 뒀다. 저장 형식은 행 단위 변경을 덮어쓰면서도 Athena에서 그대로 읽을 수 있는 Iceberg로 골랐다.

모든 테이블을 CDC로 올리지는 않았다. 하루 한 번 스냅샷이면 충분한 테이블은 Airflow가 덤프해 dt 파티션 Parquet로 Hive에 쌓는다. 커넥터 하나에 테이블이 늘수록 스냅샷과 스키마 변경 처리 부담이 커지기 때문에, 분 단위 반영이 필요한 테이블만 CDC로 둔다.

## 배치는 Airflow와 일회성 EMR로 돈다

DAG의 상당수가 통계 SQL DAG이고, 재계산(replay) DAG도 수백 개다. 대부분 같은 팩토리가 SQL 파일로 만들어 내는 DAG라 개수만큼 관리 부담이 늘지는 않는다. Airflow 구조와 설정은 [이전 글](/posts/airflow-1000-dags/)에 따로 적었다.

무거운 변환은 EMR에 보낸다. 상시 클러스터를 두지 않고 Airflow가 잡마다 클러스터를 띄웠다가 끝나면 내린다. 배치가 몰리는 시간이 하루 중 짧아서, 그 시간만 비용을 내는 쪽이 상시 클러스터보다 싸다. Iceberg 중복 제거 같은 테이블 유지보수도 같은 방식으로 돈다.

## 조회는 용도마다 다른 곳에서 한다

셀프 BI와 SQL Lab은 Superset으로 하고, Superset은 Athena를 거쳐 Iceberg와 Hive를 조회한다. 띄워 둘 서버가 없고 비용도 스캔한 만큼만 나가서 분석 조회는 Athena에 맡겼다.

앱과 파트너에게 보여 주는 통계는 Athena로 바로 읽지 않는다. Airflow가 집계 결과를 Aurora MySQL에 적재하고, Spring Boot 통계 API와 Next.js 웹이 거기서 읽는다. 화면 응답은 밀리초 단위여야 하는데 Athena 쿼리는 초 단위로 걸리기 때문이다.

## 이중화는 데이터를 잃는 곳부터

구성요소마다 이중화 수준을 다르게 뒀다. 멈추면 데이터를 잃을 수 있는 수집 경로에 가장 먼저 힘을 줬다. 뒤쪽은 멈춰도 Kafka와 S3에 들어온 데이터가 남아 있어, 다시 뜬 뒤 오프셋이나 재계산 DAG로 따라잡는다. 그래서 장애를 빨리 아는 쪽에도 같이 힘을 썼다.

## 관측과 개발 도구

트레이스와 로그는 서비스마다 OpenTelemetry Java agent를 붙여 SigNoz로 보낸다. 데이터가 밀리거나 멈추는 신호는 CloudWatch 알람이 SNS와 Lambda를 거쳐 Slack으로 알리고, 알람은 Terraform으로 관리한다. 리포트와 DAG 알림은 Flask로 만든 알림 API가 Slack과 메일로 보낸다. 테이블 메타데이터와 리니지는 DataHub에 모은다.

개발 도구는 반복 작업을 줄이는 쪽으로 만들었다. GitHub Actions 워크플로가 테스트, AI 코드 리뷰, 주간 점검, 릴리스를 돌린다. 수집 API, 통계 API, Flink, Spark 잡은 Kotlin 공용 core 모듈을 같이 쓴다. Claude Code 커맨드와 검증한 SQL 예시로 티켓, PR, SQL 추출, 장애 분석을 처리하고, Slack 요청은 봇이 Notion 티켓으로 만든다.

## 구성요소별로 따로 쓴 글

- [Kafka가 멈춰도 앱 로그를 받는 수집 서버](/posts/log-server-kafka-fallback/)
- [커넥터 두 개로 서비스 DB를 Iceberg에 옮기는 CDC](/posts/cdc-connectors-to-iceberg/)
- [Flink 실시간 로그와 POI 매칭](/posts/flink-realtime-log-and-poi/)
- [EMR 클러스터를 잡마다 띄우고 내리는 배치](/posts/transient-emr-from-airflow/)
- [데이터 플랫폼 알람이 Slack까지 가는 길](/posts/data-platform-alarms/)
- [혼자 운영하는 데이터 플랫폼의 개발 자동화](/posts/solo-data-team-automation/)
- [Airflow DAG를 많이 돌리는 구조와 설정](/posts/airflow-1000-dags/)

## English summary

I run a data platform with 25 components on my own, from log collection and CDC to BI and observability. I drew all of it on one map. App logs enter Kafka once and then split into two paths: raw Avro files on S3 for reprocessing, and Flink into an Iceberg table for near real-time use. Service DB changes go to Iceberg through Debezium, and tables that only need a daily snapshot are dumped by Airflow. I put redundancy first where a stop would lose data. Elsewhere a stop mostly delays the numbers: events already in Kafka and S3 stay there, and replay DAGs catch up.
