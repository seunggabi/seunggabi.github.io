---
title: "커넥터 두 개로 서비스 DB를 Iceberg에 옮기는 CDC"
date: 2026-11-29 08:10:00 +0900
categories: [Ingestion & CDC, Debezium]
tags: [cdc, debezium, kafka-connect, iceberg, s3, schema-evolution]
description: "운영 DB를 직접 읽지 않고 binlog로 변경분만 받아 Iceberg 테이블 수백 개에 반영하는 CDC를, 왜 이렇게 하는지부터 커밋 주기와 lag, 컬럼 추가, 덤프로 남긴 테이블까지 한 단계씩 넓혀 가며 정리했다."
mermaid: true
image:
  path: /assets/img/posts/cdc-connectors-to-iceberg/thumb.webp
  alt: 서비스 MySQL, MSK Connect, Kafka, Schema Registry, Iceberg를 강조한 플랫폼 지도
---

운영 DB에 분석 쿼리를 바로 날리면 어떻게 될까. 몇 달치 주문을 집계하는 쿼리 하나가 디스크와 CPU를 오래 잡고, 그동안 서비스의 결제와 조회가 같이 느려진다. 그래서 분석은 운영 DB를 읽지 않고, 운영 DB가 바뀐 내용만 받아 따로 쌓아 둔 테이블에서 한다. 이렇게 변경분을 받아 옮기는 방식을 CDC(Change Data Capture)라고 부른다.

이 플랫폼에서는 서비스 MySQL의 변경분이 커넥터 두 개를 거쳐 S3 Tables의 Iceberg 테이블이 된다. 운영 Iceberg 테이블은 수백 개이고, 대부분이 메인 서비스 DB에서 CDC로 들어온다. 숫자는 실제 값이 아니라 규모를 짐작할 수 있게 바꾼 예시다.

![서비스 MySQL, MSK Connect, Kafka, Schema Registry, Iceberg를 강조한 플랫폼 지도](/assets/img/posts/cdc-connectors-to-iceberg/map.webp){: width="1600" height="560" }
_[플랫폼 지도](/posts/data-platform-map/)에서 서비스 DB부터 Iceberg까지 CDC가 지나는 길이다._

## 변경분은 어디서 읽나

MySQL은 모든 변경을 binlog(MySQL이 커밋된 변경을 커밋 순서대로 적어 두는 로그)에 남긴다. 복제 서버도 이 binlog를 받아 같은 변경을 따라 한다.

Debezium은 DB의 변경 로그를 읽어 Kafka 이벤트로 바꾸는 오픈소스 커넥터다. 여기서 커넥터는 Kafka와 바깥 시스템 사이에서 데이터를 옮기는 Kafka Connect 플러그인이다. 바깥에서 Kafka로 넣는 쪽을 source, Kafka에서 바깥으로 내리는 쪽을 sink라고 부른다.

Debezium MySQL source 커넥터는 스스로를 복제 서버처럼 붙여 binlog를 읽는다. 행이 추가, 수정, 삭제될 때마다 변경 이벤트 하나를 만들어 테이블별 Kafka 토픽에 올린다. 운영 DB에는 쿼리가 아니라 복제 연결 하나가 붙을 뿐이다.

커넥터는 테이블마다 두지 않고 하나만 둔다. 테이블마다 커넥터를 두면 같은 binlog를 여러 번 읽고, DB에 붙는 복제 연결도 그만큼 는다. 그래서 Debezium source 커넥터 하나가 binlog를 한 번 읽어 테이블별 토픽으로 나눈다. 테이블을 추가할 때도 커넥터를 새로 만들지 않고 설정의 테이블 목록만 늘린다.

## Kafka에서 Iceberg로는 어떻게 내리나

토픽에 쌓인 변경 이벤트는 Iceberg sink 커넥터가 읽어 Iceberg 테이블에 반영한다. 원천에서 행이 바뀌면 Iceberg에서도 기본 키가 같은 행을 덮어써야 한다. 그래서 upsert(키가 있으면 고치고 없으면 넣는 쓰기)로 쓴다. Apache Iceberg의 Kafka Connect sink는 append만 하므로, upsert 모드가 있는 databricks 커넥터를 쓴다.

upsert를 하려면 sink가 어떤 컬럼이 키인지 알아야 한다. 그 컬럼을 sink 설정에 식별자 컬럼(id columns, 행을 구분하는 키로 쓸 컬럼. 보통 원천 테이블의 기본 키)으로 지정한다. 예를 들어 주문 테이블이면 `id`를 식별자 컬럼으로 두고, 같은 `id`의 변경이 오면 그 행을 새 값으로 바꾼다.

두 커넥터는 MSK Connect(AWS가 운영해 주는 Kafka Connect) 위에서 돈다. MSK Connect에는 이 밖에도 커넥터가 있는데, CDC에 쓰는 건 앞의 두 개다. S3 sink는 앱 로그 토픽을 Avro 파일로 내리는 용도다.

| 커넥터 | 하는 일 |
|---|---|
| Debezium MySQL source | binlog를 테이블별 토픽으로 |
| Iceberg sink | CDC 토픽을 Iceberg 테이블로 |
| S3 sink | 앱 로그 토픽을 Avro 파일로 |

source와 Iceberg sink의 처리량은 평소 거의 같다. 둘이 벌어지면 lag(sink가 아직 읽지 못하고 밀린 레코드 수)가 쌓이기 시작한 것이고, 그러면 알람이 울린다.

```mermaid
flowchart LR
    DB["서비스 MySQL"] -->|binlog| SRC["Debezium source"]
    SRC -->|"Avro · 테이블별 토픽"| K["Kafka"]
    SR["Schema Registry"] -.-> SRC
    K --> SINK["Iceberg sink"]
    SINK -->|"3분마다 커밋"| ICE["S3 Tables Iceberg"]
    ICE --> ATH["Athena"]
```

## 왜 3분마다 커밋하나

Iceberg sink는 레코드를 받는 대로 데이터 파일에 쓰고, 커밋은 모아서 한 번에 한다. 커밋은 "이 파일들이 이제 테이블에 속한다"고 테이블 메타데이터에 적는 일이다. 커밋이 끝나야 Athena에서 그 데이터가 보인다.

커밋마다 스냅샷(커밋 하나가 끝난 시점에 테이블을 이루는 파일 목록 전체)과 메타데이터 파일이 하나씩 생긴다. 주기를 줄이면 작은 파일이 빨리 늘고 정리 비용이 커진다. 반대로 주기를 늘리면 데이터가 늦게 보인다. 분석은 몇 분 늦어도 괜찮아서 3분으로 정했다.

작은 파일은 그래도 생긴다. 3분 동안 들어오는 레코드는 많지 않아 파일 하나가 크지 않다. 그래서 EMR에서 도는 유지보수 잡이 작은 파일을 다시 합친다. 형식은 Parquet zstd, 목표 크기는 128MB다.

## 그럼 lag는 어떻게 보나

토픽은 파티션 6개, 복제 3으로 만든다. 같은 행의 변경은 기본 키로 같은 파티션에 들어가서 한 행의 변경 순서는 지켜진다. lag는 파티션마다 따로 잡힌다.

커밋 주기는 lag 모양도 바꾼다. 이유는 lag를 재는 기준에 있다. lag는 파티션의 마지막 오프셋에서 컨슈머가 커밋한 오프셋(여기까지 처리했다고 Kafka에 남긴 위치)을 뺀 값이다.

sink는 커밋 주기마다 파일 정보를 control 토픽에 보내면서, 같은 트랜잭션으로 컨슈머 오프셋도 커밋한다. 테이블 커밋은 그 뒤 coordinator가 한다. 그래서 커밋 사이에는 이미 읽어서 파일에 쓴 레코드도 아직 처리 안 한 것으로 보여 lag로 잡힌다.

예를 들어 초당 100건이 3분 쌓이면 1만 8천 건이다. lag는 커밋 직전까지 오르다가, 커밋하면 오프셋이 한꺼번에 앞으로 가면서 떨어진다. 그래서 톱니 모양이 된다.

컨슈머 그룹 전체 lag는 모든 토픽의 파티션을 더한 값이라 더 크다. 평소에도 크게 출렁인다. 이 숫자로는 정상과 이상을 가르기 어려워서, 알람은 대표 토픽 하나의 lag에 건다. 기준값은 [알람 글](/posts/data-platform-alarms/)에 적었다.

## 서비스 DB에 컬럼이 추가되면

CDC 레코드도 앱 로그처럼 Avro(스키마를 따로 두고 값만 바이트로 담는 직렬화 형식)로 직렬화한다. 스키마는 Schema Registry(스키마를 버전별로 보관하는 서버)에 둔다.

서비스 DB에 컬럼이 생기면 Debezium이 새 스키마를 등록한다. Iceberg sink는 스키마 진화(테이블 스키마를 들어오는 데이터에 맞춰 바꾸는 기능) 옵션을 켜 두었다. 그래서 sink가 새 스키마를 보고 테이블에 컬럼을 더한다. 사람이 테이블을 먼저 고칠 필요가 없다.

JSON에 스키마를 같이 싣는 방식이면 레코드마다 스키마가 붙어 토픽이 커진다. Avro는 레코드에 스키마 ID만 싣고, 타입도 sink가 추측하지 않고 스키마에서 읽는다.


## 식별자 컬럼을 못 찾던 문제

upsert는 sink가 식별자 컬럼으로 행을 찾아 덮어쓴다. 테이블과 컬럼 이름에 대소문자가 섞이면 sink가 이 식별자 컬럼을 찾지 못했고, 직접 고쳐 Apache Iceberg에 [PR을 올렸다](/posts/iceberg-kafka-connect-mixed-case/).

## 모든 테이블을 CDC로 올리나

아니다. 하루 한 번 스냅샷이면 되는 테이블 수백 개는 Airflow가 매일 덤프해 Hive에 dt 파티션(날짜별로 나눈 파티션)으로 쌓는다.

둘은 유지보수 부담이 다르다. CDC 테이블은 커밋 파일과 삭제 파일이 계속 생긴다. 그래서 파일 압축과 스냅샷 만료(오래된 스냅샷과 그것만 쓰던 파일을 지우는 작업) 같은 유지보수가 필요하다. 덤프 테이블은 하루치 파티션을 통째로 갈아 끼우면 끝난다. 그래서 분 단위로 따라가야 하는 테이블만 CDC로 둔다.

## English summary

Analytics should not query the production database, so I copy only its changes. A Debezium source connector reads the MySQL binlog once and writes per-table Kafka topics, and an upsert-capable Iceberg sink (the databricks connector) writes them into hundreds of Iceberg tables on S3 Tables. Reading the binlog once for many tables avoids extra replication connections. The sink commits every 3 minutes, so lag rises and falls in a sawtooth between commits, and I alarm on one representative topic instead of the whole group. Tables that only need a daily snapshot stay as Airflow dumps, because they avoid the maintenance that CDC tables need.
