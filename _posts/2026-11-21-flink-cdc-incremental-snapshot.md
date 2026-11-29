---
title: "Flink CDC가 잠금 없이 스냅샷과 binlog를 잇는 방법"
date: 2026-11-21 03:46:00 +0900
categories: [Ingestion & CDC, Debezium]
tags: [flink-cdc, flink, cdc, mysql, debezium, iceberg, kafka-connect, concept]
description: "Flink CDC가 MySQL 초기 적재 중에도 쌓이는 binlog를 청크 단위 incremental snapshot과 체크포인트로 합치고 복구하는 방식을 설명한다."
mermaid: true
---

MySQL 테이블을 처음 레이크로 옮기는 동안에도 binlog(MySQL이 커밋된 변경을 커밋 순서대로 적어 두는 로그)에는 변경이 계속 쌓인다. 그래서 초기 적재에는 두 가지 문제가 있다. 읽는 사이 바뀐 행을 어떻게 합칠지, 읽다 죽으면 어디부터 다시 읽을지다.

Debezium으로 푼다면 태스크 하나로 도는 source 커넥터에 signal을 넣어 테이블마다 incremental snapshot을 건다. signal은 원천 DB의 signal 테이블에 행을 써서 커넥터에 내리는 명령이다. incremental snapshot은 스트리밍을 멈추지 않고 테이블을 청크(기본 키 범위로 잘라 한 번에 읽는 조각) 단위로 읽는 방식이다.

Apache Flink CDC는 같은 문제를 다르게 푼다. 여러 reader가 청크를 나눠 읽고, 진행 상황을 Flink 체크포인트에 남긴다. 체크포인트는 잡의 모든 연산자 상태와 source 읽기 위치를 같은 순간 기준으로 함께 저장해 두는 스냅숏이다.

버전은 Flink CDC 3.7.0, 예제의 Flink는 1.20.3 기준이다.

## binlog를 해석하는 건 안에 든 Debezium이다

Flink CDC의 MySQL source는 binlog 해석을 Debezium MySQL 커넥터 코드에 맡긴다. [Kafka Connect 글](/posts/kafka-connect-workers-tasks/)의 워커와 태스크 없이, Flink 태스크 안에서 Debezium reader를 돌린다. 그래서 binlog 설정과 계정 권한(`SELECT`, `SHOW DATABASES`, `REPLICATION SLAVE`, `REPLICATION CLIENT`)은 Debezium과 거의 같다.

Flink CDC가 그 위에 얹은 것은 세 가지다. 스냅샷을 나눠 읽는 프레임워크, 체크포인트에 들어가는 읽기 위치, YAML 파이프라인이다. 3.7은 Flink 1.20.x와 2.2.x에서 돈다.

쓰는 방법은 둘이다. 첫째는 Flink SQL `mysql-cdc`나 DataStream `MySqlSource`로 잡 안에서 changelog 스트림을 받는 것이다. changelog 스트림은 행의 추가, 수정, 삭제를 일어난 순서대로 흘려보내는 변경 기록 스트림이다. 이 경우 뒤의 연산과 sink는 직접 짠다.

둘째는 YAML 파이프라인이다. `source`, `transform`, `route`, `sink`, `pipeline` 블록으로 된 YAML을 `flink-cdc.sh`로 제출한다. 이 방식은 DDL까지 스키마 변경 이벤트로 흘려 sink에 반영한다.

## 청크는 PK 첫 컬럼으로 자른다

청크를 자르려면 먼저 기준 컬럼이 있어야 한다. 이 컬럼을 chunk key라고 하고, incremental snapshot은 테이블을 chunk key의 범위로 나눈다. 기본 chunk key는 PK의 첫 컬럼이고, 청크 크기는 `scan.incremental.snapshot.chunk.size`(기본 8096행)다.

숫자형 자동 증가 키는 최솟값과 최댓값 사이를 고정 간격으로 자른다. id가 1부터 1,000,000까지 빈틈없이 있으면 약 8096씩 끊어 124개 청크가 된다. 다른 타입은 `SELECT MAX(key) FROM (SELECT * FROM t WHERE key > ? ORDER BY key LIMIT n)` 꼴의 쿼리로 다음 경계를 하나씩 찾는다. 지금 경계 뒤로 n행을 세어, 그 마지막 키를 다음 경계로 삼는 쿼리다.

첫 청크와 마지막 청크는 `(-∞, 첫 경계)`, `[마지막 경계, +∞)`처럼 한쪽이 열려 있다. 키 값이 범위에 고르게 퍼져 있지 않으면 고정 간격 청크의 행 수가 들쭉날쭉해진다. 예를 들어 id가 1~1000과 9,000,000 근처에만 몰려 있으면 가운데 청크는 거의 비고, 양 끝 몇 개에 행이 몰려 reader 사이 일이 기운다.

PK가 없는 테이블은 `scan.incremental.snapshot.chunk.key-column`에 NOT NULL 컬럼을 지정해야 한다. 그 컬럼이 UPDATE로 바뀌지 않으면 exactly-once(빠짐도 중복도 없이 한 번씩), 바뀌면 at-least-once(빠지지는 않지만 중복될 수 있음)다.

PK가 있는 테이블에서 PK가 아닌 컬럼을 chunk key로 고르면 더 위험하다. `id=0` 행의 `pid`가 2에서 4로 바뀐다고 하자. 그 순간 두 reader가 `pid` 범위 (1, 3]과 (3, 5]를 각각 읽고 있으면, 두 청크에 같은 `id`가 서로 다른 값으로 들어간다. 그리고 어느 쪽이 나중에 반영될지 정해지지 않는다.

## 청크 하나는 LOW와 HIGH 사이의 binlog로 보정한다

LOW와 HIGH는 청크를 읽기 직전과 직후의 binlog 위치다. 이렇게 청크 앞뒤에 찍어 두는 로그 위치 표시를 이 분야에서는 워터마크라고 부른다. 여기서 워터마크는 청크를 읽기 전과 뒤의 로그 위치를 표시해 두는 기준점이라는 뜻이다. 스트림 처리에서 이벤트 시간이 어디까지 왔는지 나타내는 워터마크와는 다르다.

reader는 청크마다 다음 순서로 일한다.

```mermaid
sequenceDiagram
  participant R as 스냅샷 reader
  participant M as MySQL
  R->>M: 현재 binlog 위치 조회 (LOW)
  R->>M: 청크 범위 SELECT
  Note over R: 청크 행을 메모리 버퍼에 둔다
  R->>M: 현재 binlog 위치 조회 (HIGH)
  R->>M: LOW부터 HIGH까지 binlog 읽기
  Note over R: 청크 범위에 드는 변경만 버퍼에 upsert
  R-->>R: 버퍼 전체를 INSERT로 내보낸다
```

SELECT가 binlog의 어느 위치에 해당하는 상태를 읽었는지는 알 수 없다. LOW 뒤, HIGH 앞이라는 것만 안다. 그래서 그 구간의 변경을 전부 버퍼에 덮어쓴다. SELECT가 이미 본 변경을 한 번 더 적용해도 같은 키에 같은 행이 덮일 뿐이고, 못 본 변경은 이때 채워진다. 결과는 HIGH 시점의 청크다(알고리즘에서 따라 나오는 추론이다).

예를 들어 청크 범위가 id 1~100이고, LOW와 HIGH 사이 binlog에 id=7의 status를 `paid`로 바꾼 UPDATE가 있다고 하자. SELECT가 이미 `paid`를 읽었든 아직 `created`를 읽었든, 버퍼의 id=7을 `paid`로 덮어쓰면 결과는 같다. 같은 구간에 id=500의 변경이 있으면 청크 범위 밖이라 무시한다.

버퍼의 행은 모두 INSERT로 나간다. Flink 안에서는 `+I`(새 행 추가를 뜻하는 변경 종류 표시)가 붙은 행이다. 변경 종류가 Flink 행에 붙는 방식은 [RowKind 글](/posts/flink-changelog-and-rowkind/)에 있다.

이 알고리즘은 Netflix의 DBLog 논문에서 왔다. Debezium의 incremental snapshot도 같은 생각에서 나왔다. 세 구현의 차이는 워터마크를 어떻게 찍느냐에 있다.

| | DBLog | Debezium incremental snapshot | Flink CDC |
|---|---|---|---|
| 워터마크 | 원천 DB의 watermark 테이블에서 UUID 행을 UPDATE | signal 테이블에 쓴다. GTID를 켜면 read-only 방식도 있다 | 현재 binlog 위치를 조회만 한다 |
| 원천에 쓰기 | 필요 | 기본 방식은 필요 | 필요 없음 |
| 윈도 안에서 키가 겹치면 | 청크에서 그 키의 행을 지운다 | 버퍼에서 그 키의 행을 버린다 | 로그의 변경을 버퍼에 upsert한다 |

DBLog와 Debezium은 원천 DB의 작은 테이블에 행을 써서, 그 쓰기가 로그에 남은 자리를 워터마크로 삼는다. Flink CDC는 아무것도 쓰지 않고 현재 binlog 위치를 조회해 그대로 워터마크로 쓴다.

세 방식 모두 테이블 잠금을 쓰지 않는다. Flink CDC는 `FLUSH TABLES WITH READ LOCK`(모든 테이블에 거는 전역 읽기 잠금)을 걸지 않으니 `RELOAD` 권한도 필요 없다. Debezium 쪽 윈도 동작은 [CDC 개념 글](/posts/change-data-capture/)에 그림으로 있다. Debezium signal 테이블에 쓰려면 쓰기 권한이 있는 계정이 필요하다. 위치를 조회만 하는 Flink CDC에는 그런 계정이 필요 없다.

## 스냅샷이 끝나면 binlog reader 하나가 이어받는다

청크가 다 끝나면 source는 binlog를 태스크 하나로 읽는다. binlog는 서버마다 순서가 정해진 로그 하나라서, 나눠 읽으면 순서를 다시 맞춰야 한다(일반적인 추론이다).

3.7.0 코드에서 binlog reader는 청크들의 HIGH 가운데 가장 이른 위치에서 시작한다. 이벤트마다 그 키가 속한 청크를 찾아, 위치가 그 청크의 HIGH 뒤일 때만 내보낸다. 테이블의 가장 늦은 HIGH를 지나면 거르지 않는다. 그래서 키마다 스냅샷 행과 binlog 변경이 빠짐도 겹침도 없이 이어진다.

예를 들어 청크 A의 HIGH가 위치 100, 청크 B의 HIGH가 위치 150이라고 하자. binlog reader는 100부터 읽는다. 위치 120의 이벤트가 청크 A의 키면 A의 HIGH 뒤이니 내보낸다. 청크 B의 키면 B의 스냅샷에 이미 반영된 변경이니 버린다. 150을 지나면 모든 이벤트를 내보낸다.

binlog reader는 청크가 모두 끝난 뒤 체크포인트가 한 번 완료될 때까지 기다렸다가 시작한다. 스냅샷 데이터를 아래 연산자가 다 받았다는 확인이다. 이 동작에서 운영 조건 두 가지가 나온다(코드에서 읽은 추론이다).

- 첫 청크의 HIGH부터 스냅샷이 끝날 때까지의 binlog가 원천에 남아 있어야 한다. 스냅샷이 binlog 보존 기간보다 오래 걸리면, MySQL 에러 1236처럼 시작할 파일이 없다.
- 스냅샷 중에 끝난 청크의 새 변경은 binlog 단계가 시작돼야 나간다. 큰 테이블의 초기 적재 동안 sink 쪽 데이터는 청크를 읽은 시점에 머문다.

체크포인트에 남는 내용도 두 단계가 다르다. 스냅샷 단계는 끝난 청크 목록을 상태(연산자가 레코드 사이에 기억해 두는 값)에 넣는다. 장애가 나면 끝나지 않은 청크부터 다시 읽는다. binlog 단계는 읽은 binlog 위치를 상태에 넣는다. 복구할 때 source 위치를 체크포인트에서 가져오는 원리는 [Flink 체크포인트 글](/posts/flink-state-and-checkpoints/)과 같다.

스냅샷이 끝나면 binlog는 reader 하나만 읽으니 나머지 reader는 놀게 된다. 이 reader들은 `scan.incremental.close-idle-reader.enabled`로 닫는다.

## server-id는 reader 수만큼 범위로 준다

MySQL에서 binlog를 받아 가는 쪽은 복제본처럼 원천에 붙는 복제 클라이언트이고, 저마다 고유한 ID를 내야 한다. Debezium의 `database.server.id`가 커넥터의 그 ID다. Flink CDC도 같지만, 청크마다 binlog를 읽는 스냅샷 reader가 각자 클라이언트로 붙는다.

그래서 `server-id`에 범위를 주고, 범위에 든 ID 수가 병렬도보다 적으면 안 된다. 병렬도가 4면 `5401-5404`처럼 준다. 비워 두면 5400에서 6400 사이 임의 값이 잡힌다.

두 잡이 같은 ID를 쓰면 문제가 된다. MySQL이 연결과 binlog 위치를 ID로 관리하므로 엉뚱한 위치를 읽을 수 있다. 같은 DB에 Debezium 커넥터와 Flink CDC 잡이 함께 붙는다면 서로의 범위도 겹치면 안 된다.

## 시작 모드는 Debezium snapshot.mode와 짝이 맞는다

`scan.startup.mode`는 잡이 처음 뜰 때 어디서부터 읽을지 정한다. 스냅샷을 받는 모드 셋은 Debezium에 짝이 있다.

- `initial`(기본)은 청크 스냅샷 뒤에 binlog로 넘어간다. Debezium `initial`과 가깝다.
- `latest-offset`은 기존 행 없이 지금 binlog 위치부터 읽는다. Debezium `no_data`와 가깝다.
- `snapshot`은 스냅샷만 받고 끝난다. Debezium `initial_only`와 가깝다.

`earliest-offset`, `specific-offset`, `timestamp`는 스냅샷 없이 지정 위치(파일과 위치, GTID 집합, 시각)부터 읽고, Debezium에 짝이 없다. GTID는 MySQL이 트랜잭션마다 붙이는, 복제 구성 전체에서 고유한 ID다.

지정 위치에서 시작할 때는 그 뒤에 DDL이 있었는지 봐야 한다. 내장 Debezium reader는 현재 테이블 구조만 들고 있다. 그래서 옛 구조로 쓰인 binlog 레코드는 해석하지 못하고 실패한다.

변경이 드문 테이블은 다른 문제가 있다. 읽을 이벤트가 없으면 기록된 위치가 앞으로 가지 않고, 그 위치의 binlog가 보존 기간을 넘겨 지워질 수 있다. `heartbeat.interval`(기본 30초)이 주기적으로 위치를 앞으로 밀어 이를 막는다.

나중에 테이블을 추가하는 방법은 Debezium과 다르다. Debezium signal은 커넥터를 멈추지 않고 테이블 하나에 스냅샷을 건다. Flink CDC는 잡을 다시 띄워야 한다. 잡을 세이브포인트로 멈추고 테이블 목록을 넓혀 다시 띄우면 새 테이블만 스냅샷부터 읽는다.

이 새 테이블 스캔(파이프라인 `scan.newly-added-table.enabled`, DataStream `scanNewlyAddedTableEnabled`)은 세이브포인트나 체크포인트에서 다시 시작할 때만 동작한다.

## YAML 파이프라인으로 MySQL에서 Iceberg까지

로컬에서 돌려 볼 수 있는 구성이다. MySQL 8.4는 binlog가 기본으로 켜져 있고 형식도 ROW다. 먼저 원천 테이블을 만들고 행 두 개를 넣는다.

```sql
-- MySQL 8.4
CREATE DATABASE app_db;
CREATE TABLE app_db.orders (
  id BIGINT PRIMARY KEY, status VARCHAR(16), amount DECIMAL(10, 2), paid TINYINT(1)
);
INSERT INTO app_db.orders VALUES (1, 'paid', 1200.00, 1), (2, 'created', 300.00, 0);
```

```yaml
# mysql-to-iceberg.yaml (Flink CDC 3.7.0, Flink 1.20.3)
source:
  type: mysql
  hostname: 127.0.0.1
  port: 3306
  username: root
  password: 123456
  tables: app_db.orders
  server-id: 5401-5404
  server-time-zone: UTC

transform:
  - source-table: app_db.orders
    projection: \*, UPPER(status) AS status_code

route:
  - source-table: app_db.orders
    sink-table: ods.orders

sink:
  type: iceberg
  catalog.properties.type: hadoop
  catalog.properties.warehouse: file:///tmp/iceberg-warehouse

pipeline:
  name: mysql-to-iceberg
  parallelism: 4
  schema.change.behavior: lenient
  flink-conf:
    execution.checkpointing.interval: 10s
```

이 YAML은 `app_db.orders`를 읽어 status를 대문자로 바꾼 컬럼을 하나 더하고, Iceberg의 `ods.orders`로 보낸다. 병렬도 4에 맞춰 server-id도 네 개를 주고, 체크포인트는 10초마다 찍는다. 아래 명령은 이 YAML과 필요한 jar를 넘겨 파이프라인을 제출한다.

```bash
# Flink 1.20.3 클러스터를 띄우고 flink-cdc-3.7.0/lib에 mysql, iceberg 파이프라인 커넥터 jar를 넣는다
bash bin/flink-cdc.sh mysql-to-iceberg.yaml \
  --jar mysql-connector-java-8.0.27.jar \
  --jar iceberg-flink-runtime-1.20-1.10.0.jar \
  --jar flink-shaded-hadoop-2-uber-2.8.3-10.0.jar
```

Iceberg sink는 테이블이 없으면 만들고, 원천 테이블에 PK가 있어야 한다. exactly-once는 지원하지 않는다. at-least-once라서 같은 행이 두 번 올 수 있지만, PK로 덮어쓰니 결과는 한 벌이다. 이렇게 여러 번 써도 결과가 같은 쓰기를 멱등 쓰기라고 한다.

3.7.0 코드의 writer는 PK를 identifier 필드(Iceberg가 행을 식별하는 키 컬럼)로 둔 upsert 모드다. upsert는 기존 데이터 파일을 고치지 않는다. 대신 "이 PK의 옛 행은 지운 것으로 본다"는 equality delete 파일을 쓰고 새 행을 추가한다. equality delete는 지울 행을 키 값으로 적어 두고 읽을 때 걸러 내는 Iceberg 삭제 파일이다. 그래서 커밋마다 equality delete가 쌓인다([Iceberg 행 단위 삭제 글](/posts/iceberg-row-level-deletes/)).

`paid`는 `treat-tinyint1-as-boolean.enabled`(기본 `true`) 덕에 BOOLEAN으로 간다.

원천에서 컬럼이 바뀌면 sink에 어떻게 반영할까. `schema.change.behavior`가 이를 정하고, 다섯 가지가 있다.

- `exception`은 변경이 오면 예외를 낸다.
- `evolve`는 변경을 전부 적용하고, 실패하면 잡이 failover한다.
- `try_evolve`는 sink가 못 하는 변경은 넘기고 이후 레코드를 변환한다. 데이터가 손실될 수 있다.
- `lenient`(기본)는 데이터가 사라지지 않게 바꿔 적용한다. `truncate.table`과 `drop.table`은 보내지 않는다.
- `ignore`는 변경을 버린다.

3.7.0 코드의 lenient는 컬럼을 지우지 않는다. 컬럼 추가는 nullable로 넣는다. 삭제는 옛 컬럼을 nullable로 바꿔 남긴다. 이름 변경은 새 이름의 컬럼을 하나 더 만든다. 예를 들어 원천에서 `paid`를 지우면 Iceberg의 `paid`는 nullable로 남는다. `status`를 `state`로 바꾸면 `state` 컬럼이 새로 생기고 `status`도 남는다.

타입 변경은 그대로 sink로 넘어간다. Iceberg sink는 이를 `updateColumn`으로 적용하는데, Iceberg가 허용하는 승격은 int에서 long처럼 넓히는 방향뿐이다([Iceberg 스키마 진화 글](/posts/iceberg-schema-and-partition-evolution/)). 정수에서 문자열 같은 변경은 여기서 실패한다. evolve와 lenient는 이 실패를 넘기지 않아 잡이 멈춘다. try_evolve가 넘기는 것도 sink가 지원하지 않는다고 밝힌 이벤트뿐이라, Iceberg sink에서는 같은 결과다(코드에서 읽은 추론이다).

컬럼 삭제를 아예 막으려면 sink 블록에 `exclude.schema.changes: [drop.column]`을 둔다.

## Kafka를 거칠지, 잡 하나로 끝낼지

Kafka를 사이에 둘지는 같은 변경을 누가 몇 군데서 읽느냐, 그리고 어느 쪽이 따로 멈출 수 있어야 하느냐로 갈린다.

Kafka를 두는 구성은 같은 변경을 여러 곳이 읽거나, source와 sink가 따로 죽고 따로 살아나야 할 때 맞는다. Debezium과 Kafka Connect 구성이라면 sink 태스크가 죽어 lag가 쌓이는 동안에도 source는 토픽에 계속 쓴다. 테이블 하나는 signal로 다시 받을 수 있다.

그 대가로 토픽, Schema Registry subject, 컨슈머 그룹을 테이블마다 관리해야 한다. Schema Registry는 Kafka 메시지의 스키마를 버전별로 보관하고 호환성을 검사하는 서버이고, subject는 그 안의 스키마 이름 단위다. 테이블을 처음부터 다시 받을 때는 이 셋과 Iceberg 테이블을 함께 정리해야 한다.

Flink CDC는 레이크가 유일한 소비자이고 큰 테이블의 초기 적재가 병목일 때 맞는다. 잡 하나에서 병렬 스냅샷, 라우팅, 스키마 변경 규칙이 끝난다.

대신 Flink 클러스터와 체크포인트 저장소를 운영해야 한다. 잡이 오래 멈추면 Debezium source가 멈췄을 때와 똑같이 binlog purge(보존 기간이 지난 binlog 파일 삭제) 위험이 생긴다. Iceberg sink가 at-least-once라서 같은 키를 두 번 받을 수 있다는 전제도 그대로이고, 그걸 흡수하는 것은 PK upsert다.

## 참고 자료

- [Flink CDC 3.7 MySQL CDC Connector (incremental snapshot, chunk splitting, server-id, startup modes, tables without primary keys)](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/connectors/flink-sources/mysql-cdc/)
- [Flink CDC 3.7 MySQL Pipeline Connector (treat-tinyint1-as-boolean.enabled, scan.newly-added-table.enabled)](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/connectors/pipeline-connectors/mysql/)
- [Flink CDC 3.7 Iceberg Pipeline Connector](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/connectors/pipeline-connectors/iceberg/)
- Flink CDC 3.7 core concepts: [Data Pipeline](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/core-concept/data-pipeline/), [Schema Evolution](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/core-concept/schema-evolution/), [Route](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/core-concept/route/), [Transform](https://nightlies.apache.org/flink/flink-cdc-docs-stable/docs/core-concept/transform/)
- [BinlogSplitReader.java (release-3.7.0)](https://github.com/apache/flink-cdc/blob/release-3.7.0/flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java), [MySqlHybridSplitAssigner.java](https://github.com/apache/flink-cdc/blob/release-3.7.0/flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java). [SchemaDerivator.java](https://github.com/apache/flink-cdc/blob/release-3.7.0/flink-cdc-runtime/src/main/java/org/apache/flink/cdc/runtime/operators/schema/common/SchemaDerivator.java)
- [DBLog: A Watermark Based Change-Data-Capture Framework (arXiv 2010.12597)](https://arxiv.org/abs/2010.12597)
- [Debezium MySQL connector (snapshot.mode, incremental snapshots)](https://debezium.io/documentation/reference/stable/connectors/mysql.html)

## English summary

Flink CDC's MySQL source runs Debezium's binlog reader inside Flink tasks and adds its own incremental snapshot framework. Several readers split a table into primary key chunks, record the binlog position before and after each chunk query, and upsert the changes between those two positions into the chunk, so no lock and no writes to the source are needed. After all chunks finish, one binlog reader starts from the earliest high watermark and skips events its chunk already covered, which means the binlog must survive the whole snapshot. The alternative is Debezium on Kafka Connect with signal-based snapshots per table. Kafka costs topics and schema subjects to manage, but it lets the source keep writing while a sink task is down and lets one table be re-snapshotted without stopping anything, while Flink CDC gives a faster parallel first load in a single job that fails as one unit.
