---
title: "변경 로그를 키마다 다시 적용하는 CDC 이해하기"
date: 2026-11-20 06:00:00 +0900
categories: [Ingestion & CDC, Debezium]
tags: [cdc, debezium, mysql, postgresql, kafka, iceberg, concept]
description: "updated_at 기반 쿼리 배치가 놓치는 삭제와 중간 변경을, Debezium 같은 로그 기반 CDC가 변경 로그를 읽어 해결하는 원리를 정리한다."
mermaid: true
---

`WHERE updated_at > :last_run`으로 한 시간마다 원천 테이블을 읽어 오는 배치가 있다. 원천에서 지운 주문이 레이크 테이블에는 계속 남아 있고, 한 시간 안에 두 번 바뀐 주문은 마지막 값만 있다. 쿼리로는 지금 상태만 보이기 때문이다.

CDC(Change Data Capture)는 원천 DB에서 일어난 변경을 하나하나 잡아 다른 저장소로 옮기는 방식이다. 이 글에서는 MySQL binlog(MySQL이 커밋된 변경을 커밋 순서대로 적어 두는 로그)를 Debezium으로 읽는 파이프라인을 예로 든다. Debezium은 DB의 변경 로그를 읽어 Kafka 이벤트로 바꾸는 오픈소스 커넥터다. 이벤트는 Kafka를 거쳐 Iceberg 테이블에 들어간다.

버전은 Debezium 3.7, MySQL 8.4, PostgreSQL 19, Kafka 4.4, Iceberg 1.12 기준이다.

## 쿼리 기반 CDC는 폴링 사이의 일을 모른다

쿼리 기반 CDC는 마지막으로 읽은 시각이나 ID를 기억해 두고 그 뒤의 행만 다시 읽는다. 테이블에 `updated_at` 같은 컬럼이 있어야 하고, 폴링 간격이 짧을수록 원천 DB에 쿼리 부하가 붙는다.

| 놓치는 것 | 이유 |
|---|---|
| 하드 삭제 | 지운 행은 쿼리 결과에 나오지 않는다 |
| 폴링 사이의 중간 상태 | 두 번 바뀐 행은 마지막 값만, 넣었다 지운 행은 아예 안 보인다 |
| 커밋이 늦은 행 | `updated_at`은 문장이 실행된 시각이고, 다른 세션에 보이는 시점은 커밋 뒤다. 그 사이 폴링이 그 시각을 지나가면 다음 폴링 조건에도 안 걸린다 |
| 시계가 다른 쓰기 | 애플리케이션 서버가 시각을 채우면 서버 간 시계 차이만큼 경계 근처 행이 빠질 수 있다 |
| 바뀌기 전 값 | 지금 행 하나만 읽으니 무엇에서 무엇으로 바뀌었는지 모른다 |

경계 문제는 조건을 `updated_at > :last_run - 겹침 구간`으로 넓히고 중복을 키로 지워서 줄인다. 지난번 실행이 9:00이고 겹침을 5분으로 두면 8:55 이후를 읽고, 두 번 읽힌 행은 키로 하나만 남긴다.

삭제와 중간 상태는 이 방식으로 되살릴 수 없다. 원천에 soft delete 컬럼(행을 지우는 대신 지웠다는 표시만 남기는 컬럼)을 두는 수밖에 없다.

## 로그 기반 CDC는 DB가 복제용으로 남기는 로그를 읽는다

로그 기반 CDC는 DB가 복제를 위해 이미 남기고 있는 변경 로그를 읽는다. MySQL에서는 binlog다. PostgreSQL에서는 WAL(Write-Ahead Log, 데이터 파일을 바꾸기 전에 변경을 먼저 적는 로그)을 읽는데, logical decoding이라는 기능이 WAL을 행 단위 변경 이벤트로 풀어 준다. 커밋된 변경이 커밋 순서대로 나오고, 삭제도 하나의 이벤트다.

아래 표의 PostgreSQL 용어 두 개는 먼저 풀어 둔다. `REPLICA IDENTITY`는 UPDATE와 DELETE 이벤트에 바뀌기 전 값을 어느 컬럼까지 실을지 정하는 테이블 설정이다. replication slot은 PostgreSQL이 구독자마다 어디까지 읽어 갔는지 기억해 두는 표시이고, 이 표시 뒤의 WAL은 지우지 않는다.

| | MySQL binlog | PostgreSQL logical decoding |
|---|---|---|
| 원천 설정 | `binlog_format=ROW`, `binlog_row_image=FULL` | `wal_level=logical`, 출력 플러그인 `pgoutput` |
| 바뀌기 전 값 | `FULL`이면 모든 컬럼 | 기본 `REPLICA IDENTITY`면 PK 컬럼만, `FULL`이면 모든 컬럼 |
| DDL | row 형식이어도 `CREATE TABLE`, `ALTER TABLE`은 문장으로 남는다 | logical decoding이 DDL을 내보내지 않는다 |
| 커넥터가 멈추면 | `binlog_expire_logs_seconds`(기본 30일)가 지나면 로그가 지워진다 | replication slot이 필요한 WAL을 지우지 못하게 잡고 있어 디스크가 찬다 |

커넥터가 멈췄을 때 생기는 문제가 서로 반대다. MySQL은 원천이 자기 로그를 지우고, 커넥터는 다시 붙을 때 읽던 파일을 못 찾는다. Debezium source 커넥터가 멈춘 사이 binlog 파일이 purge(보존 기간이 지나 삭제)되면, 다시 붙을 때 MySQL 에러 1236이 난다. `snapshot.mode=when_needed`라면 이때 스냅샷부터 다시 받는다.

PostgreSQL은 반대로 slot이 WAL을 계속 붙잡아서 원천 DB의 디스크가 위험해진다. 감시하는 테이블에 변경이 드물면 커넥터가 확인해 줄 새 위치가 생기지 않아 slot이 제자리에 머문다. 그동안 다른 테이블의 쓰기로 WAL은 계속 쌓인다. 이때는 `heartbeat.interval.ms`를 줘서 커넥터가 주기적으로 slot 위치를 앞으로 밀게 한다.

TOAST는 PostgreSQL이 큰 값을 행 밖의 별도 저장소에 두는 방식이다. `REPLICA IDENTITY DEFAULT`에서는 바뀌지 않은 TOAST 컬럼 값이 UPDATE 이벤트에 실리지 않는다. Debezium은 그 자리에 `unavailable.value.placeholder`로 정한 자리표시 값을 넣는다. sink(이벤트를 받아 대상 저장소에 쓰는 쪽)가 이 값을 그대로 덮어쓰면, 원래 있던 긴 값이 자리표시 값으로 바뀌어 컬럼을 망친다.

## 스냅샷에서 스트림으로 넘어가는 자리

로그는 보존 기간만큼만 남는다. 테이블 전체를 가지려면 한 번은 테이블의 현재 행을 모두 읽어야 한다. 이 읽기를 스냅샷이라고 부른다. 문제는 스냅샷과 로그 스트림이 겹치는 지점이다. 같은 행의 옛 값이 새 값을 덮지 않아야 한다.

`snapshot.mode=initial`은 커넥터가 처음 뜰 때 대상 테이블을 모두 읽는다. 다 읽은 뒤에 미리 기록해 둔 로그 위치부터 스트리밍한다. 큰 테이블이면 스냅샷이 끝날 때까지 스트리밍이 시작되지 않는다.

incremental snapshot은 스트리밍을 멈추지 않고 테이블을 청크(기본 키 범위로 잘라 한 번에 읽는 조각) 단위로 읽는다. Debezium의 청크는 PK 순서로 1024행(기본)씩이다. 청크를 읽는 동안에는 윈도를 열어 둔다. 윈도는 청크를 읽는 동안 들어온 로그 이벤트를 따로 지켜보는 구간이다. 그 사이 들어온 스트림 이벤트와 PK가 겹치는 청크 행은 버린다.

윈도를 열고 닫는 자리는 로그 안에 표시해 둬야 한다. 이 표시를 워터마크라고 부른다. 여기서 워터마크는 청크를 읽기 전과 뒤의 로그 위치를 표시해 두는 기준점이라는 뜻이다. 스트림 처리에서 이벤트 시간이 어디까지 왔는지 나타내는 워터마크와는 다르다. Debezium은 기본으로 signal 테이블에 행을 써서 이 표시를 로그에 남긴다. signal 테이블은 커넥터에 명령을 전하려고 원천 DB에 만들어 두는 작은 테이블이다.

```mermaid
sequenceDiagram
  participant T as 원천 테이블
  participant D as Debezium
  participant K as Kafka 토픽
  D->>D: 윈도 열기
  D->>T: PK 순서로 청크 SELECT
  Note over D: 청크 행은 READ 이벤트로 버퍼에 둔다
  T-->>D: 윈도 동안 id=7 UPDATE가 로그로 들어옴
  D->>K: id=7 UPDATE를 바로 보낸다
  Note over D: 버퍼의 id=7 READ는 버린다
  D->>D: 윈도 닫기
  D->>K: 남은 READ 이벤트를 보낸다 (op=r)
```

그림에서 id=7은 청크 SELECT와 같은 시기에 UPDATE됐다. 스트림 이벤트가 청크를 읽은 시점보다 새 값이니 버퍼 쪽을 버린다.

윈도 밖에서 바뀐 키는 두 경우 중 하나다. 윈도가 닫힌 뒤에 바뀌었다면 청크 행이 먼저 나가고 변경이 뒤따른다. 윈도가 열리기 전에 바뀌었다면 청크 SELECT가 이미 그 변경을 보고 읽는다. 그래서 키 하나만 놓고 보면 이벤트 순서가 원천의 변경 순서와 어긋나지 않는다(알고리즘에서 따라 나오는 추론이다).

MySQL에서는 signal 테이블에 쓰지 않는 read-only 방식도 있다. GTID(MySQL이 트랜잭션마다 붙이는, 복제 구성 전체에서 고유한 ID)를 켜 두면, 청크 앞뒤에 실행된 GTID 집합을 조회해 그것을 워터마크로 쓴다.

예를 들어 source 커넥터를 `snapshot.mode=no_data`로 두면 기존 행은 받지 않고 현재 binlog 위치부터 새 변경만 스트리밍한다. 기존 행은 나중에 signal 테이블에 명령을 써서 테이블별로 incremental snapshot을 걸어 받을 수 있다.

## 키가 같은 파티션에 모여야 순서가 남는다

Debezium 이벤트의 Kafka 키는 그 행의 PK다. PK가 없으면 유니크 키를 쓰고, `message.key.columns`로 바꿀 수 있다. 키가 PK이니 같은 행의 변경은 같은 파티션에 순서대로 쌓인다.

Kafka가 보장하는 순서는 파티션 안의 순서뿐이다. 행 하나의 상태를 맞추는 데는 키별 순서면 된다. 하지만 여러 테이블에 걸친 트랜잭션의 순서는 이것만으로 지켜지지 않는다.

[Kafka 파티션 글](/posts/kafka-partitions-and-lag/)에 적었듯 파티션 수를 늘리면 해시 나머지가 바뀐다. 키의 해시가 9라면 파티션 3개일 때는 0번(9 % 3)으로 가다가, 6개로 늘리면 3번(9 % 6)으로 간다. 그러면 offset(파티션 안에서 레코드에 붙는 순번)으로 키의 최신 이벤트를 고르는 로직이 깨진다. offset은 파티션 안에서만 비교할 수 있기 때문이다.

## 삭제는 이벤트 두 개로 온다

행을 지우면 Debezium은 `op=d`인 삭제 이벤트를 보낸다. 이어서 같은 키에 값이 `null`인 레코드를 하나 더 보내는데, 이것이 tombstone(이 키가 지워졌다는 표시)이다(`tombstones.on.delete` 기본값 `true`). 삭제 이벤트에는 `before`에 지운 행이 있다. tombstone은 Kafka 로그 컴팩션을 위한 것이다. 로그 컴팩션은 키마다 마지막 값만 남기고 옛 레코드를 지우는 Kafka의 정리 방식이다.

컴팩션된 토픽은 키마다 적어도 마지막 값 하나를 남기고, 값이 `null`인 레코드는 그 키의 삭제 표시로 본다. 이 표시도 `delete.retention.ms`(기본 1일)가 지나면 지워진다.

컨슈머가 토픽을 처음부터 읽기 시작해 이 시간 안에 끝까지 따라잡으면 최종 상태와 삭제를 모두 본다. 더 오래 걸리면 삭제된 키는 아무 흔적 없이 사라져 있다. 예를 들어 처음부터 읽는 컨슈머가 이틀 걸려 그 위치에 닿으면, 하루 뒤 지워진 tombstone은 이미 없다. 이미 그 행을 들고 있는 sink라면 지우라는 신호를 받지 못한다.

레이크 테이블에 반영할 때 필요한 것은 tombstone보다 `op=d` 이벤트다. tombstone에는 키만 있고, 삭제 이벤트에는 원천 위치와 시각이 있다.

## 스키마 이력은 커넥터가 과거 이벤트를 해석하는 데 쓴다

MySQL 커넥터는 binlog row 이벤트를 해석할 때 자기가 들고 있는 테이블 구조를 쓴다. 그 구조는 DDL을 순서대로 다시 적용해 만든다. 커넥터는 binlog에 문장으로 남은 DDL을 스키마 이력 토픽에 쌓아 두고, 재시작하면 이를 다시 읽어 그 위치의 구조를 맞춘다. 토픽 이름은 `schema.history.internal.kafka.topic`으로 정한다.

이 토픽은 파티션을 나누면 안 된다. 파티션이 여럿이면 DDL을 쌓은 순서대로 다시 읽는다는 보장이 없다. 커넥터가 `schema isn't known to this connector` 에러를 낸다면 이 이력에 그 테이블 구조가 없는지부터 의심해 볼 만하다(추론이다).

원천의 DDL은 Kafka 쪽 스키마로도 이어진다. Schema Registry는 Kafka 메시지의 스키마를 버전별로 보관하고 호환성을 검사하는 서버다. 바뀐 컬럼 타입을 Schema Registry가 거절해 source 태스크가 멈춘 경우는 [Kafka Connect 글](/posts/kafka-connect-workers-tasks/)에서 컨버터 단계로 설명했다.

## 레이크하우스에 적용할 때 중복은 전제다

Debezium은 at-least-once(이벤트가 빠지지는 않지만 두 번 이상 갈 수 있는 보장)다. 커넥터가 비정상 종료되면 마지막으로 기록한 offset부터 다시 읽어, 직전에 보낸 이벤트를 또 보낸다. PostgreSQL의 slot도 크래시 뒤에는 이전 LSN(WAL 안의 위치를 나타내는 번호)으로 돌아가 최근 변경을 다시 보낼 수 있다. 스냅샷을 다시 돌려도 같은 키가 또 온다. 적용하는 쪽은 같은 이벤트를 두 번 받아도 결과가 같아야 한다.

Iceberg에 Spark SQL `MERGE INTO`로 적용한다면 모양은 이렇다. 한 배치 안에서 키마다 offset이 가장 큰 이벤트 하나만 남기고, 테이블에 있는 offset보다 새 이벤트만 반영한다.

```sql
-- 구조만 보여 주는 스케치
MERGE INTO lake.shop.orders t
USING (
  SELECT id, status, amount, op, src_offset
  FROM (
    SELECT *, row_number() OVER (PARTITION BY id ORDER BY src_offset DESC) AS rn
    FROM staged_changes
  ) x
  WHERE rn = 1
) s
ON t.id = s.id
WHEN MATCHED AND s.op = 'd' AND s.src_offset > t.src_offset THEN DELETE
WHEN MATCHED AND s.src_offset > t.src_offset THEN
  UPDATE SET t.status = s.status, t.amount = s.amount, t.src_offset = s.src_offset
WHEN NOT MATCHED AND s.op <> 'd' THEN
  INSERT (id, status, amount, src_offset) VALUES (s.id, s.status, s.amount, s.src_offset)
```

예를 들어 배치에 id=1 이벤트가 offset 10(UPDATE)과 12(DELETE) 두 개 있으면 12만 남는다. 테이블에 있는 id=1의 offset이 12보다 작으면 행을 지우고, 12 이상이면 이미 반영한 이벤트이니 건너뛴다.

`USING` 안의 중복 제거는 빼면 안 된다. Iceberg의 MERGE는 원천 행 여러 개가 대상 행 하나를 갱신하려 하면 에러를 낸다. `MATCHED` 절은 위에서부터 처음 맞는 것 하나만 적용된다.

이 모양에도 한계가 있다. 행을 실제로 지우면 그 키의 마지막 offset도 같이 사라진다. 그 뒤에 지우기 전의 insert 이벤트가 다시 들어오면 `NOT MATCHED`로 행이 되살아난다. 막으려면 삭제를 행으로 남기는 soft delete로 offset을 보존해야 한다. 그만큼 읽는 쪽이 삭제 표시를 걸러야 한다.

MERGE를 직접 짜지 않는 구성도 있다. 예를 들어 MySQL CDC를 Iceberg에 upsert로 적재하는 파이프라인이라면, upsert 모드의 Iceberg sink가 변경을 반영한다. 이 sink는 기존 파일을 고치지 않고 equality delete(지울 행을 키 값으로 적어 두고 읽을 때 걸러 내는 Iceberg 삭제 파일)를 쌓는다([Iceberg 행 단위 변경 글](/posts/iceberg-row-level-deletes/)).

그래도 스냅샷을 다시 돌리면 같은 PK가 다른 offset으로 들어와 여러 행이 남을 수 있다. 그러면 주기적인 Spark 잡이 키마다 offset이 가장 큰 행 하나를 남기고 테이블 전체를 덮어쓴다. 덮어쓸 때는 잡이 읽은 Iceberg 스냅샷(커밋마다 생기는 테이블의 한 시점 버전) ID로 충돌 검사를 건다. 그 사이 sink가 새로 커밋했다면 덮어쓰기가 실패해 새 데이터를 지우지 않는다.

적용 시점에는 sink에 맡기고 정합성은 뒤에서 일괄로 맞추는 구성이다. Debezium 키가 PK이고 파티션 수가 그대로라면 키마다 offset 최댓값이 곧 최신 변경이다(앞의 동작에서 나온 추론이다).

## 참고 자료

- [Debezium 3.7 MySQL connector (binlog 설정, 이벤트 키, tombstone, 스키마 이력 토픽, incremental snapshot)](https://debezium.io/documentation/reference/stable/connectors/mysql.html)
- [Debezium 3.7 PostgreSQL connector (wal_level, pgoutput, REPLICA IDENTITY, WAL 디스크 사용, TOAST)](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [MySQL 8.4 Binary Logging Options and Variables](https://dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html)
- [PostgreSQL: Logical Decoding Concepts](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [Apache Kafka 4.4 Design: Log Compaction](https://kafka.apache.org/44/design/design/)
- [Apache Kafka 4.4 Topic Configs (delete.retention.ms)](https://kafka.apache.org/44/configuration/topic-configs/)
- [Apache Iceberg Spark Writes (MERGE INTO)](https://iceberg.apache.org/docs/latest/spark-writes/)

## English summary

Query-based CDC polls a timestamp or ID column, so it cannot see hard deletes, changes between polls, or rows that commit after the poll has moved past their timestamp. Log-based CDC reads the MySQL binlog or the PostgreSQL WAL through logical decoding and gets every committed change, but MySQL can purge the log while the connector is down and PostgreSQL keeps WAL until the slot moves. Debezium's incremental snapshot reads a table in chunks while streaming and drops chunk rows that collide with streamed events, so per-key order holds, and the primary key as the Kafka key keeps each row's changes in one partition. In a MySQL to Iceberg pipeline, for example, the source can stream from the current binlog position, backfill tables with snapshot signals, and write through an upsert sink, while a separate Spark job keeps the latest offset per key. That design accepts duplicates at write time and fixes them in a batch, which keeps the sink simple at the cost of a periodic full rewrite.
