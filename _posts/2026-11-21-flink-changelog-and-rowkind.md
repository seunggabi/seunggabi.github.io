---
title: "Flink SQL의 UPDATE는 왜 두 줄로 나올까"
date: 2026-11-21 03:42:00 +0900
categories: [Streaming, Flink]
tags: [flink, cdc, debezium, kafka, iceberg, concept]
description: "Debezium 토픽을 Flink SQL로 읽을 때 행마다 붙는 변경 종류 RowKind와, append 또는 upsert sink가 그것을 받는 방식의 차이를 설명한다."
---

Debezium(원천 DB의 변경을 이벤트로 뽑아 Kafka에 넣는 CDC 도구) 토픽을 Flink SQL로 읽어 상태별 주문 수를 센다고 하자. 주문 하나가 `PAID`에서 `SHIPPED`로 바뀌면 결과가 네 줄 나온다. `PAID` 개수를 고치는 두 줄과 `SHIPPED` 개수를 고치는 두 줄이다.

이 결과를 append만 받는 sink에 쓰려고 하면 Flink SQL planner가 거절한다. 네 줄을 그대로 쌓는 곳에 옮기면 상태마다 옛 숫자까지 남는다. 키로 덮어쓰는 sink에 쓰면 상태마다 마지막 숫자만 남는다. 어느 쪽이 맞는지는 Flink가 행마다 붙이는 변경 종류와 sink가 그걸 받는 방식에 달려 있다.

[CDC 개념 글](/posts/change-data-capture/)에서 본 Debezium 이벤트도 Flink 안에서는 이 변경 종류가 붙은 행이 된다.

버전은 Flink 2.3, Iceberg 1.12 기준이다.

## 테이블은 변경 로그로 흐른다

Flink SQL에서 스트림 위의 테이블은 계속 바뀌는 동적 테이블이다. 그 위의 쿼리는 끝나지 않고, 입력이 바뀔 때마다 결과 테이블을 고친다. 고친 내용은 changelog(행의 추가, 수정, 삭제를 일어난 순서대로 흘려보내는 변경 기록 스트림)로 나간다. 변경은 행 단위로 네 가지이고, 행마다 붙는 이 표시가 `RowKind`다.

| RowKind | 표기 | 뜻 |
|---|---|---|
| `INSERT` | `+I` | 새 행 |
| `UPDATE_BEFORE` | `-U` | 바뀌기 전 행. 앞서 낸 결과를 되돌린다 |
| `UPDATE_AFTER` | `+U` | 바뀐 뒤 행 |
| `DELETE` | `-D` | 행 삭제 |

소스, 연산자, sink는 자기가 내거나 받을 수 있는 RowKind 조합을 changelog mode로 선언한다. 동적 테이블을 스트림으로 내보내는 방식은 세 가지다.

| 스트림 | 담는 변경 | UPDATE 하나가 | 받는 쪽에 필요한 것 |
|---|---|---|---|
| append-only | `+I` | 생기지 않는다 | 없음 |
| retract | `+I`, `-U`, `+U`, `-D` | 메시지 두 개 | 없음. 행 전체를 맞춰 되돌린다 |
| upsert | `+I`, `+U`, `-D` | 메시지 하나 | 유일 키. 그 키의 이전 값을 덮어쓴다 |

`Bob`의 개수가 1에서 2로 바뀐다고 해 보자. retract 스트림은 `-U Bob 1`과 `+U Bob 2` 두 줄을 보낸다. 받는 쪽은 `Bob 1`과 똑같은 행을 찾아 지우고 새 행을 넣으면 된다. upsert 스트림은 `+U Bob 2` 한 줄만 보낸다. 받는 쪽은 `name`이 키라는 걸 알아야 `Bob` 행을 덮어쓸 수 있다.

정리하면 upsert는 `-U`가 없어 메시지가 적다. 대신 받는 쪽이 키를 알아야 한다. retract는 키 없이도 맞출 수 있지만 바뀔 때마다 이전 행을 통째로 다시 보낸다.

## 집계는 앞서 낸 결과를 되돌린다

SQL Client만 있으면 외부 커넥터 없이 바로 볼 수 있다. 아래 쿼리 1)은 이름 네 개(`Bob`이 두 번)를 이름별로 센다. 2)는 1)의 결과를 다시 받아 "개수가 같은 이름이 몇 개인지"를 센다. 집계 위에 집계를 얹어서 되돌리기가 어떻게 번지는지 보려는 것이다.

```sql
-- Flink 2.3 SQL Client (./bin/sql-client.sh)
SET 'execution.runtime-mode' = 'streaming';
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'parallelism.default' = '1';

-- 1) 이름별 개수
SELECT name, COUNT(*) AS cnt
FROM (VALUES ('Bob'), ('Alice'), ('Greg'), ('Bob')) AS t(name)
GROUP BY name;

-- 2) 1)의 결과를 개수별로 다시 센다
SELECT cnt, COUNT(*) AS names
FROM (
  SELECT name, COUNT(*) AS cnt
  FROM (VALUES ('Bob'), ('Alice'), ('Greg'), ('Bob')) AS t(name)
  GROUP BY name
)
GROUP BY cnt;
```

```text
1)  op  name   cnt        2)  op  cnt  names
    +I  Bob    1              +I  1    1
    +I  Alice  1              -U  1    1
    +I  Greg   1              +U  1    2
    -U  Bob    1              -U  1    2
    +U  Bob    2              +U  1    3
                              -U  1    3
                              +U  1    2
                              +I  2    1
```

2)의 앞 여섯 줄은 `Bob`, `Alice`, `Greg`가 차례로 `cnt=1` 그룹에 들어오며 1, 2, 3으로 고쳐지는 과정이다. 매번 앞서 낸 값을 `-U`로 지우고 새 값을 `+U`로 낸다.

두 번째 `Bob`이 오면 1)은 이미 내보낸 `Bob 1`을 `-U`로 되돌리고 `+U Bob 2`를 낸다. 2)는 그 `-U`를 받아 `cnt=1` 그룹에서 하나를 빼고(3에서 2로), `+U`를 받아 `cnt=2` 그룹을 새로 만든다. `cnt=1`이 3이던 순간은 마지막 결과에 없는 중간값이다. 변경 종류를 무시하고 모든 줄을 쌓는 곳에는 이 여덟 줄이 다 남는다. 병렬도를 높이면 키가 다른 행끼리의 순서는 바뀔 수 있지만 마지막 상태는 같다.

왜 업데이트가 생길까. `GROUP BY` 결과는 그룹 키마다 하나뿐이라, 같은 키에 새 행이 오면 앞서 낸 값을 고쳐야 한다. 반대로 1시간 텀블링 윈도 집계는 윈도가 닫힐 때 행을 한 번 내고 끝나서 append-only다. 업데이트를 만드는 쿼리는 이미 내보낸 결과를 고칠 수 있도록 상태(연산자가 레코드 사이에 기억해 두는 값)를 들고 있어야 한다. 그 상태는 그룹 키 수만큼 자란다.

## Debezium과 Canal 메시지가 RowKind가 되는 자리

`debezium-json` 포맷은 `op` 필드를 보고 메시지 하나를 행 한두 개로 바꾼다.

| Debezium `op` | 나오는 행 |
|---|---|
| `c` (insert), `r` (스냅샷 읽기) | `after`로 `+I` |
| `u` | `before`로 `-U`, `after`로 `+U` |
| `d` | `before`로 `-D` |
| tombstone (값이 null) | 건너뛴다 |

`u`와 `d`는 `before`가 있어야 한다. `-U`와 `-D`는 앞서 낸 행 전체를 되돌리는 표시라서, 바뀌기 전 행이 통째로 있어야 만들 수 있다.

PostgreSQL에서는 여기서 걸린다. `REPLICA IDENTITY`(UPDATE와 DELETE 이벤트에 바뀌기 전 값을 어느 컬럼까지 실을지 정하는 테이블 설정)의 기본값 `DEFAULT`는 바뀌기 전 값으로 PK 컬럼만 남긴다. 그래서 `before`에 바뀌기 전 행 전체가 오지 않고, Flink SQL이 해석하지 못한다. 모든 컬럼을 남기는 `FULL`로 바꿔야 한다.

`canal-json`은 모양이 다르다. 메시지 하나의 `data` 배열에 행이 여럿 들어 있고, UPDATE의 `old`에는 바뀐 컬럼만 있다. Flink는 `old`에 없는 컬럼을 바뀐 뒤 값으로 채워 `-U`를 만든다. 예를 들어 `data`가 `id=1, status=SHIPPED, amount=100`이고 `old`가 `status=PAID`면, `-U`는 `1, PAID, 100`, `+U`는 `1, SHIPPED, 100`이 된다. 바뀌지 않은 `amount`는 앞뒤가 같으니 바뀐 뒤 값으로 채워도 맞다. DDL인 `CREATE` 메시지는 건너뛴다.

CDC 개념 글에 적었듯 Debezium은 at-least-once(잃지는 않지만 두 번 나갈 수 있음)라서 장애 뒤 같은 이벤트가 다시 온다. 중복된 `+I`는 집계를 두 번 올리고, 결과가 틀리거나 예외가 날 수 있다. 그래서 중복이 올 수 있으면 소스에 기본 키를 두고 중복 처리를 켠다. 아래 DDL은 `id`를 기본 키로 선언하고, 마지막 `SET` 한 줄이 중복 처리를 켠다.

```sql
-- Flink SQL, Kafka 커넥터 5.0(Flink 2.2용 빌드) 옵션 기준
CREATE TABLE orders_cdc (
  id BIGINT,
  customer_id BIGINT,
  status STRING,
  amount DECIMAL(10, 2),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'shop.orders',
  'properties.bootstrap.servers' = 'localhost:9092',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'debezium-json'
);

SET 'table.exec.source.cdc-events-duplicate' = 'true';
```

이 설정을 켜면 planner(SQL을 실제 연산자 그래프로 바꾸는 Flink 구성 요소)가 소스 뒤에 기본 키로 묶은 상태 연산자를 넣는다. 이 연산자가 변경 로그를 정규화한다. 키마다 마지막 행을 들고 있다가, 이미 있는 키로 `+I`가 다시 오면 새 insert가 아니라 업데이트로 바꿔 낸다. 그래서 뒤의 집계가 같은 행을 두 번 더하지 않는다.

CDC 개념 글의 `MERGE`는 offset을 비교해 키마다 최신 이벤트를 골랐다. 이 연산자는 offset을 보지 않고 키마다 마지막으로 받은 행을 기준으로 삼는다. Debezium 키가 PK라 같은 행의 이벤트가 한 파티션에 순서대로 있다는 점에 기댄다.

Kafka 커넥터는 append-only 포맷 테이블에 기본 키를 두면 거절한다. `debezium-json`처럼 변경을 담는 포맷에서만 허용한다.

## upsert-kafka 소스 뒤에 붙는 ChangelogNormalize

`upsert-kafka`는 토픽을 키별 최신 값의 흐름으로 본다. 소스로 읽을 때 값이 있으면 그 키의 insert나 update다. 값이 null인 메시지, 곧 tombstone(삭제했다는 표시만 담은 메시지)이면 delete다.

sink로 쓸 때는 반대로 간다. `+I`와 `+U`를 값으로, `-D`를 tombstone으로 쓰고, 기본 키로 파티션을 고른다. DDL에 `PRIMARY KEY ... NOT ENFORCED`가 있어야 한다. 기본 `at-least-once`라 중복이 써질 수 있다. 그래도 읽는 쪽은 키마다 마지막 값을 쓰니 결과는 같다.

문제는 이 소스를 집계에 넣을 때다. 이 소스가 내는 변경 로그에는 `-U`가 없고, tombstone에서 나온 `-D`에는 키만 있다. 뒤의 집계가 그룹 값을 되돌리려면 바뀌기 전 행 전체가 필요하다. 예를 들어 상태별 주문 수를 세는데 `+U id=1 SHIPPED`만 오면, 집계는 어느 상태 개수를 하나 빼야 할지 모른다.

그래서 planner는 소스 뒤에 `ChangelogNormalize`를 넣는다. 이 연산자는 기본 키로 shuffle한 뒤 키마다 마지막 행 전체를 상태로 든다. `+U`가 오면 들고 있던 행으로 `-U`를 만든다. 앞의 예라면 들고 있던 `id=1 PAID`로 `-U`를 만들어 `PAID` 개수를 뺄 수 있게 한다. tombstone이 오면 들고 있던 행으로 `-D`를 낸다. 지워지지 않은 모든 키의 행 전체가 상태에 남으니, 상태 크기가 원천 테이블 크기를 따라간다.

뒤쪽이 `+U`만 있으면 되는 경우도 있다. 예를 들어 같은 키의 upsert sink로 거의 그대로 넘길 때다. 그때는 `-U`를 만들 필요가 없으니 이 연산자를 빼도 된다. 2.3 planner 코드에는 그렇게 빼는 경로가 있다(FLINK-37475). 다만 소스 쪽 필터가 이 연산자로 들어왔거나, 메타데이터 컬럼을 읽거나, `cdc-events-duplicate`를 켰으면 남는다.

sink에서도 기본 키가 동작을 가른다. JDBC sink는 기본 키가 있으면 upsert(키가 있으면 고치고 없으면 넣는 쓰기)로 쓴다. MySQL은 `INSERT .. ON DUPLICATE KEY UPDATE`, PostgreSQL은 `INSERT .. ON CONFLICT .. DO UPDATE`다. 기본 키가 없으면 append 모드라 UPDATE와 DELETE를 받지 못한다.

쿼리에서 나온 업데이트 키와 sink 기본 키가 어긋나면 문제가 하나 더 생긴다. 같은 sink 키의 변경이 서로 다른 병렬 경로에서 와서 순서가 섞일 수 있다. 예를 들어 한 경로의 `+I`가 먼저 쓰이고, 그보다 먼저 났어야 할 다른 경로의 `-D`가 늦게 오면, sink는 방금 쓴 새 값을 지운다. 그래서 Flink는 sink 앞에 상태 연산자를 하나 더 붙인다. 이 연산자는 sink 기본 키마다 받은 행을 들고 있다가, 순서가 섞여도 그 키의 맞는 마지막 값만 sink로 보낸다. 이 동작을 정하는 설정이 `table.exec.sink.upsert-materialize`(기본 `AUTO`)다.

upsert 토픽은 키마다 지금 값만 남는다. [SCD 글](/posts/dimensional-modeling-scd/)에서 CDC upsert 테이블을 원천 키 기준의 Type 1로 본 것과 같은 모양이다. 이력이 필요하면 `-U`와 `+U` 쌍이나 원본 변경 이벤트를 따로 남겨야 한다.

## 상태 TTL을 걸면 결과가 틀릴 수 있다

집계와 `ChangelogNormalize`의 상태는 키가 늘수록 자란다. 이를 묶는 장치가 상태 TTL(일정 시간 갱신되지 않은 상태를 지우는 만료 시간)이다. 설정은 `table.exec.state.ttl`이고, 기본값은 0이라 상태를 지우지 않는다.

TTL을 주면 그 시간 동안 갱신되지 않은 키의 상태가 지워진다. 그 뒤에 그 키의 변경이 오면 결과가 어긋난다. 되돌릴 이전 값을 이미 잊었기 때문이다. 2.3 런타임 코드에서 읽은 동작은 이렇다.

| 연산자 | 상태가 지워진 키에 온 변경 | 결과 |
|---|---|---|
| 그룹 집계 | `-U`, `-D` | 버린다. sink에는 되돌리지 못한 값이 남는다 |
| 그룹 집계 | `+I`, `+U` | 누산기를 새로 만들고 `+I`를 낸다. 개수를 처음부터 다시 센다 |
| `ChangelogNormalize` | `+U` | 이전 행이 없어 `-U` 없이 `+I`로 낸다 |
| `ChangelogNormalize` | delete | 지울 행이 없다고 보고 아무것도 내지 않는다 |

고객별 주문 수에 TTL 하루를 걸었다고 하자. 하루 넘게 주문이 없던 고객의 예전 주문이 취소되면, 그 `-D`는 버려지고 sink에는 취소 전 개수가 남는다. TTL은 상태 크기를 묶는 대신 결과의 결정성(같은 입력이면 언제 돌려도 같은 결과가 나오는 성질)을 내준다. 조인과 그룹 집계는 `STATE_TTL` 힌트로 연산자별 TTL을 줄 수 있다.

TTL이 처리 시간으로 재지고 TTL 설정이 체크포인트에 저장되지 않는 점은 [Flink 상태와 체크포인트 글](/posts/flink-state-and-checkpoints/)에 있다.

## RowKind가 Iceberg 파일이 되는 방식

Iceberg 데이터 파일은 한 번 쓰면 고치지 않는다. 그래서 행을 지우거나 바꾸려면 "이 행은 지워졌다"고 적은 delete 파일을 따로 쓴다. Iceberg Flink sink는 v2 이상 테이블에 기본 키(identifier 필드, Iceberg 테이블이 행을 구분하는 키로 지정한 컬럼)가 있을 때 변경을 이런 delete 파일로 바꾼다.

upsert를 끄면 `-U`와 `-D`를 그 행의 삭제로, `+I`와 `+U`를 새 행으로 쓴다. upsert를 켜면 `-U`는 무시한다. 대신 `+I`와 `+U`마다 그 키의 삭제를 먼저 쓴 뒤 새 행을 쓴다.

삭제는 두 종류로 적힌다. position delete는 데이터 파일 경로와 그 안의 행 번호로 지울 행을 적는다. equality delete는 `id = 3`처럼 컬럼 값으로 지울 행을 적는다. 같은 체크포인트 안에서 그 writer(파일을 쓰는 sink 태스크)가 직접 쓴 행이면 위치를 알고 있으니 position delete가 된다. 아니면 equality delete가 된다.

upsert 모드는 `-U`가 없는 upsert 스트림도 받고, 같은 키의 `+I`가 두 번 와도 살아 있는 행은 하나다. 그 대가로 처음 보는 키의 insert에도 equality delete가 하나씩 붙는다. 그 delete가 읽기 비용으로 넘어가는 과정은 [Iceberg 행 단위 변경 글](/posts/iceberg-row-level-deletes/)에 있다. 기본 키가 없는 테이블은 insert 전용 writer가 맡아서, 들어온 `-U`와 `-D`도 일반 행으로 써진다(sink 코드를 읽고 추정한 동작이다).

## 참고 자료

- [Flink 2.3 Dynamic Tables](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/sql-table-concepts/dynamic_tables/)
- [Flink 2.3 Debezium Format](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/formats/debezium/)
- [Flink 2.3 Upsert Kafka SQL Connector](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/upsert-kafka/)
- [Flink 2.3 Configuration (table.exec.state.ttl, cdc-events-duplicate, upsert-materialize)](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/config/)
- [Flink 2.3 Hints (STATE_TTL)](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/reference/queries/hints/)
- [Flink release-2.3 소스: RowKind, DeduplicateFunctionHelper, GroupAggHelper, ChangelogNormalizeRequirementResolver](https://github.com/apache/flink/tree/release-2.3/flink-table)
- [flink-connector-kafka KafkaDynamicTableFactory (기본 키 검사)](https://github.com/apache/flink-connector-kafka/blob/main/flink-connector-kafka/src/main/java/org/apache/flink/streaming/connectors/kafka/table/KafkaDynamicTableFactory.java)
- [Iceberg Flink Writes (UPSERT)](https://iceberg.apache.org/docs/latest/flink-writes/)
- [Iceberg flink/v2.3 BaseDeltaTaskWriter](https://github.com/apache/iceberg/blob/main/flink/v2.3/flink/src/main/java/org/apache/iceberg/flink/sink/BaseDeltaTaskWriter.java)

## English summary

Flink SQL treats a stream as a dynamic table and sends every change as a row tagged with a RowKind: +I, -U, +U or -D. An aggregation retracts its old result before emitting the new one, while an upsert stream drops -U and relies on a key at the sink. Debezium formats turn source events into these rows, and an upsert-kafka source needs a stateful ChangelogNormalize step to rebuild -U and full deletes. The Iceberg upsert writer makes duplicates harmless, but it pays one equality delete per insert that compaction must later absorb. A state TTL bounds memory in the same way, at the cost of results that can drift.
