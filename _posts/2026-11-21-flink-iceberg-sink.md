---
title: "Flink가 Iceberg에 쓴 파일은 체크포인트가 끝나야 보인다"
date: 2026-11-21 03:50:00 +0900
categories: [Lakehouse & Storage, Iceberg]
tags: [iceberg, flink, checkpoint, upsert, kafka-connect, cdc, concept]
description: "Flink Iceberg sink에서 writer가 쓴 파일이 체크포인트 뒤 committer 커밋으로 테이블에 보이는 과정과 Kafka Connect sink와의 차이를 설명한다."
mermaid: true
---

Flink 잡은 레코드를 계속 처리하고 S3에는 Parquet 파일이 쌓이는데, Iceberg 테이블을 조회하면 방금 들어온 행이 없다.

Flink Iceberg sink의 writer가 쓴 파일은 체크포인트가 완료된 뒤 committer가 커밋해야 테이블 메타데이터에 들어간다. 그 전까지는 아무 스냅샷(커밋 하나가 끝난 시점에 테이블을 이루는 파일 목록 전체)도 가리키지 않는 파일일 뿐이다.

MySQL CDC를 Iceberg에 넣는 방법으로 Kafka Connect Iceberg sink가 있다. Flink sink는 같은 일을 Kafka 대신 체크포인트에 묶어서 한다. 커밋 시점, 키 처리, 복구 방식이 모두 그 차이에서 나온다.

버전은 Iceberg 1.12.0의 Flink 2.3 모듈 기준이다. 1.12.0은 Flink 1.20, 2.1, 2.2, 2.3용 모듈을 함께 낸다.

## writer는 파일을 쓰고, committer 하나가 체크포인트 뒤에 커밋한다

```mermaid
flowchart LR
  S["source"] --> D["분배<br/>none, hash, range"]
  D --> W1["writer 1"]
  D --> W2["writer N"]
  W1 -- "체크포인트 직전 flush<br/>파일 목록" --> C["committer<br/>병렬도 1"]
  W2 -- "파일 목록" --> C
  C -- "체크포인트 완료 알림 뒤 커밋" --> T[("Iceberg 테이블")]
```

writer는 여러 개가 병렬로 돌며 Parquet 파일을 쓴다. 커밋은 committer 하나가 맡는다. writer마다 따로 커밋하면 체크포인트 한 번에 스냅샷이 writer 수만큼 생기고, 커밋끼리 서로 부딪힌다. 그래서 committer는 병렬도 1로 고정돼 있고, 체크포인트 하나를 Iceberg 커밋 하나로 만든다.

한 체크포인트 동안 일어나는 일을 순서대로 적으면 이렇다.

1. Flink가 데이터 흐름 사이에 체크포인트 배리어(이 표시 앞까지의 처리를 이번 체크포인트에 담으라는 신호)를 흘려보낸다.
2. 배리어가 writer에 닿기 직전에 writer는 열린 파일을 닫고, 그 파일 목록을 committer로 보낸다. 이 시점의 훅이 `prepareSnapshotPreBarrier`다.
3. committer는 자기 상태를 저장할 때 받은 파일들로 manifest(데이터 파일이나 delete 파일의 목록. 파일마다 파티션 값과 컬럼 min/max 통계가 붙는다)를 쓴다. 그 manifest를 체크포인트 ID별로 상태에 넣는다.
4. 모든 연산자의 상태 저장이 끝나면 Flink가 체크포인트 완료를 알린다(`notifyCheckpointComplete`). 이때 committer가 실제 Iceberg 커밋을 한다.

상태 저장이 1단계, 커밋이 2단계다. 체크포인트가 실패하면 2단계로 가지 않으니 테이블에 아무것도 들어가지 않는다. Kafka sink가 같은 구조로 트랜잭션을 커밋하는 방식은 [Flink 상태와 체크포인트 글](/posts/flink-state-and-checkpoints/)에 있다.

| 상황 | 결과 |
|---|---|
| 스트리밍 잡에 체크포인트가 꺼져 있음 | 커밋하지 않는다. bounded 입력만 끝에서 한 번 flush한다 |
| 체크포인트는 성공, Iceberg 커밋은 실패 | 파일은 committer 상태에 남고, 다음 체크포인트에서 그때까지의 것을 함께 커밋한다 |

두 번째 줄 때문에 Flink 체크포인트 성공률만 보면 커밋 실패를 놓친다. committer가 내보내는 `elapsedSecondsSinceLastSuccessfulCommit` 게이지가 그 자리를 잡는 지표다.

### 택배에 비유하면

writer는 상자에 물건을 담는 사람이고, committer는 장부에 적는 한 사람이다. 상자가 창고에 있어도 장부에 없으면 아무도 찾지 못한다. 파일도 같아서, writer가 다 썼어도 커밋 전에는 조회되지 않는다.

순서는 네 단계로 줄일 수 있다.

```text
writer가 파일을 닫는다 → committer가 목록을 상태에 적는다 → 체크포인트 완료 → 커밋 (이때부터 조회됨)
```

장부를 한 사람만 쓰는 이유는 writer가 4개일 때를 보면 된다. 각자 커밋하면 체크포인트 한 번에 스냅샷 4개가 생기고 서로 충돌한다. committer 하나가 모아서 쓰면 스냅샷은 1개다.

그래서 체크포인트가 1분이면 방금 들어온 데이터는 정상이면 대략 1분에 커밋 시간을 더한 만큼 늦게 보인다.

## 체크포인트 주기가 지연과 파일 수를 같이 정한다

체크포인트마다 writer가 파일을 닫는다. 그래서 데이터가 테이블에 보이기까지의 지연은 대략 체크포인트 주기와 커밋 시간을 더한 값이다.

반대로 체크포인트 한 번이 만드는 파일 수는 writer 수와 각 writer가 건드린 파티션 수의 곱에 가깝다. 예를 들어 writer 4개가 각각 파티션 3개에 썼다면 체크포인트 한 번에 파일이 12개쯤 생긴다.

주기를 1분에서 10초로 줄이면 파일과 스냅샷도 그만큼 늘어난다. `target-file-size-bytes`는 파일이 커질 때 끊는 상한이다. 체크포인트가 먼저 파일을 닫으니 작은 파일을 막지 못한다.

writer 앞의 분배 방식은 "writer 하나가 몇 개 파티션에 파일을 쓰게 할까"에 답한다. 그래서 파티션당 파일 수를 정한다. `write.distribution-mode`의 Flink 기본값은 `none`이다.

| 모드 | 동작 | 한계 |
|---|---|---|
| `none` | 섞지 않는다. 단, equality 필드가 있으면 그 키로 `keyBy` 한다 | writer마다 모든 파티션에 파일을 쓸 수 있다 |
| `hash` | 파티션 키로 `keyBy` (파티션 없는 테이블은 equality 필드로) | 쏠린 파티션을 못 나눈다. 키 종류가 10개면 writer도 10개만 일한다 |
| `range` | 체크포인트마다 모은 통계로 파티션이나 정렬 키 범위를 나눈다 | 실험 기능. 파일 안의 행은 정렬하지 않는다. equality 필드가 있으면 그 키 `keyBy`로 돌아간다 |

## upsert는 키마다 equality delete를 먼저 쓴다

upsert는 키가 같은 행이 있으면 바꾸고 없으면 넣는 쓰기다. Iceberg는 데이터 파일 안의 행을 고치지 못하니, "옛 행을 지운다"와 "새 행을 넣는다" 두 가지로 나눠 적는다.

지운 행을 적는 delete 파일은 두 종류다. position delete는 데이터 파일 경로와 그 안의 행 번호로 지울 행을 적는 delete 파일이다. equality delete는 `id = 3`처럼 컬럼 값으로 지울 행을 적는 delete 파일이다.

upsert는 v2 이상 테이블에서 primary key(identifier 필드)를 두고 켠다. `write.upsert.enabled` 테이블 속성이나 `upsert-enabled` 쓰기 옵션을 쓴다. `overwrite`와 함께 켤 수 없다.

Flink 레코드에는 RowKind(이 행이 추가인지, 변경 전후인지, 삭제인지 나타내는 표시)가 붙는다. writer가 RowKind별로 하는 일은 이렇다.

| RowKind | upsert 꺼짐 | upsert 켜짐 |
|---|---|---|
| `INSERT`, `UPDATE_AFTER` | 행 추가 | 키로 delete를 쓰고 행 추가 |
| `UPDATE_BEFORE` | 그 행 delete | 무시 (같은 행을 두 번 지우지 않게) |
| `DELETE` | 그 행 delete | 키로 delete |

지울 키가 같은 체크포인트에서 같은 writer가 쓴 행이면, writer는 파일 경로와 위치를 기억하고 있다. 그래서 position delete를 쓴다. 그 밖에는 옛 행이 어느 파일에 있는지 모르니 equality delete를 쓴다.

새 키도 이전 커밋 어딘가에 있었을 수 있다. 그래서 upsert 테이블은 거의 모든 커밋에 equality delete 파일을 더한다.

equality delete는 읽기를 느리게 한다. 지울 행의 위치를 모르니, 읽는 엔진이 같은 파티션의 오래된 데이터 파일을 읽을 때마다 행의 키를 delete 파일의 키와 하나씩 대조해야 한다. 커밋이 쌓일수록 대조할 delete 파일도 늘어난다. 자세한 비용은 [Iceberg 행 단위 삭제 글](/posts/iceberg-row-level-deletes/)에 있다.

delete 파일이 든 커밋은 체크포인트마다 따로 `RowDelta`(데이터 파일과 delete 파일을 한 커밋에 같이 넣는 커밋 종류)로 한다. 이유는 sequence number(커밋마다 하나씩 커지는 번호. 파일이 어느 커밋에서 들어왔는지 나타낸다)에 있다. equality delete는 자기보다 sequence number가 작은 데이터 파일에만 붙는다.

예를 들어 체크포인트 1에서 `id = 7` 행이 들어오고, 체크포인트 2에서 `id = 7`의 equality delete와 새 행이 들어왔다고 하자. 둘을 한 커밋으로 묶으면 같은 번호를 받아 delete가 체크포인트 1의 옛 행에 붙지 않는다. 따로 커밋해야 체크포인트 2 쪽이 더 큰 번호를 받아 옛 행을 지운다.

파티션 테이블에서는 파티션 필드의 원본 컬럼이 equality 필드에 들어 있어야 한다. 파티션이 `days(ts)`면 `ts`가 키에 있어야 한다.

equality delete는 같은 파티션의 데이터 파일에만 적용된다. 키에 파티션 컬럼이 빠져 있으면, 파티션 B로 간 새 행의 delete가 파티션 A의 옛 행을 지울 수 없다. `FlinkSink`는 이 조건을 잡을 만들 때 검사하고 실패시킨다.

원천의 `updated_at`처럼 바뀌는 컬럼으로 파티셔닝하면 키가 `(id, updated_at)`이 된다. 값이 바뀔 때마다 다른 키가 되니 사실상 upsert가 안 된다. 그래서 파티션은 생성 시각처럼 바뀌지 않는 컬럼으로 잡는다.

## 재시작해도 같은 파일을 두 번 커밋하지 않는다

committer는 커밋할 때마다 스냅샷 요약에 세 값을 남긴다.

| 요약 키 | 값 |
|---|---|
| `flink.job-id` | 커밋한 Flink 잡 ID |
| `flink.operator-id` | committer 연산자 ID (한 테이블에 sink가 여럿일 때 구분) |
| `flink.max-committed-checkpoint-id` | 이 커밋까지 반영한 체크포인트 ID |

잡이 체크포인트나 savepoint(사람이 찍어 두는 체크포인트)에서 다시 뜨면 committer는 이렇게 기준을 찾는다.

1. 상태에서 이전 잡 ID를 꺼낸다.
2. 테이블의 현재 스냅샷부터 부모 쪽으로 거슬러 올라가며, 그 잡 ID와 연산자 ID가 같은 첫 스냅샷을 찾는다.
3. 그 스냅샷의 `max-committed-checkpoint-id`를 기준으로 삼는다.
4. 상태에 남은 manifest 가운데 그보다 큰 ID만 커밋한다.

예를 들어 체크포인트 42의 Iceberg 커밋은 성공했는데, 완료 처리 전에 잡이 죽었다고 하자. 복구한 상태에는 42의 manifest가 아직 남아 있다. 하지만 테이블 요약에 42가 이미 있으니 committer는 42를 건너뛴다. 같은 파일이 두 번 들어가지 않는 이유다.

체크포인트 ID는 새 잡에서도 이어서 증가한다. 그래서 이전 잡의 값을 그대로 기준으로 쓸 수 있다.

이 장치가 깨지는 자리도 소스에 드러난다.

- committer의 uid가 바뀌면 상태를 못 찾는다. `allowNonRestoredState`로 띄우면 경고만 남기고 커밋 안 된 파일을 버린다. `FlinkSink`는 `uidPrefix`, `IcebergSink`는 `uidSuffix`로 uid를 고정한다. uid가 savepoint 복구에서 하는 일은 체크포인트 글에 있다.
- 스냅샷 만료가 Flink 잡의 마지막 스냅샷까지 지우면 기준값을 잃는다. 미참조 파일 삭제는 아직 커밋 전인 임시 파일을 지울 수 있으니 충분히 오래된 파일만 지운다.

## 작은 파일은 sink 뒤에 붙이는 maintenance로 줄인다

체크포인트마다 작은 파일과 delete 파일이 쌓이니 누군가 정리해야 한다. 정리의 중심은 compaction(작은 파일과 delete 파일을 읽어 큰 데이터 파일로 다시 써서 합치는 작업)이다.

`IcebergSink`(Iceberg 1.12.0, iceberg-flink 2.3 모듈)는 이 정리를 같은 잡 안에서 돌릴 수 있다. 빌더에 `.rewriteDataFiles()`, `.expireSnapshots()`, `.deleteOrphanFiles()`, `.convertEqualityDeletes()`를 붙이면 커밋이 끝날 때마다 테이블 maintenance가 돈다. `.upsert(true)`, `.equalityFieldColumns(...)`, `.uidSuffix(...)`도 이 빌더에 있다.

`convertEqualityDeletes()`는 equality delete를 deletion vector(데이터 파일 하나에서 지운 행 번호를 비트맵 하나에 모아 둔 것)로 바꾼다. 값으로 적은 삭제를 위치로 바꿔 두면, 읽는 쪽이 키를 대조하지 않아도 된다. v3 테이블이 필요하다.

이 변환기는 키가 어느 파일 몇 번째 행에 있는지를 알아야 한다. 그래서 기본 키 인덱스를 Flink 상태에 두고, 이 인덱스는 살아 있는 행 수만큼 커진다. 메모리보다 커질 수 있으니 RocksDB 상태 백엔드를 권한다.

같은 테이블에서 maintenance가 겹치지 않도록 lock을 쓴다. 테이블당 maintenance 잡이 하나뿐이면 Flink 안에서 관리하는 lock으로 충분하다. 별도의 `TableMaintenance` 잡으로 떼어 돌릴 수도 있다.

## 로컬에서 upsert 테이블을 만들고 스트림으로 읽어 본다

Flink 2.3 SQL Client에 `iceberg-flink-runtime-2.3-1.12.0.jar`를 넣는다. Hadoop catalog를 쓰려면 `HADOOP_CLASSPATH`를 잡은 뒤 띄운다.

아래 SQL은 30초마다 체크포인트를 찍게 하고, 로컬 디렉터리에 upsert 테이블을 만든다. 그리고 키 1~20 사이의 가짜 주문을 초당 5건씩 계속 넣는다.

```sql
SET 'execution.checkpointing.interval' = '30s';

CREATE CATALOG lake WITH (
  'type' = 'iceberg', 'catalog-type' = 'hadoop',
  'warehouse' = 'file:///tmp/iceberg-wh');
CREATE DATABASE IF NOT EXISTS lake.db;

-- 파티션 컬럼 order_date가 PK에 들어가야 upsert가 시작된다
CREATE TABLE lake.db.orders (
  order_id BIGINT, status STRING, amount INT, order_date DATE,
  PRIMARY KEY (order_id, order_date) NOT ENFORCED
) PARTITIONED BY (order_date)
WITH ('format-version' = '2', 'write.upsert.enabled' = 'true');

CREATE TEMPORARY TABLE gen (order_id BIGINT, status STRING, amount INT) WITH (
  'connector' = 'datagen', 'rows-per-second' = '5',
  'fields.order_id.min' = '1', 'fields.order_id.max' = '20',
  'fields.status.length' = '1');

INSERT INTO lake.db.orders SELECT order_id, status, amount, CURRENT_DATE FROM gen;
```

키가 1부터 20까지라 몇 분을 돌려도 batch 조회의 행 수는 날짜당 20을 넘지 않는다. 같은 키가 다시 오면 옛 행을 지우고 새 행으로 바꾸기 때문이다. 아래 쿼리는 행 수를 세고, 커밋마다 남은 체크포인트 ID와 equality delete 수를 본다.

```sql
SET 'execution.runtime-mode' = 'batch';
SELECT count(*) FROM lake.db.orders;
SELECT committed_at, operation,
       summary['flink.max-committed-checkpoint-id'] AS ckpt,
       summary['total-equality-deletes']            AS eq_deletes
FROM lake.db.orders$snapshots;
```

이 테이블을 스트림으로 읽어도 새 행은 나오지 않는다. 아래 쿼리는 10초마다 새 스냅샷을 찾아 읽으려 하지만 아무것도 내보내지 않는다.

```sql
SET 'execution.runtime-mode' = 'streaming';
SELECT * FROM lake.db.orders /*+ OPTIONS('streaming'='true', 'monitor-interval'='10s') */;
```

`IcebergSource`의 스트리밍 읽기는 `monitor-interval`(기본 60초)마다 새 스냅샷을 찾는다. 읽는 방식은 incremental append scan이다. operation이 `append`인 스냅샷, 즉 파일을 더하기만 한 커밋의 추가 파일만 읽는다.

append만 읽는 이유는 스트림으로 "이 행이 지워졌다"를 내보낼 방법이 없어서다. 지우거나 바꾼 커밋을 읽으면 결과가 틀어진다. 그래서 delete 파일과 데이터 파일을 함께 더한 `RowDelta` 커밋은 `overwrite`로 기록되고, 스트리밍 읽기는 이를 통째로 건너뛴다. 위 조회의 `operation` 열이 `overwrite`로 찍히는 것이 그 이유다.

CDC 읽기는 아직 지원하지 않는다. upsert 테이블의 변경을 다음 잡이 받아야 한다면 Kafka 같은 changelog에서 읽는 편이 맞다.

## Kafka Connect Iceberg sink와 나란히 놓으면

| | Flink Iceberg sink | Kafka Connect Iceberg sink |
|---|---|---|
| 커밋 시점 | 체크포인트 완료 뒤 | 코디네이터가 `iceberg.control.commit.interval-ms`(기본 5분)마다 |
| 파일 목록이 모이는 곳 | committer 연산자 상태 | control 토픽 |
| 중복 커밋 방지 기준 | 요약의 `flink.max-committed-checkpoint-id` | 요약의 `kafka.connect.offsets.<control 토픽>.<그룹>` |
| 소비 오프셋 | Flink 체크포인트 | 같은 Kafka 트랜잭션으로 커밋 (KIP-447) |

표의 KIP-447은 트랜잭션 쓰기와 컨슈머 오프셋 커밋을 묶을 때, 컨슈머 그룹 정보로 옛 작성자를 막는 Kafka 기능이다.

Connect sink의 lag가 커밋 주기를 따라 톱니 모양을 그리는 이유도 이 표의 첫 줄에 있다([Kafka Connect 워커와 태스크 글](/posts/kafka-connect-workers-tasks/)). 5분 동안 lag가 쌓이다가 커밋 순간 한 번에 줄어든다.

Connect sink는 Flink 클러스터 없이 설정만으로 여러 토픽을 테이블로 퍼 나른다. Flink sink는 그 앞에 조인, 집계, 키 정리 같은 변환을 같은 체크포인트 안에 둘 수 있다.

Flink를 고르면 체크포인트 주기 하나가 지연, 파일 수, 커밋 횟수를 함께 정한다. 그 손잡이와 상태 백엔드 운영이 같이 따라온다.

## 참고 자료

- [Iceberg Flink Writes (UPSERT, Distribution mode, Notes, Sink V2, Dynamic Sink)](https://iceberg.apache.org/docs/latest/flink-writes/)
- [Iceberg Flink Queries (streaming read, metadata tables)](https://iceberg.apache.org/docs/latest/flink-queries/)
- [Iceberg Flink Configuration (read options, write options)](https://iceberg.apache.org/docs/latest/flink-configuration/)
- [Iceberg Flink Table Maintenance (post-commit integration, ConvertEqualityDeletes, locks)](https://iceberg.apache.org/docs/latest/flink-maintenance/)
- [Iceberg Kafka Connect](https://iceberg.apache.org/docs/latest/kafka-connect/)
- [apache/iceberg 1.12.0 IcebergFilesCommitter.java (Flink 2.3)](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/flink/v2.3/flink/src/main/java/org/apache/iceberg/flink/sink/IcebergFilesCommitter.java)
- [apache/iceberg 1.12.0 FlinkSink.java (Flink 2.3)](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/flink/v2.3/flink/src/main/java/org/apache/iceberg/flink/sink/FlinkSink.java)

## English summary

The Flink Iceberg sink runs parallel writers that close their files right before each checkpoint. A single committer commits them to the table only after Flink reports the checkpoint complete, so the checkpoint interval sets both latency and the number of small files. Upsert mode writes an equality delete for the key before every insert, which is why partition source columns must be part of the key. After a restart the committer reads `flink.job-id` and `flink.max-committed-checkpoint-id` from snapshot summaries, so it never commits the same files twice. A streaming `IcebergSource` reads only append snapshots, so it skips the overwrite commits an upsert table produces. The Kafka Connect Iceberg sink commits on a timer through a control topic. A Flink sink lets transformations share the same checkpoint, at the cost of one interval that controls latency, file count and commit rate together.
