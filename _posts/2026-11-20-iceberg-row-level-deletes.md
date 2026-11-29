---
title: "Iceberg의 행 단위 변경은 쓰기 비용을 읽기로 미룬다"
date: 2026-11-20 06:01:00 +0900
categories: [Lakehouse & Storage, Iceberg]
tags: [iceberg, merge-on-read, compaction, spark, cdc, concept]
description: "Iceberg의 merge-on-read 행 단위 변경이 쓰기 비용을 읽기 쪽으로 미루는 방식과, delete 파일이 쌓일 때 조회가 느려지는 이유를 설명한다."
---

upsert(키가 있으면 고치고 없으면 넣는 쓰기)가 계속 들어오는 Iceberg 테이블은 커밋이 쌓일수록 조회가 느려진다. 행 하나를 바꿀 때 데이터 파일을 다시 쓰지 않고 삭제 표시만 따로 남기면, 그 표시를 맞춰 보는 비용이 읽을 때마다 든다.

이 삭제 표시를 담는 파일이 delete 파일(어떤 행이 지워졌는지만 적은 별도 파일)이다. delete 파일이 데이터 파일보다 많아질 만큼 쌓이면, 읽기 계획 단계에서 드라이버 메모리가 모자라 잡이 끝나기도 한다.

메타데이터 트리와 낙관적 커밋(잠금 없이 작업하고, 커밋 순간에 내가 읽은 상태가 아직 최신인지 확인해 맞을 때만 반영하는 방식)은 [Iceberg 테이블 포맷 글](/posts/iceberg-table-format/)에 적었다. 그 글 끝에서 짧게 다룬 delete 파일의 비용을 여기서 풀어 쓴다.

버전은 Iceberg 1.12.0과 같은 태그의 테이블 스펙 기준이다.

## copy-on-write와 merge-on-read는 명령마다 고른다

행을 바꾸는 방법은 두 가지다. copy-on-write는 바뀐 행이 하나라도 든 데이터 파일을 통째로 다시 쓴다. 안 바뀐 행도 같이 복사된다. 대신 읽는 쪽은 아무것도 맞춰 볼 필요가 없다.

merge-on-read는 데이터 파일을 그대로 두고 "이 행은 지워졌다"는 delete 파일만 더한다. 쓰기는 가볍고, 읽는 엔진이 데이터 파일과 delete 파일을 합쳐서 결과를 낸다.

예를 들어 100만 행짜리 파일에서 한 행을 지운다고 하자. copy-on-write는 남은 999,999행을 새 파일로 다시 쓴다. merge-on-read는 그 한 행만 가리키는 작은 delete 파일을 쓴다.

Spark의 `DELETE`, `UPDATE`, `MERGE INTO`는 이 방식을 각각 `write.delete.mode`, `write.update.mode`, `write.merge.mode` 테이블 속성으로 정한다. 기본값은 셋 다 `copy-on-write`이고, `merge-on-read`는 v2 이상 테이블에서 고를 수 있다.

copy-on-write가 복사한 안 바뀐 행 수는 Spark 4.2부터 스냅샷(커밋 하나가 끝난 시점에 테이블을 이루는 파일 목록 전체) 요약의 `spark.delete.num-copied-rows`, `spark.update.num-copied-rows`에 남는다. merge-on-read면 같은 지표가 0으로 찍힌다. 어느 방식이든 `DELETE` 조건이 파티션 전체와 맞으면 파일을 쓰지 않고 메타데이터만 바꾼다.

아래 SQL은 `orders` 테이블의 세 명령을 모두 merge-on-read로 바꾼다.

```sql
ALTER TABLE prod.db.orders SET TBLPROPERTIES (
  'write.delete.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.merge.mode'  = 'merge-on-read'
);
```

| | copy-on-write | merge-on-read |
|---|---|---|
| 쓰기 비용 | 바뀐 행이 든 파일 전체 | 지운 행만큼의 delete 파일 |
| 읽기 비용 | 추가 없음 | delete 파일을 맞춰 보는 만큼 |
| 맞는 경우 | 가끔 크게 고치고 자주 읽는 테이블 | 작은 변경이 자주 들어오는 테이블 |

## 지운 행은 위치로 적거나 값으로 적는다

merge-on-read에서 "이 행은 지워졌다"를 적는 방법은 세 가지다. 지울 행을 위치로 가리키느냐, 값으로 가리키느냐가 갈린다.

position delete는 데이터 파일 경로와 그 안의 행 번호로 지울 행을 적는 delete 파일이다. equality delete는 `id = 3`처럼 컬럼 값으로 지울 행을 적는 delete 파일이다. deletion vector는 데이터 파일 하나에서 지운 행 번호를 비트맵 하나에 모아 둔 것이다.

`a.parquet`의 행 번호 2에 `id = 3`인 행이 있다고 하자. 이 행을 지울 때 세 방식이 적는 내용은 이렇다.

| 방식 | 적는 내용 |
|---|---|
| position delete | `a.parquet`, 행 번호 2 |
| equality delete | `id = 3` |
| deletion vector | `a.parquet`용 비트맵에서 2번 비트를 켬 |

position delete와 deletion vector는 어느 행인지 정확히 짚는다. 읽을 때 그 위치만 빼면 된다. equality delete는 행이 어느 파일에 있는지 모른다. 그래서 읽는 엔진이 후보 파일의 모든 행과 `id` 값을 대조해야 하고, 셋 중 읽기가 가장 비싸다.

| 방식 | 기록하는 것 | 스펙 버전 |
|---|---|---|
| position delete 파일 | 데이터 파일 경로와 행 위치 | v2, v3에서는 새로 추가할 수 없음 |
| equality delete 파일 | 하나 이상 컬럼의 값 (`id = 3`) | v2 이상 |
| deletion vector | 데이터 파일 하나의 지운 행 위치를 담은 Roaring 비트맵 | v3, Puffin `deletion-vector-v1` 블롭 |

표의 Roaring 비트맵은 행 번호 집합을 압축해 담는 비트맵 형식이다. Puffin은 Iceberg가 통계나 인덱스 같은 부가 데이터를 담는 파일 형식이다.

Spark의 merge-on-read는 지울 행을 먼저 찾아서 위치를 안다. 그래서 v2 테이블에는 position delete를, v3 테이블에는 deletion vector를 쓴다.

Flink upsert는 키 값으로 equality delete를 쓴다. 이전 행이 어느 파일 몇 번째에 있는지 찾지 않고 키만 적으면 된다. 쓰는 쪽이 읽기 없이 계속 흘려보낼 수 있는 방식이다. 파티션 테이블에서 Flink upsert를 쓰려면 파티션 원본 컬럼이 equality 필드에 들어 있어야 한다.

## delete 파일은 자기보다 먼저 쓰인 데이터에만 붙는다

delete는 자기보다 먼저 들어온 행에만 적용돼야 한다. `id = 3`을 지운 뒤 같은 `id = 3`으로 다시 넣은 행까지 지우면 안 되기 때문이다. 이 앞뒤를 가리는 값이 sequence number(커밋마다 하나씩 커지는 번호. 파일이 어느 커밋에서 들어왔는지 나타낸다)다.

예를 들어 커밋 5에서 `id = 3` 행이 든 데이터 파일이 들어오고, 커밋 6에서 `id = 3` equality delete가 들어오고, 커밋 7에서 `id = 3` 새 행이 다시 들어왔다고 하자. 커밋 6의 delete는 커밋 5의 파일에는 붙고 커밋 7의 파일에는 붙지 않는다. 그래서 최신 `id = 3` 한 행만 남는다.

스펙의 적용 규칙은 이렇다.

- position delete와 deletion vector는 같은 경로의 데이터 파일 중 sequence number가 같거나 작은 것에만 붙는다.
- equality delete는 같은 파티션에서 sequence number가 더 작은 모든 데이터 파일에 붙는다. delete 파일이 파티션 없는 스펙으로 쓰였으면 모든 파티션에 붙는다.

두 규칙이 "같거나"와 "더 작은"으로 갈리는 이유가 있다. position delete는 위치를 짚으니 같은 커밋에서 쓴 파일의 행도 정확히 지울 수 있다. equality delete가 같은 커밋의 파일에도 붙으면, upsert가 한 커밋 안에서 옛 행을 지우고 넣은 새 행까지 지워 버린다.

deletion vector는 데이터 파일 하나에 스냅샷당 하나만 허용된다. 새 삭제가 생기면 writer가 기존 벡터와 position delete 파일을 합쳐 새 벡터로 바꾼다. 그래서 데이터 파일 하나를 읽을 때 맞춰 볼 삭제가 비트맵 하나로 끝난다.

대신 v3 테이블은 읽는 엔진이 v3를 지원해야 한다. `format-version`의 기본값은 1.12에서도 2다.

## 스트리밍 upsert는 커밋마다 equality delete를 더한다

CDC(원본 DB의 변경을 이벤트로 받아 옮기는 방식) sink가 upsert로 쓰면 커밋 주기마다 파티션별로 equality delete 파일이 생긴다. 그 파일 하나는 같은 파티션의 더 오래된 데이터 파일 전부에 적용될 후보다.

읽는 엔진은 두 단계로 일한다. 계획 단계에서 데이터 파일마다 붙을 delete 파일을 고르고, 실행 단계에서 delete 파일의 키를 읽어 행마다 대조한다. 커밋이 쌓일수록 양쪽 일이 같이 늘어난다.

예를 들어 1분마다 커밋하는 sink가 하루를 돌면, 한 파티션에 equality delete 파일이 1,440개 생길 수 있다. 그 파티션의 아침 데이터 파일 하나를 읽으려면 그 뒤에 쌓인 delete 파일이 모두 대조 후보가 된다.

delete 파일에도 컬럼별 최솟값과 최댓값(lower/upper bound)이 있어서, 스캔 조건과 겹칠 수 없으면 건너뛴다. 원리는 [컬럼 파일과 pruning 글](/posts/columnar-files-and-pruning/)의 min/max와 같다. 하지만 키가 흩어진 upsert의 delete 파일은 범위가 넓어 잘 걸러지지 않을 것이다(추론).

CDC upsert sink에서 같은 PK가 여러 행으로 남는 중복과 그 정리 방식은 [CDC 개념 글](/posts/change-data-capture/)에 있다. 그런 정리 잡이라면 테이블을 읽기 전에 최신 스냅샷 요약의 `total-data-files`와 `total-delete-files` 합을 볼 수 있다. 기준을 넘는 테이블은 건너뛰게 하는 식이다.

같은 숫자는 SQL로 바로 볼 수 있다. 첫 쿼리는 최근 스냅샷 5개의 데이터 파일 수, delete 파일 수, equality delete 행 수를 보여 준다. 두 번째 쿼리는 지금 살아 있는 delete 파일을 종류와 파일 형식별로 센다.

```sql
SELECT committed_at, operation,
       summary['total-data-files']       AS data_files,
       summary['total-delete-files']     AS delete_files,
       summary['total-equality-deletes'] AS eq_delete_rows
FROM prod.db.orders.snapshots
ORDER BY committed_at DESC LIMIT 5;

-- content 1: position delete와 deletion vector, 2: equality delete
SELECT content, file_format, count(*) AS files, sum(record_count) AS rows
FROM prod.db.orders.delete_files
GROUP BY content, file_format;
```

## compaction이 delete를 녹이고, 스냅샷 만료가 파일을 지운다

compaction(작은 파일과 delete 파일을 읽어 큰 데이터 파일로 다시 써서 합치는 작업)이 쌓인 delete를 없앤다. 다시 쓴 파일에는 지운 행이 처음부터 빠져 있으니, 읽을 때 맞춰 볼 delete가 사라진다.

Spark에서는 `rewrite_data_files` 프로시저가 이 일을 한다. 다만 기본값으로는 delete 때문에 파일을 고르지 않을 수 있다.

아래 옵션들은 두 가지 질문에 답한다. 어떤 데이터 파일을 다시 쓸 대상으로 고를지, 그리고 다시 쓴 뒤 남은 delete 파일을 어떻게 할지다.

| 옵션 | 기본값 | 1.12 소스에서의 동작 |
|---|---|---|
| `delete-file-threshold` | 2147483647 | 데이터 파일에 붙은 delete 파일 수가 이 값 이상이면 대상 |
| `delete-ratio-threshold` | 0.3 | 지운 행 비율로 판단하되, 데이터 파일 하나만 가리키는 delete(DV, 파일 단위 position delete)만 센다 |
| `remove-dangling-deletes` | false | 다시 쓴 뒤 어떤 데이터 파일에도 적용되지 않는 delete 파일을 커밋 하나를 더해 지운다 |

equality delete는 비율 계산에 들어가지 않는다. 그래서 upsert 테이블이 파일 크기는 적당한데 delete만 많다면, 기본값으로는 손대지 않는다. `delete-file-threshold`의 기본값은 int 최댓값이라 사실상 꺼져 있다. 이 값을 낮춰야 delete가 많은 파일이 대상에 들어간다.

equality delete는 여러 데이터 파일에 걸릴 수 있어서 compaction 뒤에도 남는다. 예를 들어 `id = 3` delete가 파일 A와 B에 함께 걸린다면, A만 다시 써서는 B 때문에 지울 수 없다. `remove-dangling-deletes`는 전체 스캔 계획에서 어떤 데이터 파일에도 붙지 않은 delete 파일을 지운다.

아래 첫 호출은 delete 파일이 10개 이상 붙은 데이터 파일을 다시 쓰고, 끝나면 남은 delete 파일을 정리한다. 마지막 호출은 11월 15일보다 오래된 스냅샷을 지우되 최근 10개는 남긴다.

```sql
CALL prod.system.rewrite_data_files(
  table => 'db.orders',
  options => map('delete-file-threshold', '10', 'remove-dangling-deletes', 'true'));

-- 작은 position delete 파일을 합치고, 사라진 데이터 파일을 가리키는 행을 버린다
CALL prod.system.rewrite_position_delete_files('db.orders');

CALL prod.system.expire_snapshots(
  table => 'db.orders', older_than => TIMESTAMP '2026-11-15 00:00:00', retain_last => 10);
```

compaction만으로는 저장 공간이 줄지 않는다. 옛 데이터 파일과 delete 파일은 그걸 참조하는 스냅샷이 남아 있는 동안 살아 있다. `expire_snapshots`가 그 스냅샷만 쓰던 파일을 지울 때 비로소 사라진다.

S3 Tables(AWS가 Iceberg 테이블을 관리형으로 제공하는 S3 버킷 종류)는 compaction, 스냅샷 만료, 미참조 파일 삭제를 관리형 작업으로 돌린다. 하지만 delete 파일이 지나치게 쌓인 테이블에서는 그 compaction마저 실패할 수 있다.

## 동시에 쓰는 writer는 격리 수준만큼 충돌을 검사한다

Iceberg 커밋은 낙관적이다. 두 writer가 같은 스냅샷에서 출발해 동시에 커밋하면, 하나는 포인터 교체에 실패하고 새 상태 위에서 다시 시도한다.

이때 그냥 다시 붙여도 되는지는 작업이 세운 가정이 아직 맞는지로 정한다. 예를 들어 `DELETE ... WHERE id = 3`이 테이블을 읽은 뒤, 다른 writer가 `id = 3` 행을 새로 넣었다고 하자. 그 새 행도 지웠어야 했는지가 문제다.

이 가정을 얼마나 엄격히 검사할지 정하는 것이 격리 수준이다. 행 단위 명령의 격리 수준은 `write.delete.isolation-level`, `write.update.isolation-level`, `write.merge.isolation-level`이 정한다. 셋 다 기본값은 `serializable`이고, `snapshot`으로 낮출 수 있다.

Iceberg 1.12의 Spark 4.1 모듈 기준으로, 읽은 스냅샷 이후의 커밋에서 검사하는 항목은 이렇다.

| 방식 | 항상 | `snapshot` | `serializable` |
|---|---|---|---|
| copy-on-write | 없음 | 조건에 걸리는 동시 삭제 | 조건에 걸리는 동시 삭제와 동시 추가 데이터 |
| merge-on-read | 지울 행이 든 데이터 파일이 아직 있는지. `UPDATE`, `MERGE`는 동시 삭제와 delete 파일까지 | 추가 검사 없음 | 조건에 걸리는 동시 추가 데이터 |

compaction과 merge-on-read가 부딪히는 자리가 여기다. merge-on-read `DELETE`가 데이터 파일 A의 행을 가리켰는데, 그사이 compaction이 A를 다른 파일로 바꿔 썼다고 하자. A가 사라졌으니 `DELETE` 커밋이 실패한다.

반대로 compaction도 실패할 수 있다. 입력 파일이 동시 커밋으로 지워졌거나, 그 파일에 position delete나 deletion vector가 더해졌을 때다. `partial-progress.enabled`를 켜면 compaction이 파일 그룹 단위로 나눠 커밋한다. 한 그룹이 실패해도 나머지 그룹의 결과는 남는다.

sink가 쓰는 테이블을 덮어쓰는 중복 제거 잡을 예로 들자. 이런 잡은 DataFrame 쓰기에 `isolation-level=serializable`과 `validate-from-snapshot-id`(충돌 검사를 시작할 기준 스냅샷, 보통 잡이 읽은 스냅샷)를 줘서 이 검사를 직접 걸 수 있다.

DataFrame overwrite의 `isolation-level` 기본값은 `null`이고, 이때는 아무 충돌도 검사하지 않는다. sink가 계속 커밋하는 테이블에서 배치가 sink의 새 행까지 덮어 지우면 안 된다. 그래서 재시도 비용을 받아들이고 검사를 켜는 설계다.

## 참고 자료

- [Apache Iceberg Table Spec (Row-level Deletes, Scan Planning, Delete Formats, Version 3)](https://iceberg.apache.org/spec/)
- [Iceberg Configuration (write.*.mode, isolation-level, format-version)](https://iceberg.apache.org/docs/latest/configuration/)
- [Iceberg Spark Writes](https://iceberg.apache.org/docs/latest/spark-writes/)
- [Iceberg Spark Procedures (rewrite_data_files, rewrite_position_delete_files, expire_snapshots)](https://iceberg.apache.org/docs/latest/spark-procedures/)
- [Iceberg Spark Queries (snapshots, delete_files)](https://iceberg.apache.org/docs/latest/spark-queries/)
- [Iceberg Spark Configuration (isolation-level, validate-from-snapshot-id)](https://iceberg.apache.org/docs/latest/spark-configuration/)
- [Iceberg Flink Writes (UPSERT)](https://iceberg.apache.org/docs/latest/flink-writes/)
- [Iceberg Reliability (concurrent write operations)](https://iceberg.apache.org/docs/latest/reliability/)
- [apache/iceberg 1.12.0 BinPackRewriteFilePlanner.java](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/actions/BinPackRewriteFilePlanner.java)
- [apache/iceberg 1.12.0 SparkPositionDeltaWrite.java (Spark 4.1)](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/source/SparkPositionDeltaWrite.java)
- [apache/iceberg 1.12.0 SparkWrite.java (Spark 4.1)](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/source/SparkWrite.java)

## English summary

Iceberg can apply row-level changes in two ways. Copy-on-write, the default, rewrites whole data files. Merge-on-read adds delete files that readers merge later. Deletes are stored as position deletes, equality deletes, or, in format v3, one deletion vector per data file. Streaming upserts add equality deletes on every commit, and each one applies to all older data files in its partition. Reads slow down until `rewrite_data_files` folds them in and `expire_snapshots` removes the old files. Tables whose delete files explode may not even be planned. A batch that overwrites a table under a streaming sink should use a serializable check against the snapshot it read. Merge-on-read buys cheap writes at the cost of scheduled maintenance and retries when concurrent writers conflict.
