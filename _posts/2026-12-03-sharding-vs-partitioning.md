---
title: "한 서버 안에서 나누기와 서버째 나누기, 파티셔닝과 샤딩의 차이"
date: 2026-12-03 04:00:00 +0900
categories: [Platform & Infra, Distributed Systems]
tags: [partitioning, sharding, mysql, postgresql, vitess, citus, concept]
description: "주문 테이블이 커졌을 때 MySQL·PostgreSQL 파티셔닝으로 한 서버 안에서 나누는 것과, Vitess·Citus 같은 샤딩으로 서버째 나누는 것이 무엇을 해결하고 어떤 대가를 치르는지 비교한다."
---

주문 테이블에 행이 수억 개 쌓였다. 최근 한 달 주문만 보는 쿼리가 대부분인데 점점 느려지고, 3년 지난 주문을 지우는 `DELETE` 배치는 몇 시간씩 돌면서 복제 지연까지 만든다. 이때 나오는 말이 "파티셔닝하자"와 "샤딩하자"다. 둘 다 데이터를 나눈다는 점은 같지만, 나누는 단위와 대가가 다르다.

범위로 나눌지 해시로 나눌지, `hash % N`이 왜 키를 많이 옮기는지는 [파티셔닝과 샤딩](/posts/partitioning-and-sharding/) 글에 적었다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| 파티셔닝 | 한 DB 서버 안에서 테이블 하나를 여러 조각(파티션)으로 나눠 저장한다. 애플리케이션에는 여전히 테이블 하나다 |
| 샤딩 | 데이터를 여러 DB 서버(샤드)에 나눠 담는다. 각 샤드는 같은 스키마를 가진 별도 DB다 |
| 파티션 키, 샤드 키 | 행이 어느 조각으로 갈지 정하는 컬럼 |
| 파티션 프루닝 | 조건을 보고 읽을 필요 없는 파티션을 건너뛰는 것 |
| 리샤딩 | 샤드 수나 경계를 바꾸며 데이터를 다른 서버로 옮기는 작업 |

## 파티셔닝은 한 서버 안에서 무엇을 바꾸나

Docker의 `mysql:8.4` 이미지에서 주문 테이블을 월 단위로 나눠 봤다.

```sql
CREATE TABLE orders (
  id BIGINT NOT NULL,
  created_at DATE NOT NULL,
  user_id BIGINT NOT NULL,
  amount INT NOT NULL,
  PRIMARY KEY (id, created_at)
) PARTITION BY RANGE COLUMNS (created_at) (
  PARTITION p2026_10 VALUES LESS THAN ('2026-11-01'),
  PARTITION p2026_11 VALUES LESS THAN ('2026-12-01'),
  PARTITION p2026_12 VALUES LESS THAN ('2027-01-01')
);
```

`EXPLAIN`의 `partitions` 컬럼을 보면 프루닝이 보인다. 11월 범위로 조회하면 `p2026_11` 하나만 읽고, 파티션 키가 아닌 `user_id`로 조회하면 세 파티션을 다 읽는다.

```text
WHERE created_at >= '2026-11-01' AND created_at < '2026-12-01'  ->  partitions: p2026_11
WHERE user_id = 7                                               ->  partitions: p2026_10,p2026_11,p2026_12
```

오래된 데이터 정리도 달라진다. `ALTER TABLE orders DROP PARTITION p2026_10`은 행을 하나씩 지우지 않고 10월 파티션을 통째로 버린다. 몇 시간짜리 `DELETE` 배치도, 그 배치가 만들던 복제 지연도 사라진다. PostgreSQL에서도 파티션을 떼어 내거나 지우는 쪽이 대량 `DELETE`보다 훨씬 빠르고, `DELETE` 뒤에 남는 VACUUM 부담도 없다.

대신 제약이 붙는다. 처음에 기본 키를 `id` 하나로 잡았더니 테이블이 만들어지지 않았다.

```text
ERROR 1503 (HY000): A PRIMARY KEY must include all columns in the table's partitioning function (prefixed columns are not considered).
```

MySQL에서는 기본 키를 포함한 모든 유니크 키에 파티션 식의 컬럼이 다 들어가야 한다. PostgreSQL의 선언적 파티셔닝도 유니크 제약과 기본 키가 파티션 키 컬럼을 모두 포함해야 한다. 이유는 같다. 유니크 검사를 파티션 안에서만 하기 때문이다. 그래서 위처럼 기본 키를 `(id, created_at)`으로 넓혔다. 이제 같은 `id`가 다른 날짜로 두 번 들어와도 DB는 막지 못한다. `id`의 유일성은 ID 생성기나 애플리케이션이 지켜야 한다. MySQL에서는 파티션된 InnoDB 테이블이 외래 키도 쓸 수 없다.

여기까지는 서버가 하나다. CPU, 메모리, 디스크, 쓰기 처리량의 한계는 그대로다.

## 샤딩은 무엇을 더 떠안나

서버 한 대의 쓰기 처리량이나 디스크가 모자라면 서버를 늘려야 하고, 그게 샤딩이다. 샤드마다 별도 DB가 있으니 누군가는 "이 행은 어느 샤드에 있나"를 알아야 한다. 이 라우팅을 누가 맡느냐로 방식이 갈린다.

| 방식 | 라우팅 주체 | 예 |
|---|---|---|
| 애플리케이션 샤딩 | 애플리케이션 코드가 샤드 키로 접속할 DB를 고른다 | 직접 구현 |
| 프록시 | 앞단의 라우터가 쿼리를 보고 샤드로 보낸다 | Vitess의 VTGate |
| DB 확장 | 코디네이터 노드가 쿼리를 쪼개 워커에 보낸다 | PostgreSQL 확장 Citus |

InnoDB 기반 MySQL에는 샤딩 기능이 없어서 Vitess 같은 도구를 앞에 둔다. Vitess는 샤드 키 값을 keyspace ID라는 값으로 바꾸고(이 매핑 규칙이 Vindex다), 그 값으로 샤드를 정한다. 프록시인 VTGate는 WHERE 절에 샤드 키가 있으면 해당 샤드에만 쿼리를 보낸다. Citus에서는 샤드 키를 분산 컬럼(distribution column)이라 부르고, 그 값으로 행을 워커 노드에 나눈다.

한 서버 안에서는 DB가 처리하던 조회, 조인, 트랜잭션, 재배치를 샤딩에서는 직접 설계해야 한다.

샤드 키 없는 쿼리는 모든 샤드에 간다. 파티셔닝에서 `user_id` 조회가 세 파티션을 다 읽던 것과 모양은 같지만, 이번에는 네트워크를 건너 여러 서버에서 결과를 모아야 한다.

서로 다른 샤드에 있는 행을 조인하려면 데이터를 네트워크로 옮겨야 한다. Citus는 같은 분산 컬럼으로 나눈 테이블을 같은 노드에 두는 코로케이션(co-location)으로 조인을 한 노드 안에서 끝내고, 작은 코드 테이블은 모든 워커에 복제하는 참조 테이블(reference table)로 둔다.

여러 샤드에 걸친 쓰기를 원자적으로 하려면 2단계 커밋 같은 장치가 필요하다. Vitess의 기본 모드(Multi)는 샤드마다 따로 커밋해서 원자성이 없다. 중간에 실패하면 일부 샤드에만 반영될 수 있다. 원자적 커밋(TwoPC)은 따로 켜야 한다.

샤드 수를 바꾸는 리샤딩도 무겁다. 파티션도 `REORGANIZE PARTITION`으로 나누거나 합칠 때 행을 복사하지만, 한 서버 안에서 문장 하나로 끝난다. 샤드를 늘리면 데이터를 다른 서버로 복사하면서 쓰기를 계속 받아야 한다. Vitess는 이 일을 VReplication 기반 Reshard 워크플로로 한다.

## 한눈에 비교하면

| 항목 | 파티셔닝 | 샤딩 |
|---|---|---|
| 나뉘는 곳 | 한 서버 안 | 여러 서버 |
| 해결하는 문제 | 큰 테이블의 조회 범위, 오래된 데이터 정리 | 한 서버의 쓰기 처리량, 저장 용량 한계 |
| 애플리케이션 변화 | 쿼리는 그대로. 기본 키 확장, MySQL은 외래 키 불가 | 라우팅 계층이나 코드 변경 필요 |
| 키가 빠진 쿼리 | 모든 파티션 스캔 | 모든 샤드에 요청 |
| 조인, 트랜잭션 | 평소처럼 동작 | 샤드를 넘으면 비싸거나 제한됨 |

## 키는 어떻게 고르나

파티션 키는 주로 시간이다. 조회가 최근 데이터에 몰리고, 지울 때도 오래된 것부터 지우기 때문이다. Hive나 Iceberg 테이블을 `dt`로 나누는 것과 같은 이유다([Hive 파티션과 메타스토어](/posts/hive-partitions-and-metastore/), [Hive와 Iceberg의 파티션 프루닝](/posts/hive-vs-iceberg-partition-pruning/)).

샤드 키로는 오히려 시간이 나쁜 선택이다. 시간 범위로 나누면 오늘 쓰기가 전부 마지막 샤드 하나에 몰린다. 시간을 해시로 퍼뜨리면 이번에는 기간 조회가 모든 샤드로 간다. 샤드 키는 쓰기를 고르게 퍼뜨리면서, 자주 쓰는 쿼리가 한 샤드에서 끝나게 하는 값이어야 한다. 주문이라면 `user_id`가 흔한 후보다. 한 사용자의 주문 목록은 한 샤드에서 끝나고, 사용자 수가 많으니 쓰기도 퍼진다.

두 가지를 같이 쓰기도 한다. 각 샤드 안의 주문 테이블을 다시 월 단위로 파티셔닝하면, 샤딩으로 쓰기를 나누고 파티셔닝으로 오래된 데이터를 버린다.

## 스스로 묻고 답하기

### 테이블이 크면 바로 샤딩해야 하나

먼저 병목이 무엇인지 본다. 읽기가 문제면 인덱스([인덱스와 실행 계획](/posts/db-indexes-and-query-plans/)), 읽기 복제본, 캐시로 풀리는 경우가 많다. 오래된 데이터와 조회 범위가 문제면 파티셔닝으로 충분하다. 쓰기 처리량이나 한 서버의 디스크가 한계일 때 샤딩이 남는다. 샤딩은 조인과 트랜잭션 방식까지 바꾸니 맨 마지막에 꺼낸다.

### Kafka 파티션은 어느 쪽에 가깝나

Kafka 토픽 파티션은 여러 브로커에 흩어지고 키 해시로 파티션이 정해진다는 점에서 샤딩에 가깝다. 같은 키가 같은 파티션에 가야 순서가 지켜지는 것도, 파티션 수를 늘리면 키 배치가 바뀔 수 있는 것도 샤드 키와 같은 고민이다([Kafka 파티션과 순서](/posts/kafka-partitions-and-lag/)).

## 참고 자료

- [MySQL 8.4: Partitioning](https://dev.mysql.com/doc/refman/8.4/en/partitioning.html), [Partitioning Keys, Primary Keys, and Unique Keys](https://dev.mysql.com/doc/refman/8.4/en/partitioning-limitations-partitioning-keys-unique-keys.html), [Restrictions and Limitations](https://dev.mysql.com/doc/refman/8.4/en/partitioning-limitations.html), [Partition Pruning](https://dev.mysql.com/doc/refman/8.4/en/partitioning-pruning.html)
- [PostgreSQL: Table Partitioning](https://www.postgresql.org/docs/current/ddl-partitioning.html)
- [Vitess: Sharding](https://vitess.io/docs/reference/features/sharding/), [Vindexes](https://vitess.io/docs/reference/features/vindexes/), [Reshard](https://vitess.io/docs/reference/vreplication/reshard/), [Distributed Transactions](https://vitess.io/docs/reference/features/distributed-transaction/)
- [Citus: Concepts](https://docs.citusdata.com/en/stable/get_started/concepts.html)

## English summary

Partitioning and sharding both split data, but in different places. Partitioning splits one table inside one database server. The application still sees one table, and the database skips partitions it does not need. In my MySQL 8.4 test, a query on the partition column read one partition, and a query on another column read all three. Dropping an old partition is a cheap way to delete old rows. The cost is that every unique key must include the partition column. Sharding splits data across servers, so it can raise the write and storage limits of one machine. In return, a router must send each query to the right shard, and joins and transactions across shards get harder. I partition first and shard last, because partitioning keeps joins and transactions on one server.
