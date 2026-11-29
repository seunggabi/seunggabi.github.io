---
title: "읽기만 해도 원천을 붙잡는 격리 수준과 MVCC"
date: 2026-11-21 06:03:00 +0900
categories: [Batch & Query, SQL]
tags: [isolation-level, mvcc, mysql, innodb, postgresql, debezium, cdc, concept]
description: "읽기만 하는 긴 추출 트랜잭션이 MVCC에서 옛 버전을 붙잡아 원천을 느리게 만드는 원리와, MySQL과 PostgreSQL의 격리 수준별 동작을 정리한다."
---

원천 MySQL에서 큰 테이블을 한 트랜잭션으로 몇 시간 동안 읽는 추출 잡이 있다. 잡은 `SELECT`만 한다. 그런데 그동안 원천의 `History list length`(아직 지우지 못한 옛 버전 기록의 길이)가 계속 오르고, 같은 테이블을 읽는 서비스 쿼리가 느려진다.

원인은 MVCC(행을 고칠 때 옛 버전을 바로 지우지 않고 남겨 두어, 읽는 쪽이 자기 시점에 맞는 버전을 고르게 하는 방식)에 있다. MVCC에서는 읽기만 하는 트랜잭션도 자기가 볼 옛 버전을 붙잡고 있다. 추출 쿼리가 어느 시점을 보는지, 원천에 무엇을 남기는지 알려면 격리 수준을 알아야 한다.

버전은 MySQL 8.4.13, PostgreSQL 19.0, Debezium 3.7.1 기준이다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| ACID | 원자성, 일관성, 격리성, 지속성. 격리 수준은 이 중 I를 얼마나 느슨하게 할지 정한다 |
| MVCC | 행의 여러 버전을 두고, 읽는 쪽이 자기 스냅샷에 맞는 버전을 고르는 방식 |
| dirty read | 커밋되지 않은 다른 트랜잭션의 값을 읽는 것 |
| non-repeatable read | 같은 행을 두 번 읽었는데 그사이 다른 커밋 때문에 값이 바뀐 것 |
| phantom | 같은 조건으로 두 번 읽었는데 그사이 들어온 행 때문에 결과 집합이 달라진 것 |
| lost update | 둘이 같은 값을 읽고 각자 계산해 쓰면서 한쪽 변경이 덮이는 것 |
| write skew | 둘이 같은 조건을 읽고 서로 다른 행을 바꿔, 각자는 맞지만 합치면 조건이 깨지는 것 |
| snapshot isolation | 트랜잭션이 한 시점의 스냅샷을 읽고, 같은 행을 동시에 바꾸면 나중 쪽이 실패하는 격리 |
| consistent read | InnoDB가 read view와 undo log로 옛 버전을 다시 만들어 잠금 없이 읽는 것 |
| next-key lock | InnoDB의 인덱스 레코드 잠금과 그 앞 gap 잠금을 합친 것. 범위에 새 행이 끼는 것을 막는다 |
| history list length | 아직 purge되지 못한 커밋된 트랜잭션의 undo 목록 길이 |
| xmin horizon | PostgreSQL에서 아직 어떤 스냅샷이 볼 수 있어 VACUUM이 지우지 못하는 가장 오래된 트랜잭션 경계 |

## ANSI 네 단계는 현상 세 개로만 정의돼 있다

SQL 표준은 격리 수준을 네 단계로 나눈다. READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, SERIALIZABLE이다. 나누는 기준은 dirty read, non-repeatable read, phantom 세 현상을 막느냐 하나뿐이다.

1995년 SIGMOD에서 Berenson, Bernstein, Gray 등은 이 정의가 실제로 쓰이는 격리를 제대로 구분하지 못한다고 비판했다. 문제는 두 가지다.

첫째, 표에 빠진 현상이 있다. dirty write(커밋 전 값을 다른 트랜잭션이 덮어쓰는 것), lost update, write skew가 없다. 둘째, 현상의 문장을 좁게 읽느냐 넓게 읽느냐에 따라 같은 수준이 다른 뜻이 된다.

같은 논문은 snapshot isolation도 정의했다. snapshot isolation은 표준의 세 현상을 모두 막지만 write skew는 허용한다. 반대로 잠금(다른 트랜잭션이 같은 행이나 범위를 동시에 건드리지 못하게 거는 표시)으로 구현한 REPEATABLE READ는 phantom을 허용하고 write skew를 막는다.

왜 엇갈리는지 따라가 보면 이렇다. snapshot isolation은 시작 시점의 스냅샷(어느 시점까지 커밋된 변경만 보이도록 고정한 읽기 기준)을 읽으니 새로 들어온 행이 보이지 않는다. 그래서 phantom이 없다. 하지만 충돌 검사는 같은 행을 둘이 고칠 때만 하므로, 서로 다른 행을 고치는 write skew는 통과한다. 잠금 기반 REPEATABLE READ는 읽은 행에 커밋까지 잠금을 걸어 두므로 남이 읽은 행을 고치려는 쪽이 막힌다. 그래서 write skew가 없다. 하지만 아직 없는 행에는 잠금을 걸 수 없어서 새 행이 끼어드는 phantom은 생긴다. 둘은 어느 쪽이 더 강하다고 줄 세울 수 없다.

그래서 같은 이름의 수준도 DB마다 다르게 동작한다. 이름만 보고 "REPEATABLE READ니까 안전하다"고 판단하면 틀린다. 레이크 쪽 Iceberg도 동시 writer의 충돌 검사 수준에 `serializable`과 `snapshot`이라는 이름을 쓰며, 그 검사 항목은 [Iceberg 행 단위 변경 글](/posts/iceberg-row-level-deletes/)에 있다.

## InnoDB REPEATABLE READ는 읽기와 쓰기가 다른 시점을 본다

InnoDB의 기본 수준은 REPEATABLE READ다. 일반 `SELECT`가 옛 버전을 어떻게 찾는지부터 보자.

InnoDB의 행에는 숨은 컬럼이 두 개 있다. 그 행을 마지막으로 바꾼 트랜잭션 번호(`DB_TRX_ID`)와, 바꾸기 직전 버전이 적힌 undo 레코드의 위치(roll pointer, `DB_ROLL_PTR`)다. undo log는 행을 바꾸기 전 값을 적어 둔 기록이다. 롤백과 옛 버전을 다시 만드는 데 쓴다.

읽는 트랜잭션은 read view를 하나 갖는다. read view는 어떤 트랜잭션의 변경이 자기에게 보이는지 적어 둔 목록이고, InnoDB에서 스냅샷 역할을 한다. 읽은 행의 `DB_TRX_ID`가 read view 기준으로 너무 새면, roll pointer를 따라 undo로 한 단계씩 되돌려 보이는 버전을 만든다.

작은 예로 보면 이렇다.

1. 트랜잭션 T가 첫 `SELECT`를 하며 read view를 만든다. 이때 잔액 행은 100이다.
2. 트랜잭션 105가 잔액을 150으로 바꾸고 커밋한다. 행의 `DB_TRX_ID`는 105가 되고, 100은 undo로 간다.
3. T가 다시 읽는다. 105는 T의 read view 뒤에 커밋됐으니 보이지 않는다. T는 roll pointer를 따라가 100을 읽는다.

read view는 `BEGIN` 때가 아니라 트랜잭션의 첫 consistent read(잠금 없이 스냅샷으로 읽는 일반 `SELECT`) 때 만들어진다. `START TRANSACTION WITH CONSISTENT SNAPSHOT`은 그 자리에서 바로 만든다. READ COMMITTED에서는 문장마다 새 스냅샷을 잡는다.

### 쓰기는 스냅샷이 아니라 최신 버전에 적용된다

이 스냅샷은 `SELECT`에만 적용된다. `UPDATE`, `DELETE`, `SELECT ... FOR UPDATE`, `FOR SHARE`는 스냅샷 대신 가장 최근에 커밋된 버전을 읽고 잠근다. 그래서 같은 트랜잭션에서 `SELECT count(*)`가 0을 돌려준 조건으로 `UPDATE`를 하면, 다른 트랜잭션이 막 커밋한 10행이 바뀔 수 있다.

여기서 lost update가 나온다. 일반 `SELECT`로 잔액 100을 읽고, 애플리케이션이 90을 계산해 `UPDATE ... SET balance = 90`을 보낸다고 하자. 그사이 다른 트랜잭션이 150을 커밋했다면 그 150은 에러 없이 90으로 덮인다(DML이 최신 커밋 버전에 적용된다는 동작에서 따라 나오는 추론이다). 막으려면 `SELECT ... FOR UPDATE`로 먼저 잠그거나, `SET balance = balance - 10`처럼 한 문장 안에서 계산해야 한다.

### 범위 잠금이 phantom을 막는 방식

잠그는 범위도 수준에 따라 다르다. REPEATABLE READ에서 unique 인덱스(키 값 순서로 정렬해 둔 별도 구조. 키로 행 위치를 빨리 찾게 한다)를 등호로 찾으면 그 레코드만 잠근다. 범위나 non-unique 인덱스로 찾으면 훑은 범위에 gap 잠금이나 next-key lock을 건다.

gap 잠금은 인덱스 레코드 사이 빈 구간에 거는 잠금이다. 그 구간에 새 행이 들어오지 못하게 한다. next-key lock은 레코드 잠금과 그 바로 앞 gap 잠금을 합친 것이다.

이것이 phantom을 막는 과정은 이렇다. 인덱스에 10과 20만 있을 때 `WHERE id BETWEEN 10 AND 20 FOR UPDATE`를 하면 10, 20 레코드와 그 사이 gap이 잠긴다. 다른 트랜잭션이 15를 넣으려면 그 gap에 insert intention lock(이 gap에 행을 넣겠다는 표시)을 얻어야 한다. 이것이 gap 잠금에 막혀 기다린다. 그래서 같은 범위를 다시 읽어도 15가 끼어들지 않는다.

gap 잠금끼리는 서로 충돌하지 않는다. 막는 대상은 그 gap에 행을 넣으려는 insert intention lock뿐이다. READ COMMITTED는 gap 잠금을 외래 키와 중복 키 검사에만 쓰므로 잠금 읽기에서 phantom이 생길 수 있다. SERIALIZABLE은 `autocommit`이 꺼져 있을 때 일반 `SELECT`를 `SELECT ... FOR SHARE`로 바꿔 잠금으로 막는다.

### MySQL 안에서 ELT를 돌릴 때

ELT를 MySQL 안에서 돌릴 때 걸리는 지점이 하나 더 있다. `INSERT INTO summary SELECT ... FROM orders`나 `CREATE TABLE ... SELECT`에서 `FOR UPDATE`가 없는 `SELECT` 부분은 기본적으로 더 강한 잠금을 쓴다. 그리고 같은 트랜잭션 안에서도 READ COMMITTED처럼 매번 새 스냅샷을 읽는다. 원천 테이블 행에 잠금을 걸지 않으려면 그 세션을 READ COMMITTED로 낮춘다.

## PostgreSQL은 RR에서 스냅샷 격리, SERIALIZABLE에서 SSI다

PostgreSQL의 기본 수준은 READ COMMITTED다. READ UNCOMMITTED를 요청해도 READ COMMITTED로 동작한다.

PostgreSQL은 undo log 대신 테이블 안에 버전을 쌓는다. 행을 고치면 테이블에 새 버전을 쓰고, 옛 버전에는 `xmax`(이 버전을 지우거나 바꾼 트랜잭션 번호)를 남긴다. 읽는 쪽은 각 버전의 트랜잭션 번호를 자기 스냅샷과 비교해 볼 버전을 고른다.

REPEATABLE READ의 스냅샷은 트랜잭션 제어 문이 아닌 첫 문장이 시작될 때 잡힌다. 표준이 허용하는 phantom도 이 수준에서 생기지 않는다. 스냅샷 이후 다른 트랜잭션이 바꾼 행을 고치려 하면 `could not serialize access due to concurrent update`로 실패한다. 애플리케이션은 트랜잭션 전체를 다시 돌려야 한다. snapshot isolation의 규칙대로 lost update를 에러로 바꾸는 것이다.

### SSI는 읽은 범위를 기억해 둔다

SERIALIZABLE은 그 위에 직렬화 이상 검사를 더한 Serializable Snapshot Isolation(SSI)이다. 스냅샷으로 읽는 것은 같고, 누가 무엇을 읽었는지를 따로 기록해 둔다는 점이 다르다.

읽은 범위는 `SIReadLock`이라는 predicate lock(조건에 맞는 행 범위를 가리키는 기록)으로 남긴다. 이름은 잠금이지만 아무것도 막지 않고 deadlock에도 끼지 않는다. 나중에 판정하기 위한 메모다.

판정은 이렇다. 내가 읽은 범위를 남이 고치면 "나는 그 변경 전을 봤다"는 의존이 생긴다. 두 트랜잭션이 서로 상대가 읽은 것을 고쳐서 의존이 고리를 이루면, 어느 쪽을 먼저 실행했다고 봐도 결과가 설명되지 않는다. 그러면 한쪽을 SQLSTATE `40001`로 실패시킨다.

`SERIALIZABLE READ ONLY DEFERRABLE`은 이런 이상이 생길 수 없는 스냅샷을 얻을 때까지 시작을 기다린다. 그 뒤에는 실패 없이 읽는다.

| 일반 `SELECT` 뒤 쓰기 기준 | InnoDB RR (기본) | PG RC (기본) | PG RR | PG SERIALIZABLE |
|---|---|---|---|---|
| non-repeatable read, phantom | 안 생긴다 | 생긴다 | 안 생긴다 | 안 생긴다 |
| lost update (읽고 계산해 쓰기) | 조용히 덮인다 | 조용히 덮인다 | 에러, 재시도 | 에러, 재시도 |
| write skew | 생긴다 | 생긴다 | 생긴다 | `40001`, 재시도 |

write skew는 psql 두 개로 바로 볼 수 있다. 아래는 "당직 의사는 최소 한 명"이라는 규칙을 두 세션이 동시에 깨는 예다.

```sql
-- PostgreSQL 19.0, psql 세션 두 개. 규칙: 당직은 최소 한 명
CREATE TABLE oncall (doctor text PRIMARY KEY, on_duty boolean);
INSERT INTO oncall VALUES ('a', true), ('b', true);

-- 세션 1, 2 모두
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM oncall WHERE on_duty;              -- 둘 다 2를 본다
-- 세션 1
UPDATE oncall SET on_duty = false WHERE doctor = 'a';
-- 세션 2
UPDATE oncall SET on_duty = false WHERE doctor = 'b';
-- 세션 1, 2 차례로
COMMIT;                                                 -- 둘 다 성공, 당직 0명
-- 두 BEGIN을 ISOLATION LEVEL SERIALIZABLE로 바꾸면 한쪽이 실패한다
-- ERROR:  could not serialize access due to read/write dependencies among transactions
```

두 세션은 각자 "당직이 2명이니 내가 빠져도 된다"고 판단하고 서로 다른 행을 고쳤다. 바꾼 행이 달라서 RR의 행 단위 충돌 검사에는 걸리지 않는다. SERIALIZABLE에서는 세션 1이 읽은 b를 세션 2가 고쳤고, 세션 2가 읽은 a를 세션 1이 고쳤다. 의존이 고리를 이루므로 한쪽이 실패한다.

## CDC 스냅샷은 스냅샷 시점과 로그 위치를 맞추는 일이다

로그 기반 CDC는 처음에 테이블 전체를 한 번 읽고(초기 스냅샷), 그 뒤로는 변경 로그를 따라간다. 이때 테이블을 읽은 시점과 스트리밍을 시작할 로그 위치가 같아야 한다. 어긋나면 그 사이 변경이 빠지거나 두 번 들어간다. 스냅샷과 스트림이 이어지는 자리 전체는 [CDC 글](/posts/change-data-capture/)에 있고, 여기서는 그 자리를 격리 수준이 어떻게 만드는지만 본다.

### MySQL 커넥터

Debezium MySQL 커넥터의 기본 `snapshot.locking.mode=minimal`은 이 순서로 돈다.

1. `FLUSH TABLES WITH READ LOCK`으로 쓰기를 막는다.
2. `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`와 `START TRANSACTION WITH CONSISTENT SNAPSHOT`으로 read view를 만든다.
3. binlog 위치와 스키마를 읽고 `UNLOCK TABLES`로 쓰기를 풀어 준다.
4. 같은 트랜잭션에서 테이블을 끝까지 읽은 뒤 트랜잭션을 롤백해 닫는다.

쓰기를 잠깐 막은 상태에서 read view와 binlog(MySQL의 변경 로그) 위치를 함께 잡는 것이 핵심이다. 전역 잠금은 그 둘 사이에 커밋이 끼지 않게 하는 데만 쓰인다. 잠금을 푼 뒤 긴 스캔의 일관성은 REPEATABLE READ의 read view가 맡는다.

Amazon RDS와 Aurora는 전역 읽기 잠금을 허용하지 않는다. 그래서 `LOCK TABLES` 권한으로 테이블 단위 잠금을 건다(소스에서는 `FLUSH TABLES <목록> WITH READ LOCK`). 문제는 `UNLOCK TABLES`가 스냅샷 트랜잭션을 암묵적으로 커밋해 버린다는 점이다. 그래서 이 잠금은 모든 테이블을 다 읽은 뒤에야 풀리고, 스캔 내내 그 테이블에 쓰기가 막힌다.

다른 잠금 방식도 있다.

- 소스에는 Percona Server의 `LOCK TABLES FOR BACKUP`을 쓰는 `minimal_percona` 모드도 있다.
- MySQL 8.4 자체의 백업 잠금 `LOCK INSTANCE FOR BACKUP`(`BACKUP_ADMIN` 권한)은 DML은 허용한다. 파일을 만들거나 이름을 바꾸거나 지우는 작업처럼 스냅샷을 어긋나게 할 작업만 막는다.
- 잠금을 아예 걸지 않는 `none` 모드는 스냅샷 동안 스키마가 안 바뀔 때만 안전하다. 테이블을 복사해 바꾸는 `ALTER TABLE`이 끼면 consistent read는 `ER_TABLE_DEF_CHANGED`로 실패한다.

잠금 없이 청크마다 binlog로 보정하는 방식은 [Flink CDC 증분 스냅샷 글](/posts/flink-cdc-incremental-snapshot/)에 있다.

### PostgreSQL 커넥터

PostgreSQL 커넥터는 복제 슬롯(컨슈머가 어디까지 읽었는지 서버가 기억하고, 그 뒤 WAL을 지우지 않고 남겨 두는 장치)을 쓴다. WAL은 데이터 파일을 고치기 전에 변경 내용을 먼저 순서대로 적는 로그다.

슬롯을 새로 만들면 PostgreSQL은 그 순간의 스냅샷을 내보내 준다. 커넥터는 `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`와 `SET TRANSACTION SNAPSHOT`으로 그 스냅샷을 가져와 테이블을 읽는다. 그래서 슬롯의 시작 LSN(WAL 안의 위치)과 스캔 시점이 정확히 같아진다.

슬롯이 이미 있으면 `snapshot.isolation.mode` 기본값에 따라 `SERIALIZABLE, READ ONLY, DEFERRABLE` 트랜잭션을 연다. `snapshot.locking.mode` 기본값은 `none`이다. `shared`로 바꾸면 `ACCESS SHARE` 테이블 잠금으로 `ACCESS EXCLUSIVE`가 필요한 DDL만 막는다.

어느 쪽이든 큰 테이블의 스냅샷은 몇 시간짜리 트랜잭션 하나다. 그동안 원천은 그 시점의 옛 버전을 지우지 못한다.

## 하이 워터마크의 상한은 열린 트랜잭션이 정한다

증분 적재는 보통 `updated_at`이 지난 실행의 상한(하이 워터마크)보다 큰 행만 읽는다. 이 방식이 긴 트랜잭션의 행을 놓치는 과정과 lookback으로 겹쳐 읽는 방법은 [증분 적재 글](/posts/incremental-load-and-merge/)에 있다.

격리 수준으로 보면 원인은 하나다. 추출 쿼리도 스냅샷을 읽는다. 그래서 이미 시각이 찍혔지만 아직 커밋되지 않은 행은 그 쿼리에 보이지 않는다.

1. 10:00 트랜잭션 A가 시작해 `updated_at = 10:00`인 행을 쓴다. 아직 커밋 전이다.
2. 10:05 추출이 돌며 10:05까지 읽고 상한을 10:05로 기록한다. A의 행은 안 보인다.
3. 10:06 A가 커밋한다. 다음 실행은 10:05 이후만 읽으므로 이 행은 영영 빠진다.

lookback 길이를 추측하는 대신 이번 실행의 상한을 열린 트랜잭션에서 구할 수 있다. PostgreSQL `now()`는 트랜잭션 시작 시각이다. 그래서 아직 커밋되지 않은 행의 `updated_at`은 그 행을 쓴 트랜잭션의 `xact_start`보다 이르지 않다.

그러면 `pg_stat_activity`에서 트랜잭션 중인 세션의 가장 이른 `xact_start`와 현재 시각 중 작은 값을 상한으로 둔다. 그보다 이른 행은 이미 커밋됐거나 롤백된 것으로 볼 수 있다. 위 예에서는 A의 `xact_start`인 10:00이 상한이 되어, 다음 실행이 A의 행을 읽는다. MySQL에서는 `information_schema.innodb_trx`의 가장 이른 `trx_started`가 같은 역할을 한다.

이 추론은 `updated_at`을 DB 서버의 시계로 채울 때만 맞는다. 몇 시간 열린 트랜잭션 하나가 있으면 상한이 그 자리에 멈춰 적재가 늦어진다. 그래도 행을 조용히 빠뜨리는 것보다 원인을 찾기 쉽다.

## 오래 읽는 쿼리는 원천의 정리를 멈춘다

### InnoDB: purge가 멈춘다

InnoDB의 옛 버전은 purge(이제 어떤 스냅샷도 보지 않는 옛 버전과 undo를 지우는 InnoDB 백그라운드 작업)가 치운다. undo는 두 종류다. insert undo는 새 행을 넣은 기록이라 다른 트랜잭션이 볼 옛 버전이 없으므로 커밋하자마자 버린다. update undo는 그 옛 버전이 필요할 수 있는 read view가 하나라도 남아 있으면 버리지 못한다. 지운 행도 실제로는 delete 표시만 남았다가 purge가 undo를 버릴 때 사라진다.

그래서 `mysqldump --single-transaction` 하나, 또는 `autocommit`을 끄고 `COMMIT`을 잊은 `SELECT` 하나가 `SHOW ENGINE INNODB STATUS`의 `History list length`를 키운다. 그 결과가 몇 가지로 나타난다.

- undo 테이블스페이스가 커진다.
- 자주 바뀌는 행을 읽는 쿼리는 더 긴 undo 체인을 거슬러 옛 버전을 만든다. 앞의 잔액 예에서 되돌릴 단계가 1개가 아니라 수천 개가 되는 셈이다.
- 커버링 인덱스(쿼리가 쓰는 컬럼을 모두 담고 있어 테이블을 다시 읽지 않아도 되는 인덱스)도 못 쓰는 경우가 생긴다. 보조 인덱스 레코드에는 버전 정보가 없어서, 레코드가 delete 표시됐거나 더 새 트랜잭션이 그 페이지를 바꿨으면 클러스터드 인덱스(행 전체가 PK 순서로 저장된 인덱스)를 다시 찾아 버전을 확인한다.

읽기만 하는 트랜잭션도 자주 커밋하라는 이유다.

### PostgreSQL: VACUUM이 멈춘다

PostgreSQL에서는 같은 일이 테이블 bloat(지우지 못한 옛 행 버전이 쌓여 테이블이 부푸는 것)로 나타난다. VACUUM(어떤 스냅샷도 볼 수 없게 된 옛 행 버전을 치우는 PostgreSQL 작업)은 아직 누군가 볼 수 있는 버전은 지우지 못한다. 그 경계를 잡아 두는 것은 세 가지다.

- `pg_stat_activity`의 `backend_xmin`이 오래된 세션
- 오래 커밋하지 않은 prepared transaction(2단계 커밋의 준비만 하고 끝나지 않은 트랜잭션)
- `pg_replication_slots`의 `xmin`이나 `catalog_xmin`이 오래된 슬롯

멈춘 CDC 커넥터의 논리 복제 슬롯은 WAL을 붙잡고, `catalog_xmin`으로 시스템 카탈로그의 정리도 잡는다. 긴 트랜잭션을 끊어 주는 `idle_in_transaction_session_timeout`과 `transaction_timeout`은 기본값이 둘 다 0이라 꺼져 있다.

### standby로 보내도 공짜는 아니다

분석 쿼리를 standby로 보내도 비용이 사라지지 않는다. standby는 primary의 VACUUM 기록을 재생한다. 그 기록이 지우려는 행을 standby 쿼리가 보고 있으면 둘이 부딪히고, `max_standby_streaming_delay`가 지난 뒤 쿼리가 취소된다.

`hot_standby_feedback`을 켜면 standby가 자기가 보는 시점을 primary에 알린다. 취소는 사라지는 대신 primary의 정리가 늦어진다. 그래도 같은 쿼리를 primary에서 돌린 것보다 나쁘지는 않다.

시점 하나로 맞출 필요가 없는 추출이면 PK 범위로 잘라 청크마다 짧은 트랜잭션으로 읽는 편이 원천에 남기는 것이 적다.

## 지우고 넣는 지표 배치에서는

[서비스 지표 배치 글](/posts/pyspark-indicator-batch/)의 공용 MySQL 코드는 unique 키로 겹치는 행을 먼저 지우고 넣었다. 같은 날짜를 다시 돌려도 행이 두 번 들어가지 않게 하려는 것이다. 그 테이블은 [지표 대시보드 API 글](/posts/metrics-dashboard-api/)의 API가 읽었다. 이런 지우고 넣기에서 격리 수준이 정하는 것은 두 가지다.

하나는 읽는 쪽이 중간 상태를 보느냐다. 두 문장을 한 트랜잭션으로 묶으면 대시보드 쿼리는 READ COMMITTED 이상에서 지우기 전이나 넣은 뒤만 본다. 각각 autocommit이면 그 사이에 빈 날짜를 볼 수 있다.

다른 하나는 같은 날짜를 두 job이 동시에 다시 돌릴 때다. REPEATABLE READ에서 아직 행이 없는 범위를 지우는 두 `DELETE`는 같은 gap에 잠금을 나눠 갖는다. gap 잠금끼리는 충돌하지 않기 때문이다. 이어서 두 `INSERT`가 그 gap에 넣으려 하면, 각자 상대의 gap 잠금을 기다리게 되어 deadlock이 될 수 있다(gap 잠금과 insert intention lock의 규칙에서 따라 나오는 추론이다). 날짜 범위 하나를 job 하나가 맡아 차례로 돌면 이 경합은 생기지 않는다.

## 참고 자료

- [MySQL 8.4, Transaction Isolation Levels](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html), [Consistent Nonlocking Reads](https://dev.mysql.com/doc/refman/8.4/en/innodb-consistent-read.html), [Locking Reads](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html), [InnoDB Locking](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html)
- [MySQL 8.4, InnoDB Multi-Versioning](https://dev.mysql.com/doc/refman/8.4/en/innodb-multi-versioning.html), [Purge Configuration](https://dev.mysql.com/doc/refman/8.4/en/innodb-purge-configuration.html), [LOCK INSTANCE FOR BACKUP](https://dev.mysql.com/doc/refman/8.4/en/lock-instance-for-backup.html)
- [PostgreSQL 19, Transaction Isolation](https://www.postgresql.org/docs/19/transaction-iso.html), [Routine Vacuuming](https://www.postgresql.org/docs/19/routine-vacuuming.html), [Client Connection Defaults](https://www.postgresql.org/docs/19/runtime-config-client.html), [Hot Standby](https://www.postgresql.org/docs/19/hot-standby.html)
- [Debezium 3.7, MySQL connector](https://debezium.io/documentation/reference/stable/connectors/mysql.html), [PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- Debezium 3.7.1.Final 소스: [BinlogSnapshotChangeEventSource.java](https://github.com/debezium/debezium/blob/v3.7.1.Final/debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/BinlogSnapshotChangeEventSource.java), [PostgresSnapshotChangeEventSource.java](https://github.com/debezium/debezium/blob/v3.7.1.Final/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/PostgresSnapshotChangeEventSource.java)
- Berenson et al., [A Critique of ANSI SQL Isolation Levels](https://arxiv.org/abs/cs/0701157), SIGMOD 1995

## English summary

Isolation levels with the same name behave differently. InnoDB REPEATABLE READ reads a snapshot but runs DML and locking reads against the latest committed rows, so a read-then-write silently loses updates. PostgreSQL REPEATABLE READ is snapshot isolation that fails the second writer, and SERIALIZABLE adds SSI checks for write skew. For data pipelines this decides how a CDC snapshot lines up with the log position, why a watermark query misses rows stamped but not yet committed, and why one long read transaction stops InnoDB purge or PostgreSQL VACUUM on the source. In my metric batches at a music service, the shared MySQL writer deleted rows by unique key and inserted them again, a design that keeps reruns simple as long as one job owns a date range at a time.
