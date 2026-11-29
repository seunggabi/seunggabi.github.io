---
title: "Trino는 쿼리를 어떻게 쪼개 메모리로 흘려보내는가"
date: 2026-11-21 05:21:00 +0900
categories: [Batch & Query, Trino·Athena]
tags: [trino, athena, query-engine, dynamic-filtering, fault-tolerant-execution, cost-based-optimizer, concept]
description: "Trino가 쿼리를 stage 트리로 쪼개 워커에 나눠 주고 메모리로 흘려보내는 실행 모델을 설명하고, 동적 필터링과 fault-tolerant 실행이 Athena에서 갖는 의미를 다룬다."
---

Athena에서 큰 윈도 함수나 조인이 `Query exhausted resources at this scale factor`로 실패할 때가 있다. 그리고 같은 쿼리가 조인 순서만 바꾸면 통과하기도 한다. 둘 다 Trino의 실행 모델에서 나온다.

Trino는 쿼리를 stage 트리로 쪼개 워커에 나눠 준다. stage 사이 데이터는 중간 파일 없이 메모리 버퍼로 흘려보낸다. 그래서 빠르다. 같은 이유로, 메모리가 모자라거나 노드 하나가 죽으면 쿼리 전체가 실패한다.

Athena가 무엇을 읽느냐로 요금이 정해지는 이야기는 [Athena 스캔 비용 글](/posts/athena-scan-and-cost/)에, 파일 통계로 건너뛰는 단계는 [컬럼 파일과 프루닝 글](/posts/columnar-files-and-pruning/)에 적었다. 여기서는 읽은 데이터가 엔진 안에서 어떻게 움직이는지를 다룬다.

버전은 Trino 484(2026-10-15 릴리스)와 Athena 엔진 버전 3 기준이다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| coordinator | SQL을 파싱하고 계획을 세우고 워커에 일을 나눠 주는 서버. 클라이언트는 여기에 붙는다 |
| worker | task를 실행하고 커넥터로 데이터를 읽고 다른 워커와 중간 데이터를 주고받는 서버 |
| connector, catalog | 데이터 소스용 어댑터와, 그 커넥터에 설정을 붙여 이름을 준 것 |
| stage | 분산 계획의 한 층. 코디네이터 쪽 모델이고 트리를 이룬다 |
| task, split | stage를 워커에서 실행하는 단위와, task가 처리하는 데이터 조각 |
| driver, operator | task 안의 가장 작은 병렬 단위와, 그 안에 이어진 scan, filter 같은 연산 |
| exchange | stage 사이에서 노드 간 데이터를 옮기는 장치 |
| retry-policy | `NONE`, `QUERY`, `TASK`. `TASK`는 중간 데이터를 exchange manager 저장소에 쓴다 |
| pushdown | 필터, 컬럼 선택, LIMIT, 집계를 커넥터나 원본 시스템에 넘기는 것 |
| dynamic filtering | 조인 build 쪽 키 값으로 probe 쪽 스캔을 실행 중에 줄이는 것 |
| CBO | 테이블 통계로 조인 순서와 분산 방식을 고르는 비용 기반 최적화 |

## 누가 무엇을 하나: 코디네이터와 워커, 커넥터와 카탈로그

클러스터에는 코디네이터 하나와 워커 여럿이 있다. 코디네이터는 계획과 스케줄링을 맡고, 데이터를 읽고 계산하는 것은 워커다.

데이터 소스는 커넥터로 붙는다. 카탈로그는 커넥터 하나에 접속 설정을 붙인 것이고, 이름은 설정 파일 이름에서 온다. 예를 들어 `etc/catalog/lake.properties`에 `connector.name=iceberg`와 `iceberg.catalog.type=glue`를 두면 카탈로그 이름은 `lake`가 된다. 테이블은 `lake.analytics.events`처럼 카탈로그, 스키마, 테이블 순으로 부른다.

같은 쿼리 안에서 `lake`의 Iceberg 테이블과 PostgreSQL 카탈로그의 테이블을 조인할 수 있다. Trino에는 자체 저장소가 없고, 데이터는 모두 커넥터 너머에 있다.

## 쿼리는 어떻게 쪼개지나: stage, task, split, driver

쿼리는 네 단계로 쪼개진다. 큰 것부터 stage(분산 계획의 한 층), task(stage를 워커 하나에서 실행하는 단위), split(task가 처리하는 데이터 조각), driver(task 안에서 병렬로 도는 가장 작은 실행 단위) 순서다.

`EXPLAIN (TYPE DISTRIBUTED)`로 보면 fragment 하나가 stage 하나다. 아래는 Trino 문서의 예시를 줄인 것이다. 지역별로 나라 수를 세는 쿼리이고, 아래에서 위로 읽는다.

```text
Fragment 0 [SINGLE]
    └─ RemoteSource[1]
Fragment 1 [HASH]
    Aggregate(FINAL)[regionkey]
    └─ LocalExchange[HASH][$hashvalue] ("regionkey")
       └─ RemoteSource[2]
Fragment 2 [SOURCE]
    Output partitioning: HASH [regionkey][$hashvalue_10]
    └─ Aggregate(PARTIAL)[regionkey]
       └─ TableScan[tpch:nation:sf0.01, grouped = false]
```

흐름은 세 단계다.

1. 맨 아래 SOURCE stage(Fragment 2)가 커넥터에서 데이터를 읽는다. 코디네이터가 커넥터에 테이블의 split 목록을 묻고, 어느 task가 어느 split을 처리하는지 추적한다. 이 stage는 읽은 만큼 부분 집계를 한다.
2. 부분 집계 결과를 `regionkey` 해시로 나눠 위 stage로 보낸다. 같은 `regionkey`는 늘 같은 task로 간다. `RemoteSource[2]`가 다른 stage에서 데이터를 받는 자리다.
3. HASH stage(Fragment 1)가 최종 집계를 하고, SINGLE stage(Fragment 0)가 결과를 하나로 모은다.

stage는 워커에서 직접 돌지 않는다. stage는 코디네이터가 들고 있는 계획일 뿐이다. 워커에서 도는 것은 stage를 구현한 task이고, task 하나는 driver 여러 개를 병렬로 돌린다. driver는 scan, filter 같은 operator 인스턴스를 이어 붙인 것으로, 입력 하나와 출력 하나를 가진 가장 작은 병렬 단위다.

## stage 사이 데이터는 어디에 있나: 파일 없이 메모리로 흐른다

task는 결과를 자기 output buffer(내보낼 데이터를 잠시 담는 메모리 버퍼)에 넣는다. 다음 stage의 task는 exchange client로 그 버퍼에서 데이터를 당겨 간다. 그 사이에 파일은 없다.

stage들은 동시에 돌면서 데이터를 메모리로 주고받는다. 기본 실행 정책 `query.execution-policy=phased`는 stage 사이 의존 때문에 막히지 않도록 순서를 맞춰 스케줄한다.

Spark는 다르다. Spark의 셔플은 map task가 결과를 메모리에 두다가 넘치면, 대상 파티션 순으로 정렬해 로컬 디스크 파일로 쓴다. 다음 stage의 reduce task가 그 블록을 읽는다. Exchange마다 셔플이 생긴다는 점은 [Spark 셔플 글](/posts/spark-shuffle-and-skew/)에 있다.

| | Trino 기본 (`retry-policy=NONE`) | Trino `retry-policy=TASK` | Spark |
|---|---|---|---|
| stage 사이 데이터 | 메모리 버퍼에서 바로 가져간다 | exchange manager 저장소에 쓴다 | 로컬 디스크의 셔플 파일 |
| 노드 하나 실패 | 쿼리 실패 | 그 task만 다시 실행 | 잃은 셔플 출력을 lineage로 다시 계산 |

표의 lineage는 데이터가 어떤 연산으로 만들어졌는지 적어 둔 기록이다. Spark는 이를 따라 잃은 부분만 다시 계산한다.

Trino는 중간 결과를 남기지 않으니 stage 사이의 디스크 쓰기와 읽기가 빠진다. 대신 중간 상태가 어디에도 없다. 노드 하나가 자원 부족이나 장애로 빠지면, 그 노드 버퍼에 있던 데이터를 다시 만들 방법이 없어 쿼리를 처음부터 다시 돌려야 한다.

## 메모리는 얼마까지 쓰나: 한도를 넘으면 쿼리가 죽는다

메모리를 많이 쓰는 곳은 셋이다. 조인의 build 쪽 해시 테이블, `GROUP BY` 키가 많은 집계, 파티션이 큰 윈도 함수다. Trino는 이 메모리에 한도를 건다.

- `query.max-memory`(기본 20GB)는 쿼리 하나가 클러스터 전체에서 쓰는 user memory(조인, 집계처럼 쿼리 연산이 직접 쓰는 메모리)의 상한이다.
- `query.max-memory-per-node`(기본 힙 최대치의 30%)는 노드 하나에서 쓰는 user memory의 상한이다.
- `query.max-total-memory`는 revocable memory(spill 등으로 필요하면 되돌려받을 수 있는 메모리)까지 포함한 상한이고, 기본이 `query.max-memory`의 두 배다.
- `memory.heap-headroom-per-node`(기본 30%)는 Trino가 추적하지 않는 할당을 위해 힙에 남겨 두는 몫이다.

한도를 넘으면 `EXCEEDED_GLOBAL_MEMORY_LIMIT`와 `Query exceeded distributed user memory limit of 20GB` 같은 메시지로 쿼리가 끝난다.

메모리가 모자랄 때 디스크로 내리는 spill도 있다. 조인, 집계, `ORDER BY`, 윈도 함수가 지원한다. 하지만 `spill-enabled` 기본값은 `false`이고, Trino 484에서 spill은 레거시 기능이다. 대신 `TASK` retry policy와 exchange manager가 권장된다.

Athena에서도 노드가 디스크로 내릴 수는 있지만 느려지고, 실패를 막기에 부족할 수 있다. [연말 결산 글](/posts/year-end-recap-spark/)의 사용자별 `RANK()` 같은 쿼리를 Athena로 옮긴다면, 윈도가 다루는 행을 메모리에 들고 있어야 한다는 점이 먼저 걸린다.

## 노드가 죽어도 이어 가려면: fault-tolerant execution은 중간 데이터를 밖에 쓴다

앞 절에서 본 문제는 중간 데이터가 노드 메모리에만 있다는 것이었다. 노드가 죽으면 그 데이터도 사라지니, 실패한 task 하나만 다시 돌리고 싶어도 그 task가 읽을 입력이 없다. fault-tolerant execution은 이 중간 데이터를 노드 밖 저장소(S3 같은)에 써 둔다. 그러면 task가 죽어도 다른 노드가 같은 입력을 저장소에서 다시 읽어 그 task만 다시 돌릴 수 있다. 이 저장소를 맡는 것이 exchange manager다.

재시도 방식은 `retry-policy`로 고른다. 기본값은 `NONE`이다.

- `QUERY`는 실패하면 쿼리 전체를 다시 돌린다. 작은 쿼리가 많은 클러스터에 맞는다. 다만 클라이언트에 결과를 보내던 중에 다시 돌리면 이미 보낸 결과가 겹치니, Trino는 결과를 버퍼에 잡아 두고 보낸다. exchange manager 없이 `QUERY`를 쓰면 이 버퍼(`exchange.deduplication-buffer-size`, 기본 32MB)를 넘는 결과의 쿼리는 보호되지 않는다.
- `TASK`는 실패한 task만 다시 돌린다. 위 이유로 exchange manager가 반드시 필요하다.

아래 설정은 `TASK` 재시도를 켜고, 중간 데이터를 S3 버킷에 쓰게 한다. 메모리가 모자랄 때 어떤 task를 죽일지 정하는 low-memory killer 정책도 함께 바꾼다.

```properties
# etc/config.properties (Trino 484)
retry-policy=TASK
task.low-memory-killer.policy=total-reservation-on-blocked-nodes
# etc/exchange-manager.properties, 코디네이터와 모든 워커에 둔다
exchange-manager.name=filesystem
exchange.base-directories=s3://exchange-spooling-bucket
exchange.s3.region=ap-northeast-2
```

재시도 횟수는 `query-retry-attempts`, `task-retry-attempts-per-task` 모두 기본 4회다. `TASK`에서는 앞 절의 노드별, 클러스터 메모리 한도가 적용되지 않는다. 노드의 가용 메모리를 넘겨 실패한 task는 노드 전체 할당을 요청하며 다시 시작된다.

비용은 지연이다. 모든 중간 데이터를 저장소에 쓰고 다시 읽으니, 짧은 쿼리가 많으면 지연이 늘어난다. 그래서 큰 배치 쿼리용 `TASK` 클러스터를 따로 두는 편이 권장된다. Hive, Iceberg, Delta Lake와 MySQL, PostgreSQL 같은 일부 JDBC 커넥터는 지원한다. 지원하지 않는 커넥터는 `does not support query retries`로 실패한다.

## 커넥터가 받아 가는 일은 무엇인가: pushdown

pushdown은 Trino가 할 일을 커넥터나 원본 시스템에 넘겨, 애초에 덜 읽게 하는 것이다.

필터는 컬럼별 값 범위로 바뀌어 커넥터에 넘어간다. Trino는 이 범위를 TupleDomain이라는 구조로 표현한다. 예를 들어 `WHERE dt >= '2026-11-01' AND country IN ('KR', 'JP')`는 "dt는 2026-11-01 이상, country는 KR 또는 JP"라는 컬럼별 범위 묶음이 된다. 커넥터는 이 범위로 파티션과 파일을 건너뛴다.

TupleDomain은 컬럼 하나의 값 범위만 담을 수 있다. 그래서 `date(from_unixtime(ts)) = DATE '2026-11-01'`처럼 컬럼에 함수가 씌워진 조건은 대개 커넥터로 넘어가지 못한다. Trino가 데이터를 읽은 뒤 직접 평가한다. [Superset epoch_us 글](/posts/superset-epoch-us/)에서 원본 BIGINT 컬럼에 필터를 남긴 이유가 이것이다.

컬럼 쪽 pushdown도 둘 있다. projection pushdown은 쿼리에 나온 컬럼만 `TableScan`에 남긴다. dereference pushdown은 `ROW` 타입 안의 필드 하나만 읽는다.

LIMIT, 집계, 조인, top N(`ORDER BY ... LIMIT N`) pushdown은 커넥터마다 다르다. Trino 484 소스 기준으로 정리하면 이렇다.

- Hive 커넥터 메타데이터는 필터와 projection만 받는다.
- Iceberg 커넥터는 여기에 LIMIT을 더 받는다. 단, 파티션으로 처리하지 못한 필터가 남아 있으면 받지 않는다.
- 집계, 조인, LIMIT, top N을 모두 구현한 것은 PostgreSQL, MySQL 같은 JDBC 계열의 공통 메타데이터다. 함수별 지원은 커넥터마다 다르다.

그래서 S3 위 Hive, Iceberg 테이블의 `count(*)`나 `GROUP BY`는 워커가 계산한다. PostgreSQL 카탈로그에서는 같은 쿼리가 원본 DB로 넘어갈 수 있다. 넘어가면 계획에 `Aggregate` 노드가 없고 `TableScan` 안에 함수가 들어간다. top N이 넘어가면 `TableScan`에 `sortOrder=`와 `limit=`가 붙는다.

## 조인하면서 덜 읽으려면: dynamic filtering

해시 조인은 두 쪽으로 나뉜다. 오른쪽(build) 테이블을 먼저 읽어 조인 키로 해시 테이블을 만들고, 왼쪽(probe) 테이블을 흘려보내며 해시 테이블에서 짝을 찾는다.

dynamic filtering은 이 순서를 이용한다. build 쪽을 다 읽으면 조인 키에 어떤 값이 있는지 알게 된다. 그 값 목록을 probe 쪽 스캔의 조건으로 넣으면, 짝이 없을 행은 읽기 전에 버릴 수 있다. 단계로 나누면 이렇다.

1. build 쪽 task가 해시 테이블을 만들면서 조인 키 값을 모은다.
2. 모은 값을 probe 쪽 스캔 operator에 조건으로 넘긴다. 워커는 그 값에 없는 행을 읽자마자 버린다.
3. 코디네이터도 이 값을 받는다. probe 쪽 split을 나열할 때 걸러, Hive 커넥터에서는 조인으로 버려질 파티션을 아예 읽지 않는다. 이걸 dynamic partition pruning이라고 한다.

아래 쿼리가 예다. `events`는 `dt`로 파티셔닝된 큰 테이블이고, `dim_date`는 날짜마다 한 행인 작은 테이블이다.

```sql
-- Trino 484. events는 dt로 파티셔닝, dim_date는 작은 테이블
SELECT d.dt, count(*)
FROM lake.analytics.events e
JOIN lake.analytics.dim_date d ON e.dt = d.dt
WHERE d.is_holiday
GROUP BY d.dt;
```

WHERE에는 `events` 조건이 없다. 하지만 `dim_date`에서 휴일인 `dt` 값이 모이면, `events` 스캔은 그 날짜 파티션만 연다. 1년 중 휴일이 15일이면 365개 파티션 중 15개만 읽는다.

dynamic filtering은 기본으로 켜져 있다(`enable-dynamic-filtering`). inner와 right 조인의 `=`, `<`, `<=`, `>`, `>=`, `IS NOT DISTINCT FROM` 조건과 `IN` semi-join에서 동작한다. build 쪽 고유값이 너무 많아 한도를 넘으면, 값 목록 대신 최솟값과 최댓값 범위로 바뀐다.

필터가 늦게 오면 효과가 없다. 그래서 Iceberg 커넥터는 split을 만들기 전에 필터를 최대 `iceberg.dynamic-filtering.wait-timeout`(기본 1s) 기다린다. `EXPLAIN`에서는 조인 노드의 `dynamicFilterAssignments`와 probe 쪽 `ScanFilterProject`의 `dynamicFilters`로 확인한다.

## 조인 순서는 누가 정하나: 통계가 있을 때만 바뀐다

조인 순서와 분산 방식은 CBO가 고른다. 분산 방식은 둘이다. broadcast는 작은 테이블을 모든 워커에 복사하고, partitioned는 양쪽을 조인 키 해시로 나눠 같은 키끼리 같은 워커에 모은다. `join_reordering_strategy`와 `join_distribution_type`의 기본값은 둘 다 `AUTOMATIC`이다. 통계로 비용을 계산해 이 둘을 고른다.

한도도 있다. 한 번에 재배치하는 조인은 `optimizer.max-reordered-joins` 기본 8개까지다. broadcast할 테이블 크기 상한은 `join-max-broadcast-table-size` 기본 100MB다.

통계가 없거나 비용을 계산하지 못하면 `ELIMINATE_CROSS_JOINS`로 물러난다. cross join만 없애고, 쓴 순서를 대체로 따르며, 분산은 partitioned가 된다. `EXPLAIN`에 `Estimates: {rows: ? ...}`처럼 물음표가 보이면 추정이 없다는 뜻이다. Spark도 broadcast 여부를 추정 크기로 정한다는 점은 [Spark 조인 전략 글](/posts/spark-join-strategies/)과 같다.

통계는 커넥터가 준다. Hive 커넥터는 쓸 때 행 수, 파일 수 같은 기본 통계를 항상 모은다. `hive.collect-column-statistics-on-write`(기본 `true`)로 컬럼별 null 수와 고유값 수도 모은다.

Iceberg 커넥터는 쓸 때(`iceberg.extended-statistics.collect-on-write`, 기본 `true`)와 `ANALYZE`로 컬럼 통계를 모은다. 고유값 수는 theta sketch(고유값 개수를 근사로 담는 작은 자료 구조)로 계산해 Puffin 통계 파일(Iceberg가 통계를 담는 파일 형식)에 남긴다. 조인 키와 필터, `GROUP BY` 컬럼만 골라 `ANALYZE t WITH (columns = ARRAY['user_id'])`로 돌릴 수 있다.

## Athena 엔진 버전 3은 무엇이 다른가

Athena 엔진 버전 3은 Trino와 Presto 프로젝트를 계속 통합하는 방식으로 만든다. Athena 엔진 버전 3 페이지에는 대응하는 Trino 릴리스 번호가 없다. SQL 연산자와 함수의 전체 목록은 Trino 문서로 연결되고, Athena가 설명하는 build, probe 해시 조인도 위와 같은 모델이다.

| | Trino 484 직접 운영 | Athena 엔진 버전 3 |
|---|---|---|
| 데이터 소스 | Trino 커넥터 | Trino 커넥터 미지원, Athena Federated Query |
| 실패 처리 | `retry-policy` 선택 | fault-tolerant execution 미지원 |
| 메모리 | `query.max-memory` 등을 설정 | 사용자 설정 없음, 넘치면 `Query exhausted resources at this scale factor` |
| CBO 통계 | 커넥터 통계, `ANALYZE` | Glue Data Catalog 컬럼 통계 (Hive, Iceberg 테이블만) |
| dynamic filtering | 기본 켜짐 | 사용, 버전 3에서 equality right join까지 |

표에서 Athena Federated Query는 Lambda로 만든 커넥터를 통해 S3 밖 원천을 읽는 Athena 기능이다.

Athena에서 조인 순서가 왜 중요할까. Athena는 테이블 데이터를 직접 관리하지 않는다. 그래서 통계가 없으면 첫 테이블을 크다고, 두 번째를 작다고 가정할 때가 많다. 통계를 만들지 않았다면 큰 테이블을 `JOIN` 왼쪽(probe)에, 작은 테이블을 오른쪽(build)에 쓴다. 반대로 쓰면 큰 테이블로 해시 테이블을 만들다 메모리 한도에 걸린다. 첫 문단의 "순서만 바꾸면 통과하는" 쿼리가 이 경우다.

Glue에서 통계를 만들면 Iceberg 테이블에는 `use_iceberg_statistics=true` 속성이 붙고, Hive 테이블은 만든 통계를 항상 쓴다. 결과가 클라이언트로 넘어오는 경로에서 생긴 문제는 [PyAthena 복합 타입 글](/posts/pyathena-complex-types/)에 있다.

## 참고 자료

- Trino 484: [Release notes](https://trino.io/docs/current/release.html), [Concepts](https://trino.io/docs/current/overview/concepts.html), [EXPLAIN](https://trino.io/docs/current/sql/explain.html), [Query management properties](https://trino.io/docs/current/admin/properties-query-management.html), [Resource management properties](https://trino.io/docs/current/admin/properties-resource-management.html)
- Trino 484: [Fault-tolerant execution](https://trino.io/docs/current/admin/fault-tolerant-execution.html), [Spill to disk](https://trino.io/docs/current/admin/spill.html), [Spilling properties](https://trino.io/docs/current/admin/properties-spilling.html)
- Trino 484: [Pushdown](https://trino.io/docs/current/optimizer/pushdown.html), [Dynamic filtering](https://trino.io/docs/current/admin/dynamic-filtering.html), [Cost-based optimizations](https://trino.io/docs/current/optimizer/cost-based-optimizations.html), [Optimizer properties](https://trino.io/docs/current/admin/properties-optimizer.html), [Hive connector](https://trino.io/docs/current/connector/hive.html), [Iceberg connector](https://trino.io/docs/current/connector/iceberg.html)
- Trino 소스: [IcebergMetadata.java](https://github.com/trinodb/trino/blob/master/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergMetadata.java), [HiveMetadata.java](https://github.com/trinodb/trino/blob/master/plugin/trino-hive/src/main/java/io/trino/plugin/hive/HiveMetadata.java), [DefaultJdbcMetadata.java](https://github.com/trinodb/trino/blob/master/plugin/trino-base-jdbc/src/main/java/io/trino/plugin/jdbc/DefaultJdbcMetadata.java), [ExceededMemoryLimitException.java](https://github.com/trinodb/trino/blob/master/core/trino-main/src/main/java/io/trino/ExceededMemoryLimitException.java)
- [Spark 4.3 RDD Programming Guide: Shuffle operations](https://spark.apache.org/docs/latest/rdd-programming-guide.html#shuffle-operations)
- Athena: [Athena engine version 3](https://docs.aws.amazon.com/athena/latest/ug/engine-versions-reference-0003.html), [Optimize queries](https://docs.aws.amazon.com/athena/latest/ug/performance-tuning-query-optimization-techniques.html), [Cost-based optimizer](https://docs.aws.amazon.com/athena/latest/ug/cost-based-optimizer.html)

## English summary

Trino splits a query into a tree of stages, runs each stage as tasks on workers, and each task processes splits with parallel drivers made of operators. By default, stages pass data through in-memory output buffers instead of writing shuffle files like Spark. Queries return fast, but a node failure or a memory limit such as `query.max-memory` ends the whole query. Fault-tolerant execution with `retry-policy=TASK` and an exchange manager spools that data to S3, so a single failed task can be retried; spill to disk is now legacy. Pushdown, dynamic filtering, and statistics-based join reordering decide how much data reaches the workers. Athena engine version 3 runs the same model without fault-tolerant execution or user memory settings. My Superset `epoch_us` change kept the filter on the raw column for this reason: it gave up a more readable expression for a range the connector can push down.
