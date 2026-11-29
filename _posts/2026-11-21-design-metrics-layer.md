---
title: "어느 화면에서나 같은 매출을 내는 지표 계층"
date: 2026-11-21 06:33:00 +0900
categories: [System Design, Semantic Layer]
tags: [semantic-layer, metricflow, metrics, trino, caching, row-level-security, system-design]
description: "매출 같은 지표가 대시보드, 노트북, API마다 다르게 나오는 문제를 지표 계층으로 푸는 설계로, 조인 경로와 캐시, 권한, 정의 변경을 다룬다."
mermaid: true
---

재무 대시보드의 지난달 매출, 노트북에서 다시 뽑은 매출, 주문 API가 내는 매출이 서로 다르다. 셋 다 SQL은 맞게 돌았다. 누구는 환불을 뺐고, 누구는 주문 항목에 주문을 조인하다 배송비를 여러 번 더했다.

지표 계층은 "매출", "활성 사용자", "전환율"의 정의를 한 곳에 코드로 두고, 모든 소비자가 그 정의에서 SQL을 받게 하는 구조다. 어려운 곳은 정의를 모으는 일 그 다음이다. 조인 경로, 더할 수 없는 지표, 캐시 무효화, 권한, 그리고 정의가 바뀔 때의 과거 숫자다.

기준: MetricFlow 0.214(dbt Core 1.12), Cube Core 1.8, Trino 484, Superset 6.1과 7.0 RC (2026-11).

## 요구사항과 규모 가정

기능 요구사항은 다섯 가지다.

1. 지표를 정의한다. 정의에는 measure(집계할 값, 예: 금액 합계), dimension(묶는 기준, 예: 국가), entity(테이블끼리 잇는 조인 키), 시간 grain(일, 주, 월 같은 묶는 단위), 기본 필터가 들어간다. 정의는 Git 리뷰를 거쳐 버전으로 배포한다.
2. 지표 이름, 묶을 차원, grain, 필터를 받으면 엔진용 SQL을 만든다.
3. BI 도구는 SQL로, 서비스와 노트북은 HTTP API로 같은 정의를 쓴다.
4. 사용자마다 볼 수 있는 행을 정의와 상관없이 제한한다.
5. 정의를 바꾸면 영향받는 대시보드와 과거 값 차이를 알린다.

비기능 요구사항도 다섯 가지다. 대시보드 쿼리는 p95(100번 중 95번째로 느린 응답) 2초 안에 끝난다. 같은 입력 데이터와 같은 정의 버전이면 어느 경로로 물어도 같은 숫자가 나온다. 원천이 갱신되면 15분 안에 캐시에 반영된다. 원천 팩트는 3년 보관한다. 엔진 스캔량은 원천 전체 스캔보다 몇 자릿수 줄인다. 아래 숫자는 가정이다.

| 항목 | 값 | 계산 |
|---|---|---|
| 정의 | 지표 300개, semantic model 40개, 변경 PR 주 20건 | |
| 대시보드 쿼리 | 24만/일, 피크 13.3/s | 조회 3만 × 차트 8개, 09시 한 시간에 20%: 48,000 ÷ 3,600 |
| API, 노트북 쿼리 | 50만/일, 평균 5.8/s, 피크 17.4/s | 500,000 ÷ 86,400 = 5.79, 피크 3배 |
| 합계 피크, 엔진 도달 | 약 31/s, 3.1/s | 13.3 + 17.4 = 30.7, 결과 캐시 적중 90% |
| 원천 이벤트 팩트 | 1억 행/일, 8 GB/일, 연 2.9 TB | 행당 80 B(Parquet), 8 × 365 = 2,920 GB |
| 30일 쿼리를 원천에서 | 쿼리당 240 GB, 하루 17.8 PB | 8 GB × 30일, 전체 74만 × 미적중 10% = 7.4만 × 240 GB |
| 일 롤업 | 3만 행/일, 최대 69 MB/일, 연 최대 25 GB | 국가 20 × 플랫폼 3 × 채널 10 × 카테고리 50, measure 30개 × 8 B = 7.2 MB, HLL 스케치 행당 최대 2 KB(4,096 버킷 × 4비트) = 61 MB |
| 결과 캐시 | 약 400 MB | 하루 고유 쿼리 2만 × 결과 20 KB |

30일 쿼리 하나를 원천에서 답하면 240 GB를 읽는다. 캐시에서 빗나간 하루 7.4만 쿼리가 다 그렇게 읽으면 17.8 PB다. 그래서 대시보드 경로는 롤업(자주 묻는 차원 조합으로 미리 더해 둔 작은 테이블)이 받아야 한다.

롤업은 하루 3만 행이라 날짜 파티션 하나로 충분하고, 결과 캐시는 Redis 한 대에 들어간다. 롤업에 없는 차원이나 정확한 고유 수는 원천으로 가고, 이 경로만 엔진 동시성을 쓴다.

## 전체 구조

```mermaid
flowchart LR
  GIT["Git: 지표 YAML"] --> CI["CI: 파싱, explain, 고정 데이터 테스트, 과거 값 diff"]
  CI --> REG["레지스트리: 정의 버전"]
  REG --> SVC["쿼리 서비스: MetricFlow 컴파일"]
  BI["BI: SQL 연결"] --> SVC
  APP["서비스, 노트북: HTTP API"] --> SVC
  SVC --> CACHE["결과 캐시 Redis"]
  SVC --> PLAN["플래너: 롤업 또는 원천"]
  PLAN --> ROLL["일 롤업 Iceberg"]
  PLAN --> FACT["원천 팩트 Iceberg"]
  ROLL --> TRINO["Trino"]
  FACT --> TRINO
  DBT["dbt 빌드 완료 이벤트, 스냅샷 ID"] --> ROLL
  DBT --> CACHE
```

요청 하나는 이렇게 흐른다.

1. 정의는 Git의 YAML이다. CI를 통과한 커밋이 레지스트리에 새 버전으로 올라간다.
2. 쿼리 서비스가 요청을 받아 오픈소스 MetricFlow로 SQL을 만들고, 권한 정책 조건을 넣는다.
3. 플래너가 롤업으로 답할 수 있는지 고른다.
4. 결과는 Redis에 둔다. 캐시 키에는 정의 버전, 데이터 스냅샷, 정책을 넣는다.

데이터가 바뀌는 쪽도 있다. dbt가 팩트와 롤업을 다시 쓰면 완료 이벤트가 새 Iceberg 스냅샷 ID(테이블에 커밋할 때마다 새로 생기는 버전 번호)를 알린다. 그 테이블을 읽는 쿼리는 이제 새 스냅샷 ID로 키를 만드니, 옛 캐시 키와 더 이상 맞지 않는다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| semantic model | 테이블 하나에 붙인 entity, dimension, measure 정의 |
| entity | 조인 키. primary, unique, foreign, natural로 나뉜다 |
| measure, metric | 컬럼을 집계하는 식과, 그것을 이름 붙여 내보내는 지표 |
| `metric_time`, grain | 지표의 기준 시각과 묶는 단위(일, 주, 월) |
| fan-out | 1:N 조인으로 1쪽 행이 복제돼 합계가 커지는 현상 |
| chasm trap | 공통 차원 하나에 팩트 둘을 붙여 서로를 곱하는 조인 |
| ratio metric | 분자와 분모를 각각 집계한 뒤 나누는 지표 |
| non-additive | 고유 수, 비율, 백분위처럼 부분 합을 더해 전체를 만들 수 없는 값 |
| HLL 스케치 | 합칠 수 있는 근사 고유 수 상태. Trino `approx_set`, `merge`, `cardinality` |
| 롤업 | 자주 묻는 차원 조합으로 additive measure를 미리 더해 둔 테이블 |
| 스냅샷 ID | Iceberg 테이블 커밋마다 생기는 버전. 캐시와 롤업의 데이터 버전 |

## 배송비는 왜 여러 번 더해질까: 집계한 뒤에 붙이고 1:N 방향은 막는다

작은 예로 시작한다. 주문 1건의 배송비가 3,000원이고, 그 주문에 항목이 3개 있다. 주문 테이블을 주문 항목 테이블과 조인하면 주문 행이 항목 수만큼 복제돼 3행이 된다. 여기서 `SUM(shipping_fee)`를 하면 9,000원이 나온다. 이렇게 1:N 조인에서 1쪽 값이 불어나는 현상이 fan-out이다.

막는 방법은 셋이다.

첫째는 조인을 허용하되 1쪽 값을 한 번만 더하는 방식이다. Looker의 symmetric aggregates가 이쪽이다. 1쪽 행의 기본 키를 해시해 값과 묶고 `SUM DISTINCT`로 더한다. 그러면 복제된 행은 같은 값으로 보여 한 번만 더해진다. 대신 모델에 고유 기본 키와 맞는 relationship(1:1, 1:N 같은 관계)을 적어야 하고, 틀리게 적으면 조용히 틀린 숫자가 나온다.

둘째는 measure마다 자기 테이블에서 먼저 집계하고, 집계된 결과를 요청한 차원에 붙이는 방식이다. 이미 한 행으로 줄인 뒤 붙이니 복제될 행이 없다. 조인도 N:1 방향만 허용한다. MetricFlow가 이쪽이다.

- 붙이려는 쪽 entity가 primary나 unique일 때만 left join한다. 즉 붙는 쪽이 키당 한 행일 때만 붙인다.
- foreign entity(다른 테이블의 키를 가리키는 컬럼이라 키당 여러 행이 있을 수 있다) 쪽으로 붙는 조인은 fan-out으로 보고 거절한다.
- 여러 팩트의 measure는 각자 집계한 결과를 full outer join한다.
- 다중 홉은 두 홉까지다.

셋째는 넓은 테이블 하나에 미리 조인해 두는 방식이다.

이 설계는 둘째를 고른다. 금지된 조인은 컴파일 에러로 드러나니 틀린 숫자가 대시보드까지 가지 않는다. 비용은 표현할 수 없는 질문이 생긴다는 점이다. "주문 항목 카테고리별 배송비"가 그렇다. 배송비 3,000원을 항목 셋에 어떻게 나눌지 정한 브리지 모델을 따로 만들어야 답이 나온다.

아래 SQL이 둘째 방식이 만드는 모양이다. 매출은 주문 항목 테이블에서, 배송비는 주문 테이블에서 날짜별로 먼저 더한다. 그 뒤 두 결과를 날짜로 붙인다. full outer join이라 한쪽에만 있는 날짜도 남는다.

```sql
-- 구조만 보여 주는 스케치: measure마다 자기 grain에서 집계한 뒤 차원으로 붙인다
WITH rev AS (SELECT order_date, SUM(net_amount) AS revenue FROM fct_order_items GROUP BY 1),
     ship AS (SELECT order_date, SUM(shipping_fee) AS shipping FROM fct_orders GROUP BY 1)
SELECT COALESCE(r.order_date, s.order_date) AS order_date, r.revenue, s.shipping
FROM rev r FULL OUTER JOIN ship s ON r.order_date = s.order_date;
```

비율도 같은 원칙이다. 전환율은 분자 지표와 분모 지표를 요청 grain까지 각각 집계한 뒤 나눈다. MetricFlow의 ratio metric(분자 지표와 분모 지표를 따로 집계한 뒤 나누는 지표 타입)도 그렇게 동작한다. 분자와 분모가 서로 다른 semantic model(테이블 하나에 붙인 entity, dimension, measure 정의 묶음)에 있으면, 각각 서브쿼리에서 계산해 공통 차원으로 조인한 뒤 나눈다.

일별 전환율을 평균 내는 정의는 리뷰에서 막는다. 평균은 날마다 다른 방문자 수의 가중치를 지운다. 1일에 100명이 와서 10명이 사고(10%), 2일에 900명이 와서 9명이 샀다(1%)고 하자. 일별 비율의 평균은 5.5%지만 실제 전환율은 19 / 1,000 = 1.9%다.

고유 사용자 수는 합이 아니라 합집합이다. 월요일 사용자가 A, B이고 화요일이 B, C면 일 값을 더한 2 + 2 = 4는 틀리고, 이틀 고유 수는 3이다. 그래서 일 롤업의 값을 더해 주간 값을 만들 수 없다. 롤업에는 분자와 분모를 넣고 고유 수는 원천에서 세는 이유는 [지표 테이블 grain 글](/posts/metric-table-grain/)에 적었다.

이 설계는 `active_users`를 두 벌로 둔다. 정확한 값은 원천에서 `COUNT(DISTINCT)`로 센다. `active_users_approx`는 롤업에 HLL 스케치 컬럼을 넣어 계산한다. HLL 스케치는 고유 값의 개수를 근사로 담는 작은 상태값이고, 두 스케치를 합치면 합집합의 근사 개수가 나온다. Trino에서는 `approx_set`으로 스케치를 만들고, `merge`로 합치고, `cardinality`로 개수를 읽는다.

정확도는 버킷 수가 정한다. Trino 484의 `approx_set`은 소스 기준 버킷 4,096개 HLL이다. 그래서 표준 오차가 약 1.6%(1.04/√4096)로, `approx_distinct` 기본값 2.3%보다 작다. 근사 지표는 이름과 설명에 근사임을 적는다.

## 정의는 어떻게 바꿀까: Git에 두고 버전과 과거 diff를 같이 낸다

정의는 저장소의 YAML 파일이다. 지표마다 소유 팀, 설명, 기본 필터, 근사 여부, 상태(`active`, `deprecated`)를 둔다. MetricFlow 지표 타입은 simple, ratio, cumulative, derived, conversion 다섯 가지다. simple metric의 `agg`는 집계 함수를 고르는 필드로, `sum`, `count_distinct`, `average`, `percentile` 같은 값을 받는다. 아래 스케치의 필드 이름은 이 설계에서 정한 것이다.

아래는 순매출 지표 하나의 정의다. 금액 식, 테스트 주문을 빼는 기본 필터, 버전과 바뀐 이유를 함께 적는다.

```yaml
# 구조만 보여 주는 스케치
metrics:
  - name: net_revenue
    version: 3
    owner: finance-data
    type: simple
    agg: sum
    expr: gross_amount - coupon_amount + adjustment_amount
    filter: is_test_order = false
    status: active
    changed: "v3: 테스트 주문 제외 (2026-11-01부터 과거 전체 재계산)"
```

정의를 고친 PR이 올라오면 CI는 네 단계를 돈다.

1. 파싱하고 조인 경로를 검증한다.
2. MetricFlow가 만든 SQL을 엔진에 explain(쿼리를 실제로 돌리지 않고 실행 계획만 만들어 보는 명령)으로 보내 컬럼과 함수가 실제로 있는지 확인한다.
3. 고정 입력 데이터로 기대값을 테스트한다. fan-out이 생기는 주문 하나, 환불 하나, 테스트 주문 하나를 넣고 손으로 계산한 값과 비교한다.
4. 운영 데이터로 옛 버전과 새 버전의 최근 13개월 값을 나란히 뽑아 diff를 낸다.

3번은 SQL 로직을 고정 입력으로 보는 unit test이고, 만들어진 데이터를 보는 data test와는 다르다. 그 차이는 [dbt 증분 모델 글](/posts/dbt-incremental-models/)에 있다. 4번 diff는 PR 댓글로 붙는다. 리뷰어는 과거 숫자가 얼마나 움직이는지 보고 승인한다.

의미가 바뀌는 변경은 버전을 올린다. 쿼리가 버전을 생략하면 최신 `active` 버전을 받고, 대시보드는 저장할 때 버전을 고정한다.

새 버전이 나오면 옛 버전은 4주 동안 `deprecated`(곧 내릴 예정) 상태로 같이 계산된다. 그동안 API 응답 헤더와 BI 차트 설명에 경고를 붙인다. 사용량이 0이 되거나 기한이 지나면 내린다.

과거 값이 바뀌는 변경은 변경 로그 테이블에 버전, 적용일, diff 요약을 남긴다. 대시보드는 차트에 그 날짜를 주석으로 그린다. 비용은 같은 지표가 몇 주 동안 두 벌 계산된다는 점이다. 원천 마트에는 분자와 분모 컬럼만 두고 나눗셈은 metric에서만 하는 구성은 [커머스 웨어하우스 설계 글](/posts/design-commerce-warehouse/)과 같다.

## 롤업은 언제 쓸 수 있을까: 더할 수 있는 measure만 받고 스냅샷 ID로 무효화한다

사전 집계는 두 층이다. 일 롤업은 자주 묻는 차원 조합으로 additive measure(부분 합을 더하면 전체가 되는 값)와 HLL 스케치를 더해 둔 Iceberg 테이블이다. 결과 캐시는 컴파일된 쿼리의 결과 자체다.

플래너는 아래 네 조건을 모두 만족할 때만 쿼리를 롤업으로 보낸다. 하나라도 어기면 롤업 값을 더하거나 걸러서는 맞는 답을 낼 수 없다.

1. 쿼리의 모든 measure가 additive다. 고유 수나 비율은 롤업 행을 더해 만들 수 없다.
2. 요청한 차원과 필터 차원이 모두 롤업에 있다. 롤업에 없는 차원으로는 묶거나 거를 수 없다.
3. grain이 일 이상이다. 일 롤업으로 시간 단위 값은 만들 수 없다.
4. 롤업이 요청과 같은 정의 버전으로 만들어졌다.

Cube의 pre-aggregation(Cube가 미리 만들어 두는 집계 테이블) 매칭 규칙도 같은 모양이다. 쿼리의 leaf measure(다른 measure로 풀리지 않는 맨 아래 measure)가 모두 additive여야 한다. 차원, 필터 차원, measure가 pre-aggregation에 모두 있어야 한다. `one_to_many` 관계로 measure가 곱해지면 쓰지 않는다. Cube 문서는 `count_distinct_approx`를 `count_distinct`와 달리 additive라 rollup pre-aggregation에 쓸 수 있다고 구분한다. 위의 정확, 근사 두 벌과 같은 생각이다.

그 다음 질문은 롤업과 캐시를 언제 버리느냐다. 원천이 바뀌었는데 옛 값을 내면 안 된다. 방법은 셋이다.

첫째는 TTL만 두는 방식이다. 구현은 쉽지만, 원천이 바뀐 뒤 TTL이 끝날 때까지 옛 값을 낸다.

둘째는 원천에 "바뀌었나"를 묻는 쿼리를 주기적으로 던지고, 답이 바뀔 때만 다시 만드는 방식이다. Cube pre-aggregation의 `refresh_key`가 이쪽이다. 기본은 `every: 1 hour`다. `sql`에 `MAX(updated_at)` 같은 쿼리를 주면 그 쿼리를 기본 10초마다 돌려, 결과가 바뀔 때만 다시 만든다.

셋째는 데이터 버전을 캐시 키에 넣는 방식이다. 데이터가 바뀌는 순간 키가 달라지니, 옛 결과는 아무도 찾지 않게 된다. 이 설계는 셋째를 고른다. 흐름은 이렇다.

1. dbt 빌드가 끝나면 쓴 테이블과 새 Iceberg 스냅샷 ID를 이벤트로 낸다.
2. 롤업 빌더는 바뀐 날짜 파티션만 다시 만든다.
3. 쿼리 서비스는 읽는 테이블들의 현재 스냅샷 ID를 캐시 키에 넣는다.
4. 옛 키는 아무도 읽지 않다가 TTL로 사라진다.

배치 버전을 캐시 키에 넣는 방식과 그 비용은 [읽기 API 캐시 글](/posts/read-api-caching/)에 적었다. 이 방식의 비용은 큰 백필 뒤에 드러난다. 그 테이블의 캐시가 한꺼번에 비어 쿼리가 엔진으로 몰린다. 그래서 빌드 이벤트 직후 대시보드 상위 쿼리 목록을 미리 돌려 캐시를 데운다.

dbt 플랫폼에도 같은 일을 하는 기능이 있다. Semantic Layer와 그 API(GraphQL, Arrow Flight SQL 위의 JDBC, Python SDK)는 Starter 이상 플랜이다. declarative caching은 Enterprise 이상이다. saved query(자주 쓰는 지표 요청에 이름을 붙여 저장한 것)의 결과를 export로 `dbt_sl_cache` 스키마에 미리 만들어 두는 기능이다.

이 캐시는 상위 모델이 캐시보다 새 데이터를 가지면 무효화된다. 하지만 캐시에서 답할 때는 보안 컨텍스트가 쿼리 시점에 적용되지 않는다. 유료 플랜이 필요하다는 점과 이 권한 문제, 두 가지 때문에 이 설계는 오픈소스 MetricFlow를 컴파일러로만 쓰고 서빙과 캐시를 직접 둔다. MetricFlow는 0.209.0부터 Apache 2.0이고, Trino와 Athena SQL 렌더러를 갖고 있다.

## 권한은 어디서 걸까: 컴파일 단계에서 넣고 엔진 권한을 바닥으로 둔다

권한을 집행할 수 있는 자리는 BI 도구, 지표 계층, 엔진 셋이다.

BI 도구에만 두면 API와 노트북이 비켜 간다. Superset RLS(행 수준 보안, 사용자마다 볼 수 있는 행을 제한하는 기능)는 데이터셋에 두 종류 필터를 건다. Regular 필터는 지정한 역할에만 WHERE 절을 붙이고, Base 필터는 지정한 역할 외 모두에 붙인다. 그런데 Superset을 거치는 쿼리에만 걸린다.

엔진에만 두면 지표 계층의 서비스 계정 하나로 모든 쿼리가 나간다. 엔진 입장에서는 누가 물었는지 구분이 사라진다.

이 설계는 두 층을 쓴다. 쿼리 서비스는 요청자의 토큰에서 그룹과 속성(예: 담당 국가)을 읽어 정책 조건을 만든다. 담당 국가가 KR인 사용자라면 `country = 'KR'` 같은 조건이다. 이 조건을 집계 전에 각 measure 서브쿼리의 WHERE에 넣는다. 집계 뒤에 거르면 다른 국가 행이 이미 합계에 들어가 있다.

엔진에는 요청자 신원을 넘겨, Trino 접근 규칙이 컬럼과 테이블 권한을 다시 확인하게 한다. 엔진 규칙과 파일 자격 증명이 어디서 비켜 가는지는 [데이터 접근 제어 글](/posts/data-access-control-and-pii/)에 있다.

권한이 새는 곳은 캐시와 롤업이다. 결과 캐시 키에는 정책 조건의 해시를 넣는다. 그러면 국가 필터가 다른 사용자끼리 결과를 나눠 갖지 않는다. 롤업은 정책에 쓰는 차원(국가)을 반드시 포함해 만든다. 정책 차원이 없는 롤업은 정책이 걸린 사용자에게 쓰지 않는다. 비용은 정책 조합 수만큼 캐시 적중률이 떨어진다는 점이다.

서빙은 두 입구다. BI 도구와 노트북의 SQL 클라이언트는 지표를 테이블처럼 보는 SQL 엔드포인트로 붙는다. 서비스는 지표 이름과 차원을 JSON으로 받는 HTTP API로 붙는다.

Superset 데이터셋에도 metric을 SQL 식으로 둘 수 있다. 그러면 정의가 두 벌이 되니 이 설계에서는 금지하고, 데이터셋은 지표 계층의 SQL 엔드포인트만 가리킨다. 외부 semantic layer의 semantic view를 데이터셋 옆에 보여 주는 Superset `SEMANTIC_LAYERS` 플래그는 6.1 소스에는 없고, 7.0 RC에 기본 꺼짐, `development` 단계로 들어 있다.

## 선택지 비교

| | 오픈소스 MetricFlow + 자체 서빙(이 설계) | Cube Core | BI 도구 안의 정의(LookML, Superset 데이터셋) |
|---|---|---|---|
| 라이선스 | Apache 2.0, 서빙과 캐시는 직접 구현 | 백엔드 Apache 2.0, 클라이언트 MIT | Looker는 상용, Superset은 Apache 2.0 |
| fan-out 처리 | foreign 쪽 조인 거절, 집계 후 조인 | `one_to_many`로 곱해지면 pre-aggregation 매칭 제외 | Looker symmetric aggregates, Superset은 SQL 작성자 몫 |
| 사전 집계 | 직접 만든 롤업과 Redis | pre-aggregation을 Cube Store에 저장, `refresh_key`로 갱신 | BI 도구 캐시 |
| 소비자 | SQL 엔드포인트, HTTP API | SQL, REST, GraphQL API | 그 BI 도구 안 |
| 비용 | 서빙, 캐시, 권한 코드를 운영 | Cube의 데이터 모델 문법과 운영 | API와 노트북에 같은 정의가 닿지 않음 |

넓은 테이블 하나에 모든 차원을 미리 조인해 두는 방법도 있다. 조인 실수는 줄지만 grain이 다른 measure를 한 테이블에 둘 수 없다. 그때 기준 차원과 지금 기준 차원도 모두 복사해 둬야 한다. 그 거래는 [정규화와 비정규화 글](/posts/normalization-vs-denormalization/)에 정리했다.

## 장애와 재처리

롤업 빌드가 실패하면 플래너는 그 날짜 파티션을 롤업 후보에서 빼고 원천으로 보낸다. 느리지만 틀리지 않는다. 원천 쿼리에는 스캔 바이트 상한을 걸어, 넘으면 "롤업 갱신 중" 오류로 끊는다.

원천 백필로 과거 파티션이 다시 써지면 스냅샷 ID가 바뀐다. 그래서 캐시는 자연히 빗나가고, 롤업 빌더는 이벤트에 실린 날짜 범위만 다시 만든다.

잘못된 정의가 배포되면 레지스트리에서 이전 버전을 `active`로 되돌린다. 대시보드는 버전을 고정했으니 영향받는 쪽은 버전을 생략한 API 호출뿐이다. 그 기간의 캐시 키와 잘못된 버전으로 만든 롤업은 정의 버전이 달라 섞이지 않는다.

롤업과 원천이 어긋나는 경우도 잡아야 한다. 매일 무작위 차원 조합 50개를 두 경로로 계산해 비교한다. 고유 수 근사 지표는 정확 값과의 상대 오차가 표준 오차의 3배를 넘으면 경고한다.

| 볼 지표 | 경고 기준 예 |
|---|---|
| 결과 캐시 적중률 | 1시간 평균 80% 아래 |
| 롤업 경로 비율 | 대시보드 쿼리 중 90% 아래 |
| 롤업 신선도(원천 최신 스냅샷 시각과 롤업 빌드 기준 스냅샷 시각 차이) | 15분 이상 |
| 쿼리 p95, 원천 경로 스캔 바이트 | 2초 이상, 상한 근처 쿼리 급증 |
| 롤업과 원천 대사 차이 | 0이 아닌 조합 1건 이상 |
| `deprecated` 버전 사용량 | 기한 1주 전에 0이 아님 |

## 규모가 10배가 되면

피크 310/s에 결과 캐시 90% 적중이면 엔진에 31/s가 온다. 먼저 막히는 곳은 롤업으로 못 받는 원천 경로다. 정확한 고유 수와 롤업에 없는 차원 쿼리가 Trino 동시성을 먹는다. 그래서 쿼리 로그에서 원천으로 간 차원 조합 상위를 골라 주 단위로 롤업을 추가한다. 정확한 주간·월간 고유 수는 매일 밤 미리 계산한다.

다음은 롤업 조합 수다. 차원 하나를 더할 때마다 행 수가 곱으로 늘어난다. 지금 20 × 3 × 10 × 50 = 3만 행에 값 100개짜리 차원을 더하면 300만 행이 된다. 그래서 롤업 하나를 키우지 않고 쿼리 패턴별 작은 롤업 여러 개로 나눈다.

정책 조합이 늘면 캐시 적중률이 먼저 떨어진다. 이때는 정책 차원으로 미리 쪼갠 롤업이 캐시보다 효과가 크다. 지표가 3,000개가 되면 CI의 과거 diff가 PR마다 무거워진다. 바뀐 정의와 그것을 참조하는 derived metric(다른 지표를 식으로 조합한 지표)만 골라 돌린다.

## 참고 자료

- [dbt: Join logic](https://docs.getdbt.com/docs/build/join-logic), [Ratio metrics](https://docs.getdbt.com/docs/build/ratio), [Metrics overview](https://docs.getdbt.com/docs/build/metrics-overview)
- [dbt Semantic Layer caching](https://docs.getdbt.com/docs/use-dbt-semantic-layer/sl-cache), [Semantic Layer APIs](https://docs.getdbt.com/docs/dbt-cloud-apis/sl-api-overview), [JDBC API](https://docs.getdbt.com/docs/dbt-cloud-apis/sl-jdbc)
- [MetricFlow README (license)](https://github.com/dbt-labs/metricflow)
- [Cube: Matching queries with pre-aggregations](https://docs.cube.dev/docs/pre-aggregations/matching-pre-aggregations), [Pre-aggregations reference (refresh_key)](https://docs.cube.dev/reference/data-modeling/pre-aggregations), [Measures](https://docs.cube.dev/reference/data-modeling/measures), [Cube README](https://github.com/cube-js/cube)
- [Trino 484 HyperLogLog functions](https://trino.io/docs/current/functions/hyperloglog.html), [ApproximateSetAggregation.java](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/operator/aggregation/ApproximateSetAggregation.java), [Aggregate functions](https://trino.io/docs/current/functions/aggregate.html)
- [Superset 7.0.0rc3 config.py (SEMANTIC_LAYERS)](https://github.com/apache/superset/blob/7.0.0rc3/superset/config.py), [Superset security: row level security](https://superset.apache.org/admin-docs/security/)
- [Looker: Understanding symmetric aggregates](https://docs.cloud.google.com/looker/docs/best-practices/understanding-symmetric-aggregates)

## English summary

This design keeps every metric definition as versioned YAML in Git, and an open source MetricFlow compiler turns each request into SQL for Trino. Joins only go toward primary or unique keys, and each measure is aggregated at its own grain before joining. Ratios divide a separately summed numerator by a separately summed denominator, so fan-out and averaged ratios cannot reach a dashboard. A daily rollup answers queries whose measures are all additive, with HyperLogLog sketches for approximate distinct counts. Cache keys carry the definition version, the Iceberg snapshot ID, and a hash of the row policy. Row filters go into each subquery before aggregation, because filtering after aggregation would already include rows the user should not see.
