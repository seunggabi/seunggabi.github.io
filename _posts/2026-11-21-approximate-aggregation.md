---
title: "고유 사용자 수를 근사로 세고 스케치로 합치기"
date: 2026-11-21 05:25:00 +0900
categories: [Batch & Query, SQL]
tags: [hyperloglog, datasketches, trino, spark, athena, concept]
description: "일간 고유 사용자 수를 더해도 주간 값이 되지 않는 이유와, HyperLogLog 스케치로 고유 수를 근사해 합치는 방법을 Trino, Spark, Athena 기준으로 설명한다."
---

일간 고유 사용자 수 7개를 더하면 주간 고유 사용자 수가 되지 않는다. 그래서 주간 값은 원천 로그를 7일치 다시 읽어 `COUNT(DISTINCT user_id)`로 센다. 이 집계는 사용자 ID를 전부 모아 중복을 지워야 끝난다. 월간, 분기, 플랫폼별로 축이 늘 때마다 원천을 다시 읽는다.

오차 1~2%를 받아들이면 길이 하나 더 생긴다. 하루마다 몇 KB짜리 스케치(원본 대신 저장하는 작은 요약 데이터)를 저장해 두고, 주간과 월간은 스케치를 합쳐서 낸다.

버전은 Trino 484, Spark 4.3, Athena engine version 3 기준이다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| cardinality | 집합 안의 서로 다른 값 개수 |
| non-additive | 부분 결과를 더해도 전체 값이 되지 않는 지표. 고유 수, 비율, 백분위수 |
| HyperLogLog(HLL) | 해시 값의 앞자리 0 개수로 고유 수를 추정하는 스케치 |
| register (bucket) | HLL이 해시 일부로 고른 칸. 그 칸에 들어온 최대 값만 들고 있다 |
| standard error | 추정값이 참값에서 벗어나는 표준 편차의 비율. HLL은 약 1.04/√m |
| mergeable sketch | 따로 만든 두 스케치를 합치면 합집합의 스케치가 되는 성질 |
| HLL++ | 64비트 해시와 작은 수 보정을 더한 HLL 변형. Spark `approx_count_distinct`가 쓴다 |
| Theta sketch | 기준값 θ 아래의 해시만 표본으로 남겨 교집합과 차집합까지 되는 스케치 |
| T-digest, q-digest | 분포를 요약해 백분위수를 근사하고 합칠 수 있는 구조 |
| KLL sketch | 순위 오차를 보장하는 분위수 스케치. Spark 4.1부터 SQL 함수가 있다 |
| GK summary | Greenwald-Khanna 분위수 요약. Spark `percentile_approx`의 구현 |

## 정확한 고유 수는 왜 비싼가

`SUM`은 그룹마다 숫자 하나만 들고 다니면 된다. 파티션마다 부분합을 내고 마지막에 더하면 끝난다.

`COUNT(DISTINCT)`는 부분 결과가 숫자가 아니라 값의 집합이다. 같은 사용자가 여러 파티션에 있으니 최종 단계에서 집합끼리 중복을 지워야 한다. 그래서 고유 값 전체가 셔플을 타고 메모리나 디스크에 모인다. 고유 값이 많을수록 비용이 값 수에 비례해 커진다.

예를 들어 파티션 A에서 사용자 {1, 2}, 파티션 B에서 {2, 3}이 나왔다고 하자. 부분 결과 2와 2를 더하면 4지만 답은 3이다. 사용자 2가 겹친다는 사실은 숫자만 봐서는 알 수 없고, 집합을 들고 와야 안다.

한 쿼리에 서로 다른 컬럼의 `COUNT(DISTINCT)`가 여러 개 있으면 비용이 더 커진다. Spark는 이때 입력 행을 distinct 그룹 수만큼 복제하고, 두 단계 집계로 각 결과를 모으도록 계획을 바꾼다. 이 복제를 하는 연산자가 `Expand`이고, 계획을 바꾸는 규칙이 `RewriteDistinctAggregates`다. `COUNT(DISTINCT a)`와 `COUNT(DISTINCT b)`가 함께 있으면 행이 두 배로 불어난 채 셔플된다.

더 큰 문제는 결과를 재사용할 수 없다는 점이다. 일간 고유 수의 합이 주간 값이 되지 못한다는 이야기와, 지표 테이블에 분자·분모를 따로 두는 방법은 [지표 테이블 grain 글](/posts/metric-table-grain/)에 적었다. 그 글은 주간 값을 원천에서 7일치 한 번에 세는 방법을 적었다. 정확한 값을 얻는 대신 기간과 축마다 원천을 다시 읽는다. 스케치는 그 반대편 선택지다.

## HyperLogLog는 어떻게 고유 수를 짐작하나

동전을 던져 앞면이 나올 때까지 뒷면이 몇 번 연속 나왔는지 기록한다고 하자. 뒷면 3번 연속은 8번 중 한 번꼴로 나온다. 누군가 "뒷면이 10번 연속 나온 적이 있다"고 하면, 그 사람은 동전을 1000번쯤은 던졌을 거라고 짐작할 수 있다.

해시도 같다. 해시가 고르게 퍼진다면, 앞자리에 0이 k개 연속된 해시는 2^k개 중 하나꼴로 나온다. k가 3이면 8개 중 하나, k가 10이면 1024개 중 하나다. 지금까지 본 가장 긴 0의 줄이 길수록 서로 다른 값을 많이 봤다는 뜻이다. 같은 값은 해시도 같으니 몇 번 들어와도 결과가 바뀌지 않는다. 중복이 저절로 지워진다.

값 하나로 추정하면 운에 너무 좌우된다. 그래서 HLL은 칸(register)을 여러 개 두고 칸마다 따로 기록한 뒤 평균을 낸다.

1. 값을 64비트로 해시한다.
2. 앞 p비트로 칸 번호를 고른다. 칸은 m = 2^p개다. p가 2면 칸은 4개다.
3. 나머지 비트에서 처음 1이 나오는 위치(앞자리 0 개수 + 1)를 구한다. 해시가 `10 0010...`이고 p가 2면, 앞 `10`은 칸 2번이고, 나머지 `0010...`은 0이 두 개라 칸 값 후보는 3이다.
4. 그 칸에 이 값보다 큰 값이 없으면 바꾼다. 칸마다 최댓값만 남는다.
5. 칸 값들로 전체 고유 수를 추정한다.

5단계의 식을 보기 전에 생각을 먼저 적는다. 칸 값이 M이면 그 칸 하나가 대략 2^M개의 값을 봤다고 짐작할 수 있다. 칸마다 이 짐작을 내고, 칸들의 평균에 칸 수 m을 곱하면 전체 짐작이 된다.

이때 보통 평균이 아니라 조화 평균(역수의 평균을 다시 뒤집은 값)을 쓴다. 조화 평균은 작은 값 쪽에 무게가 실려서, 운 좋게 크게 튄 칸 하나가 결과를 끌어올리지 못한다.

칸 4개의 값이 [2, 3, 1, 2]라면 칸별 짐작은 4, 8, 2, 4다.

- 조화 평균은 4 / (1/4 + 1/8 + 1/2 + 1/4) = 4 / 1.125 ≈ 3.6이다. 칸 하나에 약 3.6개씩, 칸 4개라 약 14개다.
- 마지막 칸이 운 좋게 10으로 튀어 짐작이 1024가 됐다고 하자. 보통 평균은 (4 + 8 + 2 + 1024) / 4 ≈ 260으로 뛴다. 조화 평균은 4 / (1/4 + 1/8 + 1/2 + 1/1024) ≈ 4.6으로 거의 그대로다.

이 생각을 식으로 쓰면 추정값은 α·m² / Σ 2^(-M[j])다. 분모 Σ 2^(-M[j])가 칸별 짐작의 역수를 모두 더한 값이고, m을 한 번 곱하면 조화 평균, 한 번 더 곱하면 칸 수만큼 키운 값이다. α는 이 식이 체계적으로 크게 나오는 치우침을 바로잡는 보정 상수로, 칸 수에 따라 0.67~0.72 사이다. 위 예에서 m²/Σ = 16 / 1.125 ≈ 14.2이고, α를 0.7로 곱하면 약 10이다.

값이 아주 적으면 칸 대부분이 비어 있어 이 식이 크게 틀린다. 그때는 0의 줄 대신 빈 칸이 얼마나 남았는지로 센다. 상자 여러 개에 공을 무작위로 던진 뒤, 빈 상자 비율로 던진 공 수를 거꾸로 짐작하는 방식이다. 이 보정을 linear counting이라 부른다.

Spark에서 이 순서를 구현한 코드는 `HyperLogLogPlusPlusHelper`다. 해시 함수로 XxHash64를 쓰고, 위쪽 p비트를 칸 번호로, 나머지 비트의 `numberOfLeadingZeros + 1`을 칸 값으로 쓴다.

## 칸 수와 오차는 어떤 관계인가

칸 하나하나가 작은 독립 추정기다. 독립 추정을 n개 평균하면 흔들림이 √n분의 1로 준다. 그래서 칸을 늘리면 오차가 줄지만, 칸 수의 제곱근만큼만 준다.

식으로는 표준 오차가 약 1.04/√m이다. 칸이 1024개면 √1024 = 32라 1.04/32 ≈ 3.3%, 4096개면 √4096 = 64라 1.04/64 ≈ 1.6%다. 칸을 4배로 늘려야 오차가 반이 된다.

메모리는 칸 수에 비례할 뿐 고유 값 수와 상관없다. 사용자가 천 명이든 10억 명이든 4096칸 스케치의 크기는 같다.

| 엔진 함수 | 칸 수 | 1.04/√m |
|---|---|---|
| Trino `approx_set` | 4096 | 약 1.6% |
| Trino `approx_distinct` 기본 | 오차 2.3% 목표 (2048칸에 해당) | 약 2.3% |
| Spark `approx_count_distinct` 기본 `relativeSD` 0.05 | p = ⌈2·log2(1.106/0.05)⌉ = 9, 512칸 | 약 4.6% |
| Spark `hll_sketch_agg` 기본 `lgConfigK` 12 | 4096 (`lgConfigK` 4~21 허용) | DataSketches 추정기라 식이 다르다 |

표의 Spark 식은 거꾸로 푸는 계산이다. 원하는 오차를 주면 거기에 필요한 칸 수를 구한다. 오차 = 상수/√m을 m에 대해 풀면 m = (상수/오차)²이고, 칸 수가 2^p이니 p = 2·log2(상수/오차)다. 칸 수는 2의 거듭제곱이어야 하니 올림한다. Spark는 상수로 1.04 대신 조금 큰 1.106을 쓴다.

기본값 0.05를 넣으면 1.106/0.05 = 22.12, log2(22.12) ≈ 4.47, 2를 곱하면 약 8.93이고 올림해 p = 9다. 칸은 2^9 = 512개이고, 1.04/√512 ≈ 1.04/22.6 ≈ 4.6%다.

Trino `approx_distinct(x, e)`는 `e`를 0.0040625에서 0.26 사이로 받는다.

## 하루 스케치를 저장하면 주와 달을 어떻게 내나

두 HLL을 칸별로 최댓값을 취해 합치면, 두 입력의 합집합으로 처음부터 만든 스케치와 같다. 칸 값은 "이 칸에서 본 가장 긴 0의 줄"이니, 두 기간을 합친 기간의 가장 긴 줄은 두 값 중 큰 쪽이다. 해시 함수와 칸 수만 같으면 된다.

칸 4개짜리로 보면 월요일 [2, 3, 1, 2], 화요일 [3, 1, 1, 4]를 합친 결과는 [3, 3, 1, 4]다. 월요일과 화요일 로그를 한꺼번에 넣어 만든 스케치도 [3, 3, 1, 4]가 된다.

그래서 숫자는 더할 수 없지만 스케치는 합칠 수 있다. 날짜 하나에 스케치 하나를 저장해 두면 주간, 월간, 임의 기간은 스케치 merge로 끝난다.

Spark 3.5부터 Apache DataSketches(근사 집계 알고리즘을 모은 Apache 라이브러리) 기반의 HLL 함수가 SQL에 있다. 아래는 `spark-sql` 4.3에서 그대로 돌아간다. 날짜·플랫폼별로 스케치를 하나씩 만들고, 그 스케치를 플랫폼별로, 또 전체로 합쳐 3일간 고유 사용자 수를 낸다.

```sql
-- Spark 4.3: 날짜별 스케치를 만들고 기간 합집합으로 추정
WITH events(dt, platform, user_id) AS (
  VALUES (DATE'2026-11-16', 'web', 1), (DATE'2026-11-16', 'app', 2),
         (DATE'2026-11-17', 'web', 1), (DATE'2026-11-17', 'web', 2),
         (DATE'2026-11-18', 'app', 2), (DATE'2026-11-18', 'app', 4)
),
daily AS (
  SELECT dt, platform, hll_sketch_agg(user_id, 12) AS sk  -- BINARY로 저장 가능
  FROM events GROUP BY dt, platform
)
SELECT platform,
       hll_sketch_estimate(hll_union_agg(sk)) AS users_3d   -- web 2, app 2
FROM daily GROUP BY platform
UNION ALL
SELECT 'all', hll_sketch_estimate(hll_union_agg(sk)) FROM daily;  -- 3
```

`all` 행은 3이다. 사용자 2가 웹과 앱 양쪽에 다 있으니 숫자를 더하면 4지만, 스케치를 합치면 한 번만 센다.

`hll_union_agg`는 칸 수 설정(`lgConfigK`)이 다른 스케치를 기본으로 거부한다. `allowDifferentLgConfigK`를 true로 주면 합친다.

Trino에서는 `approx_set(user_id)`를 `varbinary`로 바꿔 날짜별 테이블에 넣는다. 읽을 때는 `cardinality(merge(CAST(hll AS HyperLogLog)))`로 기간을 합쳐 센다. `empty_approx_set()`은 빈 스케치다. Athena engine version 3도 함수가 Trino 기반이라 HyperLogLog, quantile digest, T-digest, set digest 함수를 같은 이름으로 쓴다.

## Trino와 Spark 스케치를 섞을 수 있나

섞을 수 없다. 합치려면 해시 함수와 저장 형식이 같아야 하는데 둘 다 다르다.

Trino는 airlift 라이브러리의 HyperLogLog를 쓴다. 해시는 Murmur3이고, 값이 적을 때는 sparse 형식(쓴 칸만 기록), 많아지면 dense 형식(모든 칸을 기록)으로 저장한다. Spark는 DataSketches의 `HllSketch`(`HLL_8`, 칸 하나에 1바이트)를 쓴다.

Trino 484에는 Spark HLL 스케치를 읽는 함수가 없다. 스케치 테이블은 쓰는 엔진을 정하고 만든다.

## 합집합은 되는데 교집합은 왜 어렵나

HLL은 칸마다 최댓값만 남기므로 합집합만 자연스럽다. 최댓값에서는 "양쪽에 다 있었는지"를 알 수 없다.

"웹과 앱을 모두 쓴 사용자"는 웹 사용자와 앱 사용자를 더한 뒤 합집합을 빼서 구할 수 있다. 양쪽에 다 있는 사람은 두 번 세졌으니, 합집합을 빼면 그 사람들만 남는다. 식으로는 |A| + |B| - |A∪B|이고, 이 방식을 inclusion-exclusion(포함-배제)이라 부른다.

문제는 세 추정값의 오차가 모두 결과에 얹힌다는 점이다. 웹 1000명, 앱 800명, 합집합 1700명이면 답은 100명이다. 각 추정값이 2%씩만 틀려도 1000의 2%는 20, 800의 2%는 16, 1700의 2%는 34다. 이 오차가 한 방향으로 겹치면 100이라는 답이 수십 명 단위로 흔들린다. 교집합이 작을수록 오차가 결과보다 커질 수 있다.

Theta sketch는 다른 방식으로 이 문제를 푼다. 해시를 [0, 1) 구간의 수로 보고, 기준값 θ 아래의 해시만 남긴다. 해시가 고르게 퍼지니 이는 전체 값에서 θ 비율만큼 무작위 표본을 뽑은 것과 같다.

그래서 추정값은 남은 해시 수를 θ로 나눈 값이다. 표본 비율로 나눠 전체 크기로 되돌리는 계산이다. θ가 0.01이고 해시가 50개 남았다면 50 / 0.01 = 5000명으로 추정한다.

HLL과 달리 실제 해시 표본이 남아 있으니, 두 스케치의 표본끼리 교집합과 차집합(AnotB, A에는 있고 B에는 없는 것)을 직접 계산할 수 있다. 결과의 θ는 두 입력 중 작은 쪽이 되고, 그 입력이 오차를 정한다.

예를 들어 A의 θ가 0.01, B의 θ가 0.02면 결과의 θ는 0.01이다. B에서도 0.01 아래 해시만 다시 고른 뒤 두 표본을 비교한다. 양쪽에 모두 있는 해시가 10개면 교집합은 10 / 0.01 = 1000명이다.

작은 교집합은 표본이 거의 남지 않아 오차가 커진다. 그래도 inclusion-exclusion보다는 보통 훨씬 정확하다.

단일 스케치의 정확도는 남기는 해시 수 k로 정해진다. 표본이 k개면 흔들림은 대략 √k분의 1이다. 식으로는 상대 표준 오차가 1/√(k-1) 이하다. k가 4096이면 1/√4095 ≈ 1/64 ≈ 1.6%다.

Spark 4.1부터 `theta_sketch_agg`, `theta_union_agg`, `theta_intersection_agg`, `theta_union`, `theta_intersection`, `theta_difference`, `theta_sketch_estimate`가 있다. `theta_union`의 `lgNomEntries`(k를 2의 지수로 준 값)는 4~26이고 기본 12다.

Trino는 Theta 스케치를 만들지 못한다. `datasketches` 커넥터의 `theta_sketch_union`, `theta_sketch_cardinality`로 외부에서 만든 Theta 스케치를 합치고 셀 수만 있다.

Trino에서 겹침을 추정할 때는 set digest를 쓴다. set digest는 HLL과 MinHash(해시가 가장 작은 값 몇 개를 남겨 두 집합이 얼마나 겹치는지 재는 기법)를 함께 들고 있다. 이것으로 `intersection_cardinality`(교집합 크기)와 `jaccard_index`(교집합을 합집합으로 나눈 비율)를 계산한다.

## 백분위수는 어떻게 합치나

일간 p95 7개의 평균은 주간 p95가 아니다. 월요일에 요청이 100건, 화요일에 10000건이었다면 주간 p95는 거의 화요일 분포가 정한다. 단순 평균은 두 날을 같은 무게로 본다.

정확한 백분위수는 값을 전부 정렬해야 하고, 부분 결과로는 다시 만들 수 없다. 여기도 고유 수와 같은 해법을 쓴다. 분포를 작게 요약하고, 요약끼리 합칠 수 있는 구조를 저장한다.

엔진마다 쓰는 요약 구조가 다르다. 핵심은 모두 "값 전체 대신 분포의 모양만 적당한 해상도로 남긴다"는 점이다.

- T-digest는 값을 작은 묶음(centroid)으로 모으되, 분포의 양 끝은 잘게, 가운데는 크게 묶는다. p99 같은 꼬리 값이 정확하다.
- q-digest는 값의 범위를 이진 트리로 나누고 각 구간에 든 개수를 센다. 정수 같은 범위가 정해진 값에 맞는다.
- GK summary는 몇 개의 표본 값과 그 순위 범위를 들고 다니며 순위 오차를 보장한다.
- KLL sketch는 값을 층층이 반씩 버리며 표본을 남기는 방식으로, 적은 메모리로 순위 오차를 보장하고 합칠 수 있다.

| 엔진 | 함수 | 정확도 조절 |
|---|---|---|
| Trino | `approx_percentile(x, p)`, `approx_percentile(x, w, p)` | 정확도 인자 없음. 내부는 T-digest다 |
| Trino | `qdigest_agg(x, w, accuracy)`, `tdigest_agg(x)` → `merge`, `value_at_quantile` | q-digest는 `accuracy` (0, 1). 둘 다 `varbinary`로 저장 |
| Spark | `percentile_approx(col, p, accuracy)` | 기본 10000, 상대 오차 1/accuracy. GK summary |
| Spark 4.1+ | `kll_sketch_agg_bigint/double/float(expr, k)` → `kll_sketch_get_quantile_*` | `k` 기본 200, 8~65535 |

Spark 표의 1/accuracy는 accuracy를 키울수록 오차가 반비례로 준다는 뜻이다. 순위로 따지면, 값이 100만 개이고 accuracy가 기본 10000이면 1/10000은 100만 개 중 100개다. p95를 물으면 진짜 95만 번째 값 근처, 앞뒤 100위 안쪽의 값이 나온다. 대신 accuracy를 키울수록 메모리를 더 쓴다.

Spark `percentile_approx`는 결과 값만 돌려주므로 날짜별로 저장해 합칠 수 없다. 기간 합산이 필요하면 KLL 스케치를 저장한다. Trino의 q-digest는 `bigint`, `double`, `real`만 받는다.

## 근사값을 쓰면 안 되는 자리는 어디인가

스케치는 "몇 명인가"에 답하고 "누구인가"에는 답하지 못한다. 고유 수만 남고 ID 목록은 없다. 그래서 특정 사용자를 빼거나, 결과를 다시 사용자 테이블과 조인할 수 없다. HLL 칸은 최댓값이라 한번 들어간 값을 지울 수도 없다.

과금, 정산, 계약 보고처럼 숫자 하나가 돈이나 약속이 되는 자리는 정확한 집계를 쓴다.

A/B 실험에서 두 그룹 차이가 1~2%라면 HLL 오차와 크기가 같다. 그룹 A 10000명, 그룹 B 10150명이면 차이는 1.5%인데, 추정값 각각이 1.6%씩 흔들리면 결론이 오차에 묻힌다.

고유 값이 수천 개 수준이면 정확한 집계도 싸다. 그런 지표에는 근사의 이득이 없다.

근사가 맞는 자리는 대시보드의 추세와 탐색이다. 수십 개 지표를 날짜·나라·주기별로 배치로 만드는 구조는 [서비스 지표 배치 글](/posts/pyspark-indicator-batch/)에 있다. 그런 배치에 고유 사용자 지표를 하나 추가한다면 날짜별 스케치 컬럼을 두고 주간·월간은 merge로 낼 수 있다. 원천 재계산을 줄이는 대신 숫자마다 약 2%의 오차 범위를 함께 설명해야 한다.

## 참고 자료

- [Trino 484: Aggregate functions (approx_distinct, approx_percentile)](https://trino.io/docs/current/functions/aggregate.html)
- [Trino 484: HyperLogLog functions](https://trino.io/docs/current/functions/hyperloglog.html)
- [Trino 484: Quantile digest functions](https://trino.io/docs/current/functions/qdigest.html)
- [Trino 484: T-Digest functions](https://trino.io/docs/current/functions/tdigest.html)
- [Trino 484: Set Digest functions](https://trino.io/docs/current/functions/setdigest.html)
- [Trino 484: DataSketches functions](https://trino.io/docs/current/functions/datasketches.html)
- [Trino source: ApproximateDoublePercentileAggregations](https://github.com/trinodb/trino/blob/master/core/trino-main/src/main/java/io/trino/operator/aggregation/ApproximateDoublePercentileAggregations.java)
- [Spark 4.3: Aggregate functions](https://spark.apache.org/docs/latest/api/sql/agg-functions/)
- [Spark 4.3: Sketch functions](https://spark.apache.org/docs/latest/api/sql/sketch-functions/)
- [Spark source: HyperLogLogPlusPlusHelper](https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/util/HyperLogLogPlusPlusHelper.scala)
- [Spark source: RewriteDistinctAggregates](https://github.com/apache/spark/blob/v4.3.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/optimizer/RewriteDistinctAggregates.scala)
- [Athena engine version 3 functions](https://docs.aws.amazon.com/athena/latest/ug/functions-env3.html)
- [Apache DataSketches: Theta Sketch Accuracy](https://datasketches.apache.org/docs/Theta/ThetaAccuracy.html)
- [Apache DataSketches: Theta Sketch Set Operations Accuracy](https://datasketches.apache.org/docs/Theta/ThetaSketchSetOpsAccuracy.html)
- [Flajolet et al., HyperLogLog (2007)](https://algo.inria.fr/flajolet/Publications/FlFuGaMe07.pdf)
- [Heule et al., HyperLogLog in Practice (2013)](https://research.google/pubs/hyperloglog-in-practice-algorithmic-engineering-of-a-state-of-the-art-cardinality-estimation-algorithm/)

## English summary

COUNT(DISTINCT) has to gather every distinct value, and its results cannot be added across days or segments. HyperLogLog hashes each value, uses some bits to pick a register, and keeps the longest run of leading zeros per register. It then estimates the count with a harmonic mean, so one lucky register cannot inflate the result, and the standard error is about 1.04/√m. Two sketches merge by taking the register-wise maximum, so a table of daily sketches can answer weekly and monthly unique counts in Trino (approx_set, merge, cardinality) or Spark 3.5+ (hll_sketch_agg, hll_union_agg, hll_sketch_estimate). Theta sketches keep a real hash sample, which adds intersections and differences, and T-digest or KLL sketches do the same job for percentiles. My metric table post counts weekly users from raw logs for exact numbers. Daily sketches would trade that exactness for a fixed 1-2% error and far less rescanning, which fits dashboards but not billing.
