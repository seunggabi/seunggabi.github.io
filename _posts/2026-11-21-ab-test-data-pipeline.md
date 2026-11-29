---
title: "배정부터 SRM 검사까지 A/B 테스트 데이터 파이프라인"
date: 2026-11-21 05:27:00 +0900
categories: [Batch & Query, SQL]
tags: [ab-test, experimentation, spark, sql, statistics, concept]
description: "50:50 실험에서 대조군과 실험군 인원이 어긋나는 SRM 문제를 출발점으로, 해시 버킷팅 배정부터 노출 로깅, SRM 검사까지 A/B 테스트 데이터 파이프라인을 정리한다."
---

50:50으로 나눈 실험의 분석 테이블에 대조군 100,000명, 실험군 98,000명이 들어왔다고 하자. 비율로는 50.5% 대 49.5%라 우연처럼 보인다. 그런데 카이제곱 검정(관측한 인원이 기대한 인원과 우연 이상으로 다른지 재는 검정)의 p-value는 0.00001보다 작다. p-value는 "정말 50:50으로 나눴다면 이만큼 어긋날 확률"이다. 10만 번에 한 번도 안 일어날 일이 일어났으니, 배정 어딘가가 고장 났다고 봐야 한다.

이 상태에서 실험군 전환율이 올랐다는 숫자는 믿을 수 없다. 빠진 2,000명이 왜 빠졌는지가 결과와 엮여 있을 수 있기 때문이다. 예를 들어 실험군 화면이 느려서 참을성 없는 사용자 2,000명이 노출 전에 떠났다면, 남은 실험군은 원래 더 잘 사는 사람들 쪽으로 기운다.

A/B 테스트가 틀리는 곳은 통계 공식보다 배정, 로그, 조인 같은 데이터 쪽인 경우가 많다. 용어와 검사 기준은 Kohavi, Tang, Xu의 *Trustworthy Online Controlled Experiments*(2020)와 Microsoft 실험 플랫폼(ExP) 팀의 논문을 따랐다.

버전은 Spark 4.3 기준이다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| 해시 버킷팅 | `hash(salt, 단위 ID) mod N`으로 버킷을 정하고 버킷 범위로 variant를 고른다 |
| 실험별 salt | 실험마다 해시 입력을 바꿔 이전 실험의 배정과 독립되게 한다 |
| 무작위 단위, 분석 단위 | 배정을 나누는 단위(보통 사용자)와 지표 분모가 세는 단위(세션, 페이지뷰) |
| 노출(트리거) | 바뀐 화면이나 로직에 단위가 실제로 닿은 시점 |
| counterfactual 로깅 | 대조군도 실험군이었다면 바뀌었을 지점에서 같은 노출 로그를 남긴다 |
| SRM | 관측한 variant 비율이 설정한 비율과 다른 상태 |
| delta method | 비율 지표의 분산을 무작위 단위별 합계로 근사하는 방법 |
| CUPED | 실험 전 기간의 같은 지표로 분산을 줄이는 보정 |
| peeking | 결과를 계속 보다가 유의해지는 순간 멈추는 것. 거짓 양성이 늘어난다 |
| 가드레일 지표 | 목표는 아니지만 나빠지면 안 되는 지표와 신뢰성 검사 |

## 사용자를 어떻게 나누나

배정은 저장된 표를 찾지 않고 함수로 정한다. 사용자 ID를 해시해 큰 정수로 바꾸고, 1000으로 나눈 나머지를 버킷 번호로 쓴다. 해시가 123,456,789라면 버킷은 789다. 버킷 0~499는 실험군, 500~999는 대조군처럼 범위로 variant를 고른다. 이 방식을 해시 버킷팅이라 부르고, 식으로는 `hash(salt, 단위 ID) mod N`이다.

같은 입력은 언제나 같은 버킷이 된다. 그래서 서버가 몇 대든, 몇 번 다시 계산하든 같은 사용자는 같은 variant를 받는다. 한 번 정해진 배정이 바뀌지 않는 이 성질을 sticky 배정이라 한다.

배정 결과를 따로 저장하지 않아도 되고, 분석 쪽에서 같은 함수로 다시 계산해 맞는지 확인할 수도 있다. 그러려면 해시 함수는 어느 언어에서나 같은 값이 나오는 것을 고른다.

Spark의 `xxhash64`는 이 점에서 불편하다. 내부 seed(해시 계산의 시작값)로 42를 쓰고 음수도 돌려준다. 음수의 나머지가 음수로 나오지 않게 `%` 대신 `pmod`가 필요하고, seed가 다르면 앱 쪽 xxHash 라이브러리와 값이 달라질 수 있다. md5는 구현과 상관없이 같은 16진 문자열을 돌려준다.

아래 SQL은 실험 ID와 사용자 ID를 이어 붙여 md5를 구하고, 앞 8자리 16진수를 정수로 바꿔 1000으로 나눈 나머지를 버킷으로 쓴다. 주석처럼 Python으로 같은 계산을 해도 같은 값이 나온다.

```sql
-- Spark 4.3. Python의 int(md5(...).hexdigest()[:8], 16) % 1000과 같은 값
SELECT user_id,
       CAST(conv(substr(md5(concat('checkout_button_v2', ':', user_id)), 1, 8), 16, 10) AS BIGINT) % 1000 AS bucket
FROM users;
```

## 실험마다 salt를 왜 바꾸나

salt는 해시에 함께 넣는 실험별 문자열이다. 위 예에서는 실험 ID `checkout_button_v2`가 salt다.

salt가 없으면 모든 실험에서 버킷 0~499가 늘 같은 사람이다. 앞 실험이 이 사람들의 행동을 바꿔 놓으면 다음 실험의 실험군에 그 영향이 남는다. 이렇게 앞 실험의 영향이 다음 실험으로 넘어오는 것을 carryover 효과라 한다.

Kohavi 등(2012)이 보고한 사례에서는 carryover 효과가 실험이 끝난 뒤 3주가량 이어졌다. 나쁜 경험을 준 버그가 있던 실험은 3개월이 지나도 원래 수준으로 돌아오지 않았다. 그래서 실험마다 다른 해시 seed로 다시 섞는다. 위 예에서 실험 ID를 salt로 넣은 이유다.

다시 섞은 배정은 실험 전 기간의 로그에도 그대로 적용할 수 있다. 실험을 켜기 전 며칠을 새 배정으로 나눠 비교하면, 두 그룹이 아무 처리 없이도 같은지 보는 A/A 테스트가 된다. 이미 지난 로그를 쓰니 시간을 들이지 않는 회고형이다. 핵심 지표가 이미 갈려 있으면 salt를 바꿔 다시 나눈다.

## 실험군 비율을 키울 때 무엇을 지키나

비율을 키울 때도 해시는 그대로 둔다. 실험군을 `bucket < T`, 대조군을 `bucket >= 1000 - T`로 두고 T만 키운다.

T가 50이면 실험군은 버킷 0~49, 대조군은 950~999다. T를 500으로 늘리면 실험군은 0~499, 대조군은 500~999가 된다. 새로 들어오는 사람은 원래 실험 밖에 있던 가운데 버킷 50~949뿐이고, variant를 바꾸는 사람은 없다.

실험 중에 salt를 바꾸면 모두가 다시 섞여 sticky가 깨진다.

## 무작위 단위로 어떤 ID를 쓰나

무작위 단위는 오래 유지되는 ID여야 한다. [로그 수집 API 글](/posts/log-collection-api/)의 트랜잭션 ID 쿠키는 30분 동안 요청이 없으면 새 UUID가 된다. 세션을 묶는 데는 맞다. 하지만 사용자 단위 실험의 키로 쓰면 같은 사람이 다음 방문에서 다른 variant를 받을 수 있다. 로그인 ID나 오래 유지되는 기기 ID가 무작위 단위 후보다.

## 배정 로그와 노출 로그는 무엇이 다른가

배정은 "이 사용자가 어느 variant인가"에 답한다. 노출은 "이 사용자가 바뀐 부분에 실제로 닿았는가"에 답한다.

결제 버튼 실험에서 앱을 연 모든 사용자에게 배정이 이뤄져도 결제 화면까지 오는 사람은 일부다. 결제 화면에 오지 않은 사람은 어느 쪽이든 경험이 같다.

이들을 분석에 넣으면 효과가 희석된다. 차이를 만드는 사람은 그대로인데 분모와 잡음만 늘기 때문이다. 배정 10,000명 중 1,000명만 결제 화면에 와서 그 안에서 전환율이 2%p 올랐다면, 10,000명 전체로 보면 차이는 0.2%p로 줄어든다. Kohavi의 책은 이것을 triggering으로 다루고, 노출된 사용자만 분석하라고 한다.

## 노출 로그는 어떻게 남기나

노출 로그는 두 variant에서 같은 코드 위치, 같은 조건으로 남겨야 한다. 대조군은 화면이 바뀌지 않으니 로그를 빼먹기 쉽다.

그래서 대조군에서도 "실험군이었다면 바뀌었을 지점"에 같은 노출 로그를 남긴다. 실제로는 일어나지 않은 경우를 기록한다는 뜻에서 이것을 counterfactual 로깅이라 부른다. 이것이 없으면 노출 사용자 수가 실험군 쪽으로 크게 기운 SRM이 생긴다.

노출 로그에는 `experiment_id`, `variant`, `user_id`, `exposure_ts`가 있으면 된다. 분석에는 이것을 이렇게 정리해 쓴다.

- 노출 로그는 사용자마다 여러 번 찍힌다. 분석에는 실험과 사용자별 첫 노출 시각 하나만 남긴다.
- 한 사용자가 두 variant에 모두 찍혔다면 ID가 바뀌었거나 캐시가 다른 variant를 보여 준 것이다. 이런 사용자는 따로 세어 둔다.
- 지표 이벤트는 첫 노출 이후, 실험 종료 전 것만 붙인다. 노출 전에 일어난 구매는 처리의 영향을 받을 수 없다.

기준 시각과 시간 창을 정하는 문제는 [퍼널 분석 글](/posts/funnel-analysis/)의 전환 시간 창과 같다.

## 분석 테이블은 어떤 모양이어야 하나

분석은 원천 이벤트를 다시 읽지 않고, 실험과 사용자마다 한 행인 테이블 하나에서 끝나게 만든다. 행에는 variant, 첫 노출 시각, 그리고 더할 수 있는 사용자별 합계를 넣는다.

아래 SQL은 먼저 노출 로그에서 사용자별 첫 노출 시각과 variant를 구한다. 그다음 첫 노출부터 실험 종료 전까지의 이벤트를 붙여 페이지뷰, 클릭, 구매 수를 센다. 두 variant에 모두 찍힌 사용자(`variant_cnt`가 1이 아닌 사용자)는 뺀다.

```sql
-- Spark 4.3. 테이블과 컬럼 이름은 지어낸 것이다
CREATE OR REPLACE TEMP VIEW user_metrics AS
WITH first_exposure AS (
  SELECT user_id, MIN(exposure_ts) AS first_ts,
         MIN(variant) AS variant, COUNT(DISTINCT variant) AS variant_cnt
  FROM exposures
  WHERE experiment_id = 'checkout_button_v2'
  GROUP BY user_id
)
SELECT f.user_id, f.variant, f.first_ts,
       COUNT(e.event_ts) FILTER (WHERE e.event_name = 'page_view') AS page_views,
       COUNT(e.event_ts) FILTER (WHERE e.event_name = 'click')     AS clicks,
       COUNT(e.event_ts) FILTER (WHERE e.event_name = 'purchase')  AS purchases
FROM first_exposure f
LEFT JOIN events e
  ON e.user_id = f.user_id
 AND e.event_ts >= f.first_ts
 AND e.event_ts < TIMESTAMP '2026-11-15 00:00:00'
WHERE f.variant_cnt = 1
GROUP BY f.user_id, f.variant, f.first_ts;
```

`LEFT JOIN`이어야 노출됐지만 아무 이벤트도 없는 사용자가 0으로 남는다. inner join을 쓰면 이벤트가 없는 사용자가 빠진다. 실험군이 이벤트를 더 만들면 실험군 쪽이 덜 빠지니, 두 variant의 사용자 수가 달라진다. 전환 여부는 `purchases > 0`으로 읽을 때 만든다.

매일 실험 시작일부터 전부 다시 읽기 부담스러우면 `(experiment_id, user_id, dt)` grain(한 행이 무엇 하나를 뜻하는지)으로 하루치 합계를 쌓는다. 분석할 때 사용자별로 더하면 된다. 이벤트 수는 날짜로 더해도 되는 additive 값이라 가능하다. 월요일 클릭 3번, 화요일 2번이면 이틀 합은 5번이다.

고유 사용자 수나 비율을 날짜 행으로 저장하면 이 합산이 깨진다는 점은 [지표 테이블 grain 글](/posts/metric-table-grain/)과 같다. 늦게 온 이벤트는 최근 며칠을 다시 계산해 덮어쓰면 된다. 날짜 범위를 받아 unique 키로 덮어쓰던 [서비스 지표 배치 글](/posts/pyspark-indicator-batch/)의 job 구조가 그대로 맞는다.

## 클릭률 같은 비율 지표는 왜 분산을 따로 구하나

사용자 전환율은 무작위 단위와 분석 단위가 모두 사용자다. 사용자 행끼리 독립이라고 보고 두 비율을 비교하면 된다.

클릭률(CTR)을 클릭 수 / 페이지뷰 수로 정의하면 분석 단위는 페이지뷰가 된다. 그런데 같은 사람의 페이지뷰끼리는 서로 닮았다. 클릭을 잘 하는 사람은 페이지뷰 20개 모두에서 클릭을 잘 한다. 페이지뷰 20개처럼 보여도 실제로는 한 사람 분량의 정보다.

그래서 페이지뷰를 독립 표본으로 놓고 분산을 구하면 실제보다 작게 나온다. Deng 등(2018)의 클러스터 시뮬레이션에서 이렇게 구한 표준오차(추정값이 표본에 따라 흔들리는 폭)는 0.00522였다. 실제 표준편차는 0.00895였고, delta method로 구한 값은 0.00908이었다. 유의하지 않은 차이가 유의하게 보이는 쪽으로 틀린다.

delta method는 독립 단위를 사용자로 되돌리는 방법이다. 사용자마다 클릭 합 S와 페이지뷰 합 N을 두면 사용자 행끼리는 독립이다. CTR은 이 둘의 평균의 비율, 즉 S̄ / N̄ 다. 평균 두 개의 흔들림은 쉽게 구할 수 있으니, 비율의 흔들림을 그 두 흔들림으로 근사한다.

생각은 이렇다. 분자 평균 S̄가 조금 커지면 비율이 커지고, 분모 평균 N̄가 조금 커지면 비율이 작아진다. 둘이 같이 움직이면(페이지뷰가 많은 사람이 클릭도 많으면) 서로 상쇄돼 비율은 덜 흔들린다. 그래서 식은 분자 분산 항, 분모 분산 항, 그리고 둘의 공분산(함께 움직이는 정도)을 빼는 항으로 이뤄진다.

사용자 3명으로 계산해 보면 이렇다.

| 사용자 | 클릭 S | 페이지뷰 N |
|---|---|---|
| 1 | 2 | 10 |
| 2 | 0 | 2 |
| 3 | 4 | 12 |

- S̄ = 2, N̄ = 8이라 CTR은 2/8 = 0.25다. 전체 클릭 6 / 전체 페이지뷰 24와 같다.
- 표본 분산과 공분산은 Var(S) = 4, Var(N) = 28, Cov(S,N) = 10이다.
- 세 항은 4/64 = 0.0625, 2·2·10/512 ≈ 0.0781, 4·28/4096 ≈ 0.0273이다.
- 0.0625 − 0.0781 + 0.0273 ≈ 0.0117을 n = 3으로 나누면 분산은 약 0.0039, 표준오차는 약 0.0625다.

식으로 쓰면 n명일 때 분산은 `(Var(S)/μN² − 2·μS·Cov(S,N)/μN³ + μS²·Var(N)/μN⁴) / n`이다. μS, μN은 S와 N의 평균이다. 필요한 값은 사용자별 행에서 집계 한 번으로 나온다. 두 variant의 `ctr_var`를 더해 제곱근을 씌운 것이 차이의 표준오차다.

아래 SQL은 위 식을 그대로 옮긴 것이다. variant별로 사용자 수, CTR, 그리고 delta method 분산을 한 번에 구한다.

```sql
-- Spark 4.3. variant별 CTR과 delta method 분산
SELECT variant, COUNT(*) AS users,
       SUM(clicks) / SUM(page_views) AS ctr,
       ( VAR_SAMP(clicks) / POWER(AVG(page_views), 2)
         - 2 * AVG(clicks) * COVAR_SAMP(clicks, page_views) / POWER(AVG(page_views), 3)
         + POWER(AVG(clicks), 2) * VAR_SAMP(page_views) / POWER(AVG(page_views), 4)
       ) / COUNT(*) AS ctr_var
FROM user_metrics
GROUP BY variant;
```

이 계산이 되려면 테이블에 사용자별 비율이 아니라 분자와 분모가 따로 있어야 한다. 사용자별 CTR의 평균은 다른 지표다. 위 예에서 사용자별 CTR은 0.2, 0, 0.33이라 평균이 약 0.18이다. 페이지뷰 2개뿐인 사용자 2도 다른 사람과 같은 무게를 받기 때문에 0.25와 다르다.

## SRM 검사는 어떻게 하나

SRM(Sample Ratio Mismatch)은 관측한 variant 비율이 설정한 비율과 다른 상태다. 검사는 효과 분석보다 먼저 돌린다. 인원 배분이 고장 났다면 효과 숫자를 볼 이유가 없다.

검사 방법은 카이제곱 검정이다. 생각은 단순하다. 설정 비율대로라면 몇 명이 들어왔어야 했는지(기대값)를 구하고, 실제 인원과의 차이를 잰다. 차이를 제곱해 방향을 지우고, 기대값으로 나눠 크기를 맞춘다. 10명 차이는 기대 100명에서는 크고 기대 100,000명에서는 작기 때문이다. 이 값을 variant마다 더한 것이 통계량이다.

작은 예로, 50:50 실험에 10명과 6명이 들어왔다면 기대값은 각각 8명이다. (10−8)²/8 + (6−8)²/8 = 0.5 + 0.5 = 1.0이다. 처음의 100,000 대 98,000은 기대값이 각각 99,000이라 1,000²/99,000을 두 번 더해 약 20.2다.

통계량이 얼마나 커야 이상한지는 자유도가 정한다. 자유도는 자유롭게 정할 수 있는 칸의 수다. variant가 둘이면 전체 인원이 정해진 상태에서 한쪽 인원만 알면 다른 쪽이 정해지니 자유도는 1이다.

Microsoft ExP는 거짓 경보를 줄이려고 p < 0.0005를 기준으로 쓰고, 이 검사를 통과해야 결과를 보여 준다. 자유도 1에서 p가 0.0005가 되는 통계량, 즉 임계값은 약 12.12다. 통계량이 12.12보다 크면 SRM으로 본다.

처음의 100,000 대 98,000은 통계량이 20.2라 SRM이다. 같은 비율인 1,000 대 980은 기대값 990에서 10씩 벗어나 통계량이 0.20, p는 0.65라 정상이다. 비율이 같아도 표본이 크면 작은 차이가 드러난다.

아래 SQL은 variant별 인원을 세고, 설정 비율(여기서는 0.5씩)에 전체 인원을 곱해 기대값을 만든 뒤, (관측 − 기대)² / 기대를 더한다.

```sql
-- Spark 4.3. 설정 비율 대비 카이제곱 통계량
WITH counts AS (SELECT variant, COUNT(*) AS n FROM user_metrics GROUP BY variant),
weights AS (SELECT * FROM VALUES ('control', 0.5), ('treatment', 0.5) AS t(variant, weight)),
expected AS (
  SELECT c.n, w.weight * SUM(c.n) OVER () AS e
  FROM counts c JOIN weights w ON c.variant = w.variant
)
SELECT SUM(POWER(n - e, 2) / e) AS chi2 FROM expected;
```

## SRM이 났다면 어디를 보나

ExP는 SRM의 원인을 단계로 나눈다.

- 배정 단계: 잘못된 버킷팅, 깨진 사용자 ID, carryover
- 실행 단계: 한 variant만 리다이렉트를 거치는 경우
- 로그 처리 단계: 잘못된 조인
- 분석 단계: 한쪽에 치우친 조건으로 자르는 경우

데이터 쪽에서 자주 보는 것은 뒤의 둘이다. 위에서 본 inner join이 그렇다. 실험군 행동 때문에 봇 필터에 더 걸리는 사용자도 있다. 처리 이후에 생긴 속성으로 거른 세그먼트도 같은 문제를 만든다.

노출된 사용자만 보는 분석도 따로 SRM을 통과해야 한다. Kohavi의 책은 SRM을 신뢰성 가드레일로 분류한다. 파이프라인에서는 [데이터 품질 검사 글](/posts/data-quality-checks/)의 적재 단계 건수 검사처럼 분석 앞의 관문 자리에 둔다.

## 결과를 매일 보면 왜 안 되나

매일 갱신되는 대시보드는 peeking을 쉽게 만든다. p-value는 표본이 쌓이는 동안 오르내린다. 진짜 효과가 없어도 어느 날 잠깐 0.05 아래로 내려올 수 있다. 계속 보다가 그날 멈추면 거짓 양성 비율이 0.05보다 커진다.

막는 방법은 두 가지다. 표본 수와 기간을 미리 정하고 그때 판단한다. 아니면 계속 봐도 유효하도록 설계된 순차 검정(always-valid p-value)을 쓴다. 파이프라인 쪽에서는 중간 숫자에 계획한 종료일을 함께 표시하는 정도가 할 수 있는 일이다.

## 초반 효과가 진짜인지 어떻게 보나

초반 숫자를 흔드는 효과가 두 가지 있다. 새로움 효과는 새 기능이라 이것저것 눌러 보는 바람에 초반 숫자가 부풀려지는 것이다. primacy 효과는 바뀐 화면에 익숙해지는 동안 기존 사용자가 헤매서 초반 숫자가 낮게 나오는 것이다.

둘 다 날짜별 실험군과 대조군 차이를 그려 보면 드러난다. 차이가 날이 갈수록 줄거나 커진다. 신규 사용자만 따로 보는 방법도 있다. 신규 사용자는 이전 화면을 모르니 두 효과가 없다.

다만 Kohavi 등(2012)은 초기 며칠의 추세 대부분이 이런 효과가 아니라 표본이 작아 생긴 통계적 착시였다고 보고했다.

## 분산을 줄여 더 빨리 결론 내려면

같은 지표라도 사용자마다 원래 수준이 다르다. 평소 페이지뷰가 100인 사람과 2인 사람이 섞여 있으면, 실험 효과보다 사람 사이 차이가 숫자를 더 크게 흔든다. 이 흔들림 중 실험 전 행동으로 미리 알 수 있는 부분을 빼면 남는 잡음이 줄어든다. 이것이 CUPED의 생각이다.

작은 예로 보면 이렇다. 사용자 두 명의 실험 전 페이지뷰 X가 10과 2, 실험 중 페이지뷰 Y가 12와 3이라 하자.

- X의 평균은 6이다. X가 1 늘 때 Y가 얼마나 느는지 보면 (12−3)/(10−2) = 1.125다.
- 각자 평균보다 많이 쓰던 만큼을 Y에서 뺀다. 12 − 1.125·(10−6) = 7.5, 3 − 1.125·(2−6) = 7.5다.
- 보정 전 Y는 12와 3으로 9만큼 벌어져 있었다. 보정 후에는 둘 다 7.5다. 두 점뿐이라 완전히 예측돼 흔들림이 0이 됐다.

식으로는 보정한 지표가 `Y − θ(X − E[X])`이고, `θ = Cov(Y, X) / Var(X)`다. θ는 위 예의 1.125처럼 X가 1 늘 때 Y가 느는 양이고, E[X]는 X의 평균이다.

이렇게 두면 분산이 `1 − ρ²`배가 된다. ρ는 Y와 X의 상관(두 값이 얼마나 함께 움직이는지, −1~1)이다. ρ가 0.7이면 1 − 0.49 = 0.51이라 분산이 약 절반이 된다. 위 예처럼 ρ가 1이면 0이 된다.

실험 전 같은 지표가 가장 좋은 공변량(보정에 쓰는 보조 변수)이었고, Bing에서는 분산이 약 50% 줄었다. 실험 전 값은 처리의 영향을 받지 않아 편향이 생기지 않는다.

데이터 쪽 할 일은 사용자 x 실험 테이블에 `pre_page_views` 같은 실험 전 컬럼을 하나 더 두는 것이다. 실험 전 기간에 없던 신규 사용자는 값이 빈다. 그래서 실험 전 기간에 있었는지를 나타내는 공변량을 함께 둔다.

## 가드레일은 무엇을 지키나

가드레일은 두 종류다. 하나는 조직 가드레일이다. 페이지 로딩 시간처럼 목표 지표가 올라도 나빠지면 안 되는 지표다. 다른 하나는 신뢰성 가드레일이다. SRM처럼 결과를 믿어도 되는지 보는 검사다.

둘 다 같은 사용자 x 실험 테이블에서 계산된다. 그래서 이 테이블의 노출 정의가 틀리면 목표 지표와 가드레일이 함께 틀린다.

## 참고 자료

- [Kohavi, Tang, Xu. Trustworthy Online Controlled Experiments (Cambridge University Press, 2020)](https://experimentguide.com/), 목차: 14장 무작위 단위, 18장 분산 추정, 20장 triggering, 21장 SRM
- [Kohavi et al. Trustworthy Online Controlled Experiments: Five Puzzling Outcomes Explained (KDD 2012)](https://exp-platform.com/puzzling-outcomes/)
- [Fabijan et al. Diagnosing Sample Ratio Mismatch in A/B Testing (Microsoft ExP, 2020)](https://www.microsoft.com/en-us/research/articles/diagnosing-sample-ratio-mismatch-in-a-b-testing/)
- [Microsoft ExP. Patterns of Trustworthy Experimentation: Post-Experiment Stage (2021)](https://www.microsoft.com/en-us/research/articles/patterns-of-trustworthy-experimentation-post-experiment-stage/)
- [Deng, Knoblich, Lu. Applying the Delta Method in Metric Analytics (KDD 2018)](https://arxiv.org/abs/1803.06336)
- [Deng, Xu, Kohavi, Walker. Improving the Sensitivity of Online Controlled Experiments by Utilizing Pre-Experiment Data (WSDM 2013)](https://exp-platform.com/cuped/)
- [Johari, Pekelis, Walsh. Always Valid Inference: Bringing Sequential Analysis to A/B Testing](https://arxiv.org/abs/1512.04922)
- Spark 4.3: [Hash functions (md5, xxhash64)](https://spark.apache.org/docs/latest/api/sql/hash-functions/), [Math functions (conv)](https://spark.apache.org/docs/latest/api/sql/math-functions/)

## English summary

An A/B test result can only be trusted if the data pipeline behind it is right. Assignment should be a deterministic hash of a stable unit ID with a per-experiment salt, so it is sticky and independent of earlier experiments. The 30-minute transaction ID cookie from my log API groups sessions well but is not a stable unit for user-level tests. Exposure logs must be written at the same point in both variants, deduplicated to the first exposure, and joined to metric events with a left join so users without events stay in the table. A per-user, per-experiment table with numerators and denominators supports the SRM chi-square check, delta-method variance for ratio metrics, and CUPED. Keeping additive per-user sums instead of ratios costs a little more storage but lets every later test be computed from one table.
