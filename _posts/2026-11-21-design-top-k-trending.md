---
title: "지역별 실시간 급상승 검색어 상위 10개 설계"
date: 2026-11-21 06:23:00 +0900
categories: [System Design, Real-time Analytics]
tags: [top-k, heavy-hitters, count-min-sketch, flink, redis, system-design]
description: "초당 10만 건 검색 이벤트에서 지역별 인기·급상승 검색어 상위 10개를 Count-Min Sketch와 Flink로 1분마다 갱신하는 구조를 설계한다."
mermaid: true
---

지역마다 최근 1시간 동안 많이 검색된 키워드 10개를 1분마다 새로 보여 주는 기능을 만든다. 검색 이벤트는 초당 10만 건 가까이 들어오고, 키워드 종류는 수백만 개다. 트래픽은 인기 키워드 몇 개에 몰린다. 봇 하나가 같은 검색어를 수천 번 넣어도 목록이 흔들리면 안 된다. 게다가 사람들이 보고 싶은 건 늘 많이 찾는 "날씨"가 아니라 지금 갑자기 늘어난 키워드다.

기준: Kafka 4.4, Flink 2.3, Redis 8.10, Spark 4.3 (2026-11).

## 요구사항과 규모 가정

지역별로 두 목록을 낸다. 최근 60분 검색 건수 상위 10개(인기)와, 평소보다 많이 늘어난 상위 10개(급상승)다. 목록은 1분마다 바뀌고, 운영자가 막은 키워드는 다음 갱신부터 빠진다. 비용 쪽에서는 스트림 상태를 수 GB 안에 둔다. 규모 숫자는 모두 가정이고 지역은 20개다.

| 항목 | 목표 |
|---|---|
| 신선도 | 분 경계가 지나고 30초 안에 새 목록 (p99) |
| 읽기 지연 | 트렌드 API p99 50ms 이하 |
| 정확도 | 늦게 온 이벤트를 빼면 사후 정확 재계산과 상위 10개가 같다 |
| 보관 | Kafka 3일, 원본 레이크 1년, 분마다 낸 목록 이력 1년 |

```text
일 이벤트      20억 건, 평균 20억 / 86,400초 ≈ 23,000건/초
피크           평균 × 4 ≈ 93,000건/초 → 설계 피크 10만 건/초
원본 크기      20억 × 300 B = 600 GB/일, 피크 대역 10만 × 300 B = 30 MB/s
Kafka 디스크   600 GB × 3일 × 복제 3 = 5.4 TB (압축 전)
레이크         Parquet로 1/5 → 120 GB/일, 1년 약 44 TB
파티션         30 MB/s ÷ 파티션당 5 MB/s = 6개, 10배 여유를 보고 64개
정확 카운트    분당 고유 (지역, 키워드) 100만 × 60분 = 최대 6,000만 항목 × 64 B ≈ 3.8 GB
중복 제거      10분 × 10만 건/초 = 최대 6,000만 (사용자, 키워드) × 50 B = 3 GB
출력           20개 지역 × 10개 × 2종 = 분당 400행
```

위 계산에서 정확 카운트 줄은 Flink가 (지역, 키워드)마다 분별 건수를 그대로 들고 있을 때의 상태 크기다. 중복 제거 줄은 같은 사용자의 같은 검색을 10분 동안 기억하는 데 드는 크기다. 둘 다 수 GB라 스트림 상태 목표 안에 든다.

## 전체 구조

```mermaid
flowchart LR
  A["앱·웹 검색"] --> B["수집 API"] --> K["Kafka (key = user_id)"]
  K --> F1["정규화·봇 필터·중복 제거"] --> F2["로컬 사전 집계 (1초)"]
  F2 --> F3["keyBy(지역, 키워드): 분 버킷, 1시간 합, 점수"] --> F4["keyBy(지역): 상위 10개"]
  F4 --> R["Redis 지역별 sorted set"] --> API["트렌드 API"]
  F4 --> H["목록 이력 테이블"] --> AU["감사: 이력과 비교"]
  K --> L["레이크 원본"] --> S["Spark 시간별 정확 재계산"] --> AU
```

수집 API는 이벤트에 서버 수신 시각을 찍고 `user_id`를 키로 Kafka에 넣는다. 프로듀서는 키 해시로 파티션을 고른다. 그래서 키워드를 키로 쓰면 인기 키워드 하나가 파티션 하나를 채운다. 사용자는 수가 많고 고르게 퍼져 있어서 `user_id`가 낫다.

Flink는 걸러 낸 이벤트를 1분 단위로 세고, (지역, 키워드)마다 1시간 합과 점수를 들고 있다가 지역별로 상위 10개를 고른다. 결과는 Redis에 지역마다 sorted set(멤버마다 점수를 붙여 점수 순으로 정렬해 두는 Redis 자료구조) 하나로 쓴다. 같은 목록을 이력 테이블에도 남긴다. 원본은 레이크에도 쌓이고, Spark가 매시간 같은 규칙으로 다시 세어 이력과 맞춰 본다.

Flink 안에서는 단계마다 키가 다르다. 한 곳에 모여야 값이 정확해지는 단위가 단계마다 달라서다. 사용자별 검색 속도는 사용자 키로 모여야 셀 수 있고, 키워드 건수는 (지역, 키워드)로, 지역 순위는 지역으로 모여야 낼 수 있다. 아래 표의 상태는 연산자가 레코드 사이에 기억해 두는 값이다.

| 단계 | 키 | 상태 |
|---|---|---|
| 필터·중복 제거 | user_id | 사용자별 마지막 수신 시각 |
| 카운트 | (지역, 키워드) | 분 버킷, 1시간 합, 기준선 D |
| 상위 10개 | 지역 | 지역별 후보 맵 |

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| Count-Min Sketch | 해시 d개 × 너비 w 카운터 표. 추정이 실제보다 작지 않다 |
| Space-Saving | 카운터 m개를 두고 새 키에 가장 작은 카운터를 넘겨주는 요약 |
| Misra-Gries | 카운터가 차면 모두에서 1씩 빼는 요약. 추정이 실제보다 크지 않다 |
| 슬라이딩 윈도 | 이벤트마다 끝이 움직이는 창 |
| 호핑 윈도 | 크기 60분, 1분 간격처럼 정해진 간격으로 시작하는 겹치는 창 |
| 분 버킷 | 1분 단위 부분 합. 1시간 합은 버킷을 더하고 빼서 만든다 |
| 로컬-글로벌 집계 | 셔플 전에 부분 합을 내고 셔플 뒤에 합치는 두 단계 집계 |
| salting | 핫 키에 임의 접미사를 붙여 여러 태스크로 나눴다가 다시 합치기 |
| 기준선 | 키워드의 평소 시간당 건수. 급상승 점수의 분모 |

## 정확한 카운트를 고른 이유

질문은 하나다. 키워드 수백만 개를 모두 정확히 셀 만큼 메모리를 쓸지, 오차를 받아들이고 고정된 작은 메모리로 셀지다. 후보는 셋이다. Flink 키 상태에 정확한 건수를 두는 방법, Count-Min Sketch와 힙, Space-Saving이나 Misra-Gries 같은 카운터 요약이다.

Count-Min Sketch는 d행 w열의 카운터 표다. 키가 오면 해시 d개로 행마다 한 칸씩 골라 1을 올린다. 조회할 때는 그 d칸 중 가장 작은 값을 낸다. 다른 키와 같은 칸에 부딪히면 그 칸 값이 커질 뿐 작아지지는 않으므로, 추정은 실제보다 작지 않다. 예를 들어 "날씨"가 실제로 5번 왔는데 한 행에서는 다른 키와 부딪혀 그 칸이 8이고 나머지 행은 5라면, 가장 작은 5를 낸다.

표 크기는 오차 비율 ε과 실패 확률 δ로 정한다. w = ⌈e/ε⌉, d = ⌈ln(1/δ)⌉이면 확률 1−δ로 초과분이 εN 이하다(N은 전체 건수). 스케치는 키 이름을 기억하지 않는다. 그래서 상위 후보 키는 힙(가장 작은 값을 바로 꺼낼 수 있게 정렬해 둔 구조)에 따로 둔다.

Space-Saving은 카운터 m개만 둔다. 없는 키가 오면 가장 작은 카운터를 그 키에 넘기고 1을 더한다. 넘겨받은 키는 앞 키의 건수를 물려받으니 실제보다 크게 센다. 초과분은 N/m 이하이고, N/m보다 많이 나온 키는 반드시 남는다. Misra-Gries는 반대로 카운터가 차면 모든 카운터에서 1씩 뺀다. 그래서 실제보다 작게 세고, 카운터 k개일 때 최대 N/(k+1)까지 덜 센다.

숫자를 넣으면 경계가 보인다. 피크 1시간에 한 지역 이벤트는 10만 × 3,600 / 20 = 1,800만 건이다. ε = 0.0001, δ = 0.01이면 w = 27,183, d = 5다. 32비트 카운터로 약 544KB이고 초과분 상한은 1,800건이다. 카운터 1만 개짜리 Space-Saving도 상한이 1,800건이다. 10위 키워드가 시간당 수천 건이라면 이 오차로 9위와 12위가 뒤바뀔 수 있다.

Redis의 Top-K도 같은 부류다. HeavyKeeper(다른 키가 같은 칸에 오면 칸 주인의 건수를 확률적으로 깎는데, 건수가 클수록 덜 깎여서 큰 키만 남는 알고리즘)로 감쇠하며 센다. 문제는 명령 목록에 병합이 없다는 점이다. 1분짜리 스케치 60개를 합쳐 1시간 창을 만들 수 없다.

이 설계는 정확한 카운트를 고른다. 상태는 3.8GB이고 subtask(연산자를 병렬도만큼 복제한 것 중 실제로 한 스레드에서 도는 실행 단위 하나) 64개에 나누면 하나당 60MB 정도다. 정확히 세면 배치 재계산과 목록이 그대로 같아야 한다. 그래서 감사는 같은지 다른지만 보면 된다.

대가는 꼬리 키(검색이 드문 키워드)다. 한 번 검색된 키워드도 한 시간 동안 상태에 남는다. 규모가 커지면 이 꼬리가 상태 대부분을 차지한다.

## 1시간 창은 분 버킷을 더하고 뺀다

슬라이딩 윈도는 이벤트가 올 때마다 창 끝이 움직이지만, 목록은 1분에 한 번만 읽힌다. 그러니 1분마다 끝나는 창이면 된다. 크기 60분, 간격 1분인 호핑 윈도가 그렇다. 10:00~11:00, 10:01~11:01처럼 창이 1분씩 밀리며 겹친다. Flink SQL로 바로 쓰면 이런 모양이다.

```sql
-- 구조만 보여 주는 스케치 (Flink 2.3 SQL). 테이블 이름은 예로 지었다
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (
      PARTITION BY window_start, window_end, region ORDER BY cnt DESC) AS rn
  FROM (
    SELECT window_start, window_end, region, keyword, COUNT(*) AS cnt
    FROM TABLE(HOP(TABLE clean_searches, DESCRIPTOR(recv_time),
                   INTERVAL '1' MINUTE, INTERVAL '60' MINUTE))
    GROUP BY window_start, window_end, region, keyword))
WHERE rn <= 10;
```

안쪽 쿼리는 창마다 (지역, 키워드) 건수를 세고, 바깥 쿼리는 창과 지역마다 건수 순으로 번호를 매겨 10위까지 남긴다. `HOP`은 간격이 크기보다 작으면 한 행을 겹치는 여러 창에 넣는다. 10:30에 온 검색 한 건은 10:30을 포함하는 60개 창에 모두 들어간다. 이 패턴을 Window Top-N이라 부른다. 창이 끝날 때 한 번만 결과를 내고 중간 상태를 지운다. 인기 목록만 필요하면 이걸로 충분하다.

급상승 점수에는 1시간보다 긴 기준선이 필요하다. 그래서 이 설계는 1분 `TUMBLE`(겹치지 않고 1분씩 잘라 붙인 창) 집계까지만 SQL로 쓴다. 그 뒤는 `KeyedProcessFunction`(키마다 상태와 타이머를 직접 다루는 Flink 저수준 함수)으로 짠다.

(지역, 키워드)마다 분 버킷 맵과 누적 합을 둔다. 새 분이 오면 누적 합에 더한다. 그리고 60분 뒤에 울리는 이벤트 시간 타이머를 건다. 타이머가 울리면 그 버킷을 누적 합에서 빼고 지운다. 예를 들어 10:00 분 버킷이 5건이면 그 버킷이 들어올 때 합에 5를 더하고, 60분 뒤 그 버킷이 창에서 빠질 때 5를 뺀다. 창 길이와 상관없이 키마다 분당 일이 두 번이다.

이벤트 시각은 서버 수신 시각이다. 워터마크(지금까지 본 가장 큰 이벤트 시각에서 허용 지연을 뺀 기준 시각. 이벤트 시각이 이보다 이른 데이터는 버려질 수 있다)는 10초 뒤처지게 둔다. 단말 시계를 믿지 않으니 늦은 이벤트는 파이프라인 지연에서만 생긴다.

## 두 단계로 모으고 핫 키를 푼다

핫 키(트래픽이 몰리는 소수의 키)를 그대로 키로 나누면 그 키를 맡은 subtask 하나에 일이 몰린다. 그래서 셔플(같은 키를 같은 subtask로 모으려고 데이터를 다시 나눠 보내는 일) 전에 한 번 줄여서 보낸다.

첫 단계는 사용자 키로 나뉜 필터 subtask 안에서 1초 또는 5,000건마다 (지역, 키워드, 분) 건수를 합쳐 내보낸다. 초당 5,000번 검색되는 키워드도 subtask 64개가 1초에 한 행씩, 초당 64행이 된다. 꼬리 키는 1초에 한두 건이라 합쳐도 거의 줄지 않는다.

SQL로 짤 때도 같은 두 단계를 켤 수 있다. 셔플 앞에서 부분 합을 내고(로컬 집계) 셔플 뒤에서 합치는(글로벌 집계) 방식이다. 설정은 `table.optimizer.agg-phase-strategy`(기본 `AUTO`)를 `TWO_PHASE`로 두는 것이다. 그룹 집계에서는 mini-batch(레코드를 하나씩 처리하지 않고 잠깐 모았다가 한꺼번에 처리하는 방식)가 켜져 있어야 한다(`table.exec.mini-batch.enabled` 기본 `false`). 윈도 TVF 집계는 mini-batch가 늘 켜져 있다.

둘째 단계는 (지역, 키워드) 해시로 나뉘어 키마다 주인 subtask가 하나다. 1시간 합이 100건 이상인 키만 값이 바뀔 때 셋째 단계로 보낸다. 100건 아래로 내려가면 삭제를 보낸다.

셋째 단계는 지역으로 나뉘어 지역별 후보 맵을 든다. 워터마크가 분 경계를 넘으면 운영자 차단 목록을 뺀 뒤 상위 10개를 고른다. 차단 목록은 broadcast(모든 subtask에 같은 값을 복사해 보내는 방식)로 받는다. 들어오는 행이 분당 수만 개라 지역 20개가 키라도 부담이 없다. 10위가 100건보다 충분히 크기만 하면 이 목록은 정확하다.

반대로 source마다 따로 뽑은 상위 10개를 합치면 틀린다. 예를 들면 이렇다.

- source 1: A~J가 각 101건, X가 100건
- source 2: K~T가 각 101건, X가 100건

X는 합계 200건으로 전체 1위다. 그런데 두 곳 모두에서 11위라 잘린다. 그래서 상위 10개는 키별 합계가 다 모인 셋째 단계에서만 고른다. 둘째 단계는 1시간 합이 100건 이상인 키를 모두 보낸다.

사전 집계로도 못 버티는 키가 있으면 salting을 쓴다. 키를 (지역, 키워드, hash(user_id) % 8)로 나눠 세고, 다음 단계에서 (지역, 키워드)로 8개를 합친다. 셔플이 하나 늘고, 분 합계는 워터마크가 그 분을 닫아야 나온다. 이 규모에서는 사전 집계로 충분하다.

핫 키는 subtask 하나만 바쁘고 그 위쪽이 백프레셔(아래쪽이 느려서 위쪽이 데이터를 보내지 못하고 기다리는 상태)로 보이는 모양으로 드러난다. Web UI에서 읽는 법은 [Flink 런타임과 백프레셔 글](/posts/flink-runtime-and-backpressure/)에 있다.

## 많이 나온 것보다 갑자기 는 것

| 점수 | 식 | 얻는 것 | 문제 |
|---|---|---|---|
| 1시간 건수 | c | 단순하고 배치와 그대로 대조된다 | 늘 많은 키워드가 고정된다 |
| 시간 감쇠 건수 | Σ 건수 × 2^(−경과/h) | 최근 쪽에 가중을 준다 | 여전히 규모 순이다 |
| 기준선 대비 비율 | (c + α) / (b + α) | 평소 대비 증가를 잡는다 | 키마다 기준선 상태가 필요하다 |

급상승 목록은 비율을 쓴다. 지금 1시간 건수 c를 평소 시간당 건수 b로 나눈다. 남은 문제는 b를 어떻게 키마다 싸게 들고 있느냐다.

기준선 b는 키마다 감쇠 합 D 하나로 만든다. D는 옛 값일수록 작은 가중을 주며 더한 합이다. 반감기 H가 지나면 그 값의 가중은 절반이 된다. 여기서 D에 더하는 시점이 중요하다. 1시간 창에서 빠지는 분 버킷을 그때 D에 더한다. 그래서 지금 급증한 건수는 아직 D에 들어가지 않고, 기준선을 끌어올리지 않는다.

D를 시간당 건수로 되돌리는 식도 필요하다. 반감기 H분인 D는 분당 r건이 꾸준할 때 r·H/ln 2에 가까워진다. 이 식을 r에 대해 풀고 60을 곱하면 b = 60·D·ln 2 / H다.

H = 24시간, α = 50으로 두고 두 키워드를 넣어 보면 이렇다.

- 평소 시간당 40건이 900건이 된 키워드: (900 + 50) / (40 + 50) ≈ 10.6
- 평소 30,000건이 33,000건이 된 "날씨": 33,050 / 30,050 ≈ 1.1

α는 2건이 10건이 되는 잡음을 누른다. α가 없으면 그 비율은 5배지만, α가 있으면 60 / 52 ≈ 1.2다. 그리고 c가 100건 아래면 후보에서 뺀다.

24시간 감쇠는 낮과 밤을 섞는다. 그래서 매일 아침 오르는 키워드가 급상승으로 보일 수 있다. 그때는 배치가 4주치 같은 시간대 평균을 계산해 조회 테이블로 주는 쪽으로 바꾼다.

세지 않을 검색은 집계 전에 거른다. 먼저 같은 키워드가 여러 키로 갈라지지 않게 정규화한다. 유니코드 NFC(같은 글자를 여러 바이트 조합으로 쓸 수 있는 것을 한 가지로 맞추는 정규화), 소문자 변환, 공백 정리다. 그다음 상류 봇 판정 플래그가 붙은 이벤트와 알려진 크롤러를 뺀다.

사용자(비로그인은 기기 ID)마다 분당 60건을 넘는 검색은 버린다. 같은 사용자의 같은 키워드는 10분에 1건만 센다. 10분 판정은 상태에 남긴 마지막 수신 시각과 비교해서 한다. 상태 TTL(상태를 자동으로 지우는 만료 시간)은 청소에만 쓴다. 이러면 계정 하나가 키워드 하나에 보탤 수 있는 건 시간당 6건이다. 계정 여러 개로 나눠 넣는 조작은 이 필터로 막히지 않는다.

## 선택지 비교

| | Flink 정확 카운트 + Redis (이 설계) | Flink 스케치 (CMS + 힙, Space-Saving) | 실시간 OLAP에 원본을 넣고 매분 쿼리 |
|---|---|---|---|
| 상위 10개 | 늦은 데이터만 빼면 정확 | 경계 근처 순위가 오차 안에서 바뀐다 | 정확 |
| 메모리, 연산 | 키 수에 비례, 3.8GB | 지역·분마다 수백 KB로 고정 | 매분 1시간 원본(피크 3.6억 행)을 지역별로 집계 |
| 1시간 창 | 분 버킷 더하고 빼기 | CMS는 분 스케치끼리 더하고 뺀다. Space-Saving은 합칠 수만 있다 | 쿼리 시간 범위 |
| 먼저 커지는 비용 | 꼬리 키 상태 | 오차, ε를 줄이면 메모리 | 쿼리 연산량 |

## 장애와 재처리

Flink가 재시작하면 체크포인트(모든 연산자 상태와 source 읽기 위치를 같은 순간 기준으로 함께 저장해 둔 스냅숏)에서 키 상태와 Kafka 오프셋을 같이 되돌린다. 이벤트 시간 창이라 다시 읽어도 분 버킷은 같은 값이 된다. Redis 쓰기는 덮어쓰기라 같은 분 목록을 두 번 써도 결과가 같다. 다만 재시작 직후에는 체크포인트 뒤의 분 목록을 다시 쓰느라 `asof`(목록이 어느 분 기준인지 적어 둔 값)가 잠깐 뒤로 갈 수 있다.

읽는 쪽이 반쯤 바뀐 목록을 보면 안 된다. 그래서 지우기와 쓰기는 트랜잭션 하나로 묶는다. Redis 트랜잭션의 명령은 순서대로 한 번에 실행되고, 그 사이에 다른 클라이언트 요청이 끼지 않는다.

아래에서 `MULTI`와 `EXEC` 사이의 세 명령이 한 덩어리다. 옛 목록을 지우고, 새 점수로 목록을 채우고, 기준 시각을 적는다. 마지막 `ZRANGE`는 API가 읽는 쪽이다. 점수가 높은 순으로 10개를 점수와 함께 가져온다.

```text
MULTI
DEL  trending:{seoul}:rising
ZADD trending:{seoul}:rising 10.6 "키워드a" 7.2 "키워드b" ...
SET  trending:{seoul}:asof 202611210622
EXEC
ZRANGE trending:{seoul}:rising 0 9 REV WITHSCORES
```

Redis Cluster는 키를 해시해 16,384개 슬롯 중 하나에 넣고, 트랜잭션 안의 키는 모두 같은 슬롯에 있어야 한다. 키에 `{...}`가 있으면 중괄호 안의 문자열만 해시한다. 그래서 두 키에 같은 해시 태그 `{seoul}`을 붙여 클러스터에서도 한 슬롯에 둔다. 클러스터 슬롯과 키가 사라지는 경로는 [Redis 중복 거르기 글](/posts/redis-dedup-and-windows/)에 있다.

API는 `asof`가 3분 넘게 멈추면 이력 테이블의 마지막 목록을 낸다. 응답은 서버 로컬에 몇 초 캐시한다. 캐시를 어디에 둘지는 [읽기 API 캐시 글](/posts/read-api-caching/)에 정리했다.

이상한 이벤트도 잡을 멈추지 않게 따로 뺀다. 10초보다 늦은 이벤트는 side output(본 결과와 따로 빼내는 보조 출력 스트림)으로 빼서 센다. 파싱이 안 되는 이벤트는 DLQ(처리 못 한 레코드를 따로 모으는 토픽)로 보낸다.

봇 규칙을 바꾸면 스트림은 앞으로만 적용된다. 1시간 창은 60분 안에 새 규칙으로 바뀐다. 과거 이력은 Spark가 레이크에서 그 시간대를 다시 계산해 덮어쓴다.

체크포인트까지 잃으면 Kafka에서 마지막 1시간 남짓을 다시 읽어 창을 채운다. D는 배치가 레이크에서 계산해 초기 상태로 넣는다. D가 비어 있는 동안에는 모든 키의 b가 0이다. 그러면 점수가 (c + α) / α라 c 순서와 같아지고, 급상승 순서가 인기 순서와 같아진다.

감사 배치는 매시간 같은 정규화와 필터를 수신 시각 순서로 적용해 (지역, 키워드)를 센다. 그리고 `ROW_NUMBER() <= 10`으로 자른다. Spark의 `GROUP BY` 집계는 셔플 앞에서 `partial_count`로 부분 합을 낸다. 스트림의 사전 집계와 같은 원리라 핫 키가 덜 아프다. AQE(셔플이 끝난 뒤 실제 데이터 크기를 보고 남은 실행 계획을 다시 고르는 기능)가 `GROUP BY` skew(일부 키에 데이터가 쏠리는 것)를 쪼개 주지 않는다는 점은 [Spark 셔플과 skew 글](/posts/spark-shuffle-and-skew/)에 있다.

| 지표 | 경고 기준 |
|---|---|
| 결과 신선도, 현재 시각과 `asof`의 차이 | 3분 초과 |
| Kafka 컨슈머 lag | 5분 넘게 증가 |
| 늦어서 버린 이벤트 비율 | 0.1% 초과 |
| subtask `busyTimeMsPerSecond` 최댓값 / 중앙값 | 3배 넘게 10분 지속 |
| 감사 일치, 배치 상위 10개와 겹친 수 | 10개 중 9개 미만 |
| 필터로 버린 비율 | 지난주 같은 시간의 2배 |

## 규모가 10배가 되면

피크가 초당 100만 건, 300MB/s가 되면 파티션은 300 ÷ 5 = 60개가 필요하다. 64개는 여유가 없으니 128개로 늘린다.

먼저 터지는 곳은 키워드 단계가 아니라 사용자 단계다. 키워드 핫 키는 사전 집계가 흡수한다. 하지만 초당 1만 건을 넣는 봇 하나는 사용자 키로 나뉜 필터의 subtask 하나에 몰린다. 그래서 source subtask 안에서 키를 나누기 전에 사용자별 대략적인 속도 제한을 한 번 더 건다. 반복되는 대량 발신은 수집 API에서 막는다.

중복 제거 상태도 30GB가 된다. 이때는 (사용자, 키워드) 정확 집합을 버린다. 대신 후보 키에만 분 단위 HyperLogLog(해시 값의 앞자리 0 개수로 고유 수를 추정하는 스케치)로 사용자 수를 센다. HLL 스케치를 저장해 두고 긴 기간은 합쳐서 내는 방식은 [근사 집계 글](/posts/approximate-aggregation/)에 있다.

정확 카운트 상태는 38GB가 되고 대부분 꼬리 키다. 여기서 스케치를 문지기로 쓴다. 둘째 단계 subtask마다 분 단위 Count-Min Sketch를 두고, 그 분의 추정이 3 이상인 키만 정확한 버킷에 넣는다. 그 분에 한두 번 나온 키워드는 대부분 상태에 들어오지 않는다.

이 문지기가 놓치는 양은 정해져 있다. 추정은 실제보다 작지 않다. 그래서 추정이 3 미만으로 걸러진 키는 실제로도 그 분에 2건 이하다. 키마다 분당 최대 2건, 시간당 120건까지 덜 센다. 감사 기준도 같은지에서 시간당 120건 안인지로 바뀐다. Redis와 API는 분당 400행 그대로다.

## 참고 자료

- [Apache Flink 2.3 Windowing TVF](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/reference/queries/window-tvf/)
- [Apache Flink 2.3 Window Top-N](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/sql/reference/queries/window-topn/)
- [Apache Flink 2.3 Performance Tuning (mini-batch, local-global)](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/tuning/)
- [Apache Flink 2.3 Table Configuration](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/table/config/)
- [Apache Kafka 4.4 Producer Configs (partitioner.class)](https://kafka.apache.org/44/configuration/producer-configs/)
- [Redis Transactions](https://redis.io/docs/latest/develop/using-commands/transactions/)
- [Redis Top-K](https://redis.io/docs/latest/develop/data-types/probabilistic/top-k/)
- [Cormode, Muthukrishnan, An Improved Data Stream Summary: The Count-Min Sketch and its Applications (2005)](https://www.cs.ox.ac.uk/people/graham.cormode/pubs/html/CormodeMuthukrishnan04CMJalg.html)
- [Metwally, Agrawal, El Abbadi, Efficient Computation of Frequent and Top-k Elements in Data Streams (2005)](https://www.cs.ucsb.edu/sites/default/files/documents/2005-23.pdf)
- [Misra, Gries, Finding Repeated Elements (1982)](https://doi.org/10.1016/0167-6423(82)90012-0)
- [Agarwal et al., Mergeable Summaries (2012)](https://www.cs.utah.edu/~jeffp/papers/merge-summ.pdf)

## English summary

This design shows the top 10 popular and rising search keywords per region over the last hour, refreshed every minute. Flink counts exactly in one-minute buckets keyed by region and keyword, keeps a rolling hourly sum by adding the new bucket and subtracting the expired one, and merges per-region candidates in a small final stage. Local pre-aggregation absorbs hot keywords, and the rising score divides the hourly count by a decayed baseline that only receives minutes after they leave the window. Results go to one Redis sorted set per region in a single transaction, and an hourly Spark job recounts the same data so the lists can be compared exactly. Sketches such as Count-Min come in only at ten times the load, where they keep the long tail of rare keywords out of state at a bounded undercount.
