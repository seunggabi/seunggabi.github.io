---
title: "수집, 적재, 적재 후로 나눈 데이터 품질 검사"
date: 2026-11-20 04:54:00 +0900
categories: [Data Quality, Testing]
tags: [data-quality, dbt, great-expectations, delta-lake, concept]
description: "데이터 품질 검사를 수집, 적재, 적재 후 세 단계로 나누고 각 단계에서 무엇을 묻고 실패하면 어떻게 할지를 dbt Core와 GX Core 예시로 정리한다."
---

[로그 수집 API](/posts/log-collection-api/)는 Kafka로 보내기 전에 로그 한 건마다 스키마 버전, 이벤트 시각, 재생 시간 숫자를 확인했다. 그 로그가 Hive에 쌓인 뒤에는 [Spark Streaming으로 Hive에 쌓은 글](/posts/spark-streaming-to-hive/)의 점검 배치가 지난 14일의 행 수를 날짜와 시간별로 셌다. 둘 다 품질 검사지만, 앞은 한 건을 보고 뒤는 쌓인 테이블을 본다.

검사 위치는 셋으로 나눌 수 있다. 들어오는 한 건을 보는 수집 단계, 한 번에 올린 묶음을 보는 적재 단계, 쌓인 테이블을 시간 축으로 보는 적재 후 단계다. 단계마다 묻는 것이 다르고, 실패했을 때 할 수 있는 일도 다르다.

버전은 dbt Core 1.11, GX Core 1.25 기준이다. GX Core는 Great Expectations의 오픈소스 판으로, 데이터가 지켜야 할 조건을 코드로 적어 검사하는 Python 라이브러리다.

아래 표는 단계마다 묻는 질문, 실패했을 때의 처리, 쓸 수 있는 도구를 정리한 것이다. 도구 이름은 뒤의 각 절에서 풀어 쓴다.

| 단계 | 묻는 것 | 실패하면 | 도구 예 |
|---|---|---|---|
| 수집 | 이 한 건이 스키마와 값 범위에 맞는가 | 버리거나, 고치거나, 표시하고 보낸다 | 애플리케이션 코드, Delta `CHECK` |
| 적재 | 이번에 올린 묶음의 건수와 키가 맞는가 | 올리지 않거나 바꿔 끼우기 전에 멈춘다 | `dropDuplicates`, dbt `unique`, `not_null` |
| 적재 후 | 테이블이 제때, 평소만큼, 평소 모양으로 차 있는가 | 경고를 띄우고 사람이 판단한다 | dbt freshness, 과거 대비 건수 비교, GX `mostly` |

## 수집 단계: 한 건마다 버릴지, 고칠지, 표시할지 정한다

수집 단계에서는 레코드 하나만 보고 판단할 수 있는 것만 검사한다. 스키마 버전, 타입, 값의 범위가 여기에 든다. 어려운 건 검사보다 걸렸을 때 무엇을 하느냐다.

| 처리 | 맞는 경우 | 대가 |
|---|---|---|
| 버림 | 뒤 단계가 읽을 수 없는 레코드(스키마 불일치) | 그 건은 지표에서 빠진다 |
| 고침 | 틀린 값이 뒤 단계를 망가뜨리지만, 대체값이 있는 경우(시각) | 지표가 대체값 기준으로 계산된다 |
| 표시 | 값은 의심스럽지만 레코드 자체는 쓸 만한 경우 | 뒤 단계가 표시를 보고 걸러야 한다 |

수집 API는 세 처리를 모두 썼다. 스키마 버전이 토픽 버전과 다르면 Kafka로 보내지 않았다. 이벤트 시각이 7일 전부터 1일 뒤 사이를 벗어나면 서버 시각으로 바꿨다. 재생 시간이나 전체 길이가 음수이거나 재생 시간이 전체 길이를 크게 넘으면 그대로 보내고 에러 로그만 남겼다. 세 경우 모두 원래 로그를 에러 로그에 남겼으니, 나중에 기준이 틀렸다는 걸 알아도 원본으로 되돌릴 수 있다.

테이블 포맷이 검사를 맡을 수도 있다. Delta Lake는 `NOT NULL`과 `CHECK` 제약을 지원한다. 아래 문장은 `events` 테이블에 "`play_ms`는 0 이상이어야 한다"는 제약을 건다.

```sql
ALTER TABLE events ADD CONSTRAINT play_ms_non_negative CHECK (play_ms >= 0);
```

제약을 어기는 쓰기는 `InvariantViolationException`으로 실패한다. 제약을 추가할 때도 기존 행이 모두 조건을 만족하는지 먼저 확인한다.

이 방식은 행을 하나씩 골라내지 않고 쓰기를 통째로 거절한다. 1만 행을 쓰는데 한 행만 `play_ms`가 -1이어도 1만 행 전체가 들어가지 않는다. 그래서 "버림" 쪽에만 맞고, 고치거나 표시하는 일은 그 앞의 코드에서 해야 한다.

## 적재 단계: 건수가 맞는지, 키가 겹치지 않는지

적재 단계에서는 묶음 전체를 본다. 같은 레코드가 두 번 들어왔는지, 읽은 건수와 쓴 건수가 맞는지는 한 건만 봐서는 알 수 없다.

중복은 전달 보장(메시지를 빠짐없이, 또는 한 번만 전달한다고 약속하는 수준)에서 생긴다. Spark Streaming 글의 스트리밍 잡은 오프셋(여기까지 처리했다고 Kafka에 남긴 위치)을 컨슈머 자동 커밋에 맡겼다. 자동 커밋은 처리가 끝났는지와 상관없이 일정 간격으로 위치를 저장한다. 그래서 처리 전에 위치가 저장된 뒤 죽으면 그 메시지는 빠지고, 처리한 뒤 저장 전에 죽으면 다시 읽어 겹친다. 복구 모드로 다시 읽어도 겹친다.

이 잡에서 중복은 일 배치가 정리했다. 매일 그날 폴더를 `dropDuplicates()`로 정리한 뒤 `_TMP` 경로에 쓰고, 원래 폴더와 바꿔 끼웠다. `_TMP`에 먼저 쓰기 때문에 쓰는 도중에 실패해도 원래 데이터는 남는다. 빠진 메시지는 이 배치로 되살릴 수 없다.

이 구조에서는 스트리밍이 단순하게 남고, 중복 정리는 일 배치가 맡는다. 작은 파일을 합치는 잡도 행 수가 상한을 넘는 파티션은 합치지 않고 실패로 표시했다.

dbt에서는 이런 검사를 data test로 적는다. data test는 실패한 행을 돌려주는 `select`이고, 0행이면 통과, 1행 이상이면 실패다. 예를 들어 `unique` 검사는 "두 번 이상 나온 키"를 select한다. 그런 키가 없으면 0행이라 통과다.

자주 쓰는 검사는 dbt에 이미 들어 있다. 컬럼 이름만 주면 돌아가는 generic test로, `unique`, `not_null`, `accepted_values`, `relationships` 네 가지다. 차례로 중복 없음, null 없음, 정해진 값 목록 안에 있음, 다른 테이블의 키에 있음을 본다.

아래 설정은 `events` 모델의 `event_id`에 `unique`와 `not_null`을, `platform`에 허용 값 세 개를 건다. `platform` 검사에만 `severity: warn`을 주어 실패해도 경고로 끝나게 했다.

```yaml
models:
  - name: events
    columns:
      - name: event_id
        data_tests:
          - unique
          - not_null
      - name: platform
        data_tests:
          - accepted_values:
              arguments:
                values: ['web', 'ios', 'android']
              config:
                severity: warn
```

실패를 얼마나 심각하게 볼지는 세 설정이 정한다.

- `severity`는 실패했을 때 에러로 멈출지 경고로 넘어갈지다. 기본값은 `error`다.
- `error_if`는 실패 행이 몇 건일 때 에러로 볼지 정하는 조건이다.
- `warn_if`는 실패 행이 몇 건일 때 경고로 볼지 정하는 조건이다.

`error_if`와 `warn_if`는 기본이 `!=0`, 곧 한 건이라도 있으면이다. 실패 건수로 경계를 나눌 수도 있다. `error_if: ">1000"`, `warn_if: ">10"`을 두면 실패 행 5건은 통과, 50건은 경고, 2,000건은 에러다.

테스트 입력값을 `arguments:` 아래에 두는 방식은 1.10.5부터 쓸 수 있다. `store_failures`를 켜면 실패한 행이 테이블로 남는다. 대상 스키마 뒤에 `_dbt_test__audit`가 붙은 스키마에 저장되어, 무엇이 걸렸는지 바로 볼 수 있다.

## 적재 후: 테이블을 시간 축으로 본다

적재가 성공해도 테이블이 맞다는 뜻은 아니다. 클라이언트가 로그를 보내지 않으면 잡은 빈 파티션을 정상적으로 올린다. 이런 문제는 테이블을 시간 축으로 봐야 보인다.

먼저 볼 것은 신선도(가장 최근에 들어온 행이 얼마나 오래됐는지)다. dbt에서는 source freshness로 본다. 아래 설정은 `ingested_at`의 최댓값이 지금보다 2시간 넘게 오래되면 경고, 6시간 넘게 오래되면 에러로 본다. `dbt source freshness`로 실행한다.

설정 위치는 버전마다 바뀌었다. 1.9부터 `freshness`는 `config:` 아래에, 1.10부터는 `loaded_at_field`도 `config:` 아래에 둔다.

```yaml
sources:
  - name: raw
    tables:
      - name: events
        config:
          loaded_at_field: ingested_at
          freshness:
            warn_after: {count: 2, period: hour}
            error_after: {count: 6, period: hour}
```

양은 고정된 범위보다 과거와 비교하는 편이 맞는다. 로그는 요일과 시간대에 따라 양이 다르니, 새벽 3시의 건수와 저녁 9시의 건수를 같은 하한으로 잴 수 없다.

GX Core에서는 검사 하나를 expectation(데이터가 지켜야 할 조건 하나를 코드로 적은 것)이라고 부르고, 이름이 `Expect...`로 시작한다. 행 수를 보는 내장 expectation은 세 가지다. 행 수가 고정 범위 안인지(`ExpectTableRowCountToBeBetween`), 고정값과 같은지(`ExpectTableRowCountToEqual`), 다른 테이블과 같은지(`ExpectTableRowCountToEqualOtherTable`)를 본다. 과거와 비교하는 것은 없어서 쿼리를 직접 쓴다.

Spark Streaming 글의 점검 배치가 이 방식이었다. 최근 이틀 중 어떤 시간대가 1~2주 전 같은 시간대 평균보다 크게 낮으면 경고로 표시해 메일로 보내고 메신저로도 알렸다. 같은 생각을 dbt singular test(generic test처럼 재사용하지 않고, 검사 하나를 SQL 파일 하나로 직접 쓴 테스트)로 쓰면 이렇다.

쿼리는 네 단계다.

1. `hourly`는 최근 14일 이벤트를 날짜와 시간대별로 센다.
2. `baseline`은 1~2주 전 기간만 골라, 시간대별 평균 건수를 낸다.
3. `recent_days`는 그제와 어제 날짜 두 행을 만든다.
4. 마지막 `select`는 그제·어제의 모든 시간대를 기준과 맞대고, 기준 평균의 절반보다 적은 시간대만 돌려준다.

어제 15시가 3건이고 1~2주 전 15시 평균이 10건이면 3이 5보다 작아 한 행이 나온다. data test는 1행 이상이면 실패이고, 여기서는 `severity`가 `warn`이라 경고가 된다.

{% raw %}
```sql
-- tests/assert_hourly_volume_not_dropped.sql (Spark SQL, 기준 0.5는 예시)
{{ config(severity = 'warn') }}
with hourly as (
  select to_date(event_time) as dt, hour(event_time) as hh, count(*) as cnt
  from {{ ref('events') }}
  where event_time >= date_sub(current_date(), 14)
  group by 1, 2
),
baseline as (
  select hh, avg(cnt) as avg_cnt
  from hourly
  where dt between date_sub(current_date(), 14) and date_sub(current_date(), 7)
  group by hh
),
recent_days as (
  select explode(sequence(date_sub(current_date(), 2), date_sub(current_date(), 1))) as dt
)
select d.dt, b.hh, coalesce(h.cnt, 0) as cnt, b.avg_cnt
from recent_days d
cross join baseline b
left join hourly h on h.dt = d.dt and h.hh = b.hh
where coalesce(h.cnt, 0) < b.avg_cnt * 0.5
```
{% endraw %}

`hourly`만 보고 비교하면 로그가 0건인 시간대는 `group by` 결과에 아예 없어서 잡히지 않는다. 가장 심각한 경우를 놓치는 셈이다. 그래서 기준 쪽의 시간대를 날짜와 곱해(`cross join`) 그제·어제마다 기준에 있는 시간대를 모두 만들어 놓고, `left join`으로 없는 시간대에 0을 채웠다.

기준 평균은 여전히 0건인 날을 빼고 계산된다. 그래서 기준 기간에 빈 시간대가 있었다면 평균이 실제보다 높게 잡힌다. 7일 중 하루가 0건이고 나머지 엿새가 10건이면 실제 평균은 약 8.6인데, 계산은 10이 된다.

null 비율은 0%를 요구하면 쓸모가 없다. 선택 항목은 원래 가끔 비어 있다. GX Core에서는 `gx.expectations.ExpectColumnValuesToNotBeNull(column="region_code", mostly=0.99)`처럼 `mostly`로 허용 비율을 준다. 99% 이상의 행이 조건을 만족하면 통과라는 뜻이다. 1만 행 중 null이 80개면 통과, 200개면 실패다. 검사는 `batch.validate(expectation)`으로 돌린다.

## 경고는 후보로, 다시 돌리는 길은 열어 두고

적재 후 검사는 오탐(문제가 없는데 문제라고 잡는 것)이 많다. 연휴, 앱 배포, 마케팅 푸시만으로도 양이 출렁인다. 이 검사를 모두 `error`로 두면 파이프라인이 자주 멈추고, 모두 `warn`으로 두면 아무도 읽지 않는다.

그래서 확실한 규칙(키 중복, 스키마)은 멈추게 하고, 통계적인 규칙(양, null 비율)은 사람에게 알리는 쪽으로 나눈다.

이상 클릭을 찾는 스트림 잡도 같은 식으로 나눌 수 있다. 짧은 시간에 클릭이 몰린 IP나 기기를 바로 차단하지 않고 차단 후보로 쌓아 둔다. 그러면 정상인데 클릭이 몰리는 경우나 재시작 뒤 이벤트가 몰린 경우를 이 후보 단계가 받아 준다.

경고를 받은 뒤에는 고쳐서 다시 만들 수 있어야 한다. [서비스 지표 배치 글](/posts/pyspark-indicator-batch/)의 job은 항상 시작일과 종료일을 받았다. 원천을 고친 뒤에는 날짜 범위만 넓혀 같은 job을 다시 돌린다. 공용 insert가 unique 키로 겹치는 행을 먼저 지우고 넣기 때문에, 같은 날짜를 다시 돌려도 행이 두 번 들어가지 않는다.

## 참고 자료

- [dbt: Add data tests to your DAG](https://docs.getdbt.com/docs/build/data-tests)
- [dbt: severity, error_if, warn_if](https://docs.getdbt.com/reference/resource-configs/severity)
- [dbt: freshness](https://docs.getdbt.com/reference/resource-properties/freshness)
- [GX Core: Volume](https://docs.greatexpectations.io/docs/reference/learn/data_quality_use_cases/volume)
- [GX Core: Missingness](https://docs.greatexpectations.io/docs/reference/learn/data_quality_use_cases/missingness)
- [GX Core: Connect to dataframe data](https://docs.greatexpectations.io/docs/core/connect_to_data/dataframes/)
- [Delta Lake: Constraints](https://docs.delta.io/latest/delta-constraints.html)

## English summary

Data quality checks ask different questions at ingestion, at load, and after load. At ingestion one record is dropped, fixed, or flagged; in my log collection API a schema version mismatch was dropped, a bad event time was replaced with the server time, and odd playback numbers were sent with an error log, with the original always kept. At load the whole batch is checked; my daily batch removed duplicates with `dropDuplicates()` and swapped the result in through a temporary path, though it could not bring back lost messages. After load the table needs a time axis, and my table check compared hourly row counts over 14 days and sent warnings instead of stopping the pipeline. Warnings like that, or block candidates in a click anomaly job, absorb noisy statistics at the cost of a person reviewing each alert.
