---
title: "SCD로 지난 숫자를 지키는 차원 모델링"
date: 2026-11-20 06:03:00 +0900
categories: [Transformation & Modeling, Data Modeling]
tags: [data-modeling, kimball, scd, iceberg, spark, cdc, concept]
description: "사용자 속성이 바뀌어도 지난 집계가 틀어지지 않도록, 팩트와 차원의 grain을 정하고 SCD로 변경 이력을 보존하는 Kimball식 차원 모델링을 설명한다."
---

사용자 하나가 지난달 중순 멤버십을 무료에서 유료로 바꿨다. 사용자 테이블이 현재 값만 들고 있으면, 오늘 다시 뽑은 지난달 멤버십별 재생 수에서 그 사람의 지난달 재생이 전부 유료 쪽으로 옮겨 간다.

예를 들어 그 사람이 지난달 1~14일에 무료로 30번, 15~31일에 유료로 20번 재생했다고 하자. 지난달 초에 보고한 숫자는 무료 30, 유료 20이었다. 사용자 테이블에 지금 값 "유료"만 남아 있으면 오늘 다시 뽑은 숫자는 무료 0, 유료 50이 된다.

원천 로그도 쿼리도 그대로인데 이미 보고한 숫자가 바뀐다. 이렇게 천천히 바뀌는 속성을 어떻게 다룰지가 차원 모델링에서 slowly changing dimension(SCD)이라고 부르는 문제다.

버전은 Spark 4.3, Iceberg 1.12, Debezium 3.7 기준이다.

## 팩트와 차원은 무엇이 다른가

팩트 테이블 한 행은 재생 한 번, 결제 한 건 같은 측정 사건이거나 그걸 묶은 집계다. 숫자 컬럼(측정값)과 차원을 가리키는 키를 갖는다.

차원 테이블은 사용자, 상품, 날짜처럼 사건을 거르고 묶는 데 쓰는 설명 속성을 갖는다. 리포트의 `WHERE`와 `GROUP BY`에 들어가는 컬럼은 대부분 차원 속성이다.

Kimball의 순서는 grain(팩트 한 행이 무엇 하나를 뜻하는지)을 먼저 선언하는 것이다. "재생 한 번이 한 행"처럼 정하고, 차원과 측정값을 그 grain에 맞춰 고른다.

측정값은 더할 수 있는 방향에 따라 셋으로 나뉜다. 어느 축으로든 더해도 되는 additive(재생 수), 일부 축으로만 더해도 되는 semi-additive(잔액은 계좌끼리 더해도 되지만 날짜끼리 더하면 안 된다), 어느 축으로도 더하면 안 되는 non-additive(비율, 고유 수)다. grain과 측정값 분류 모두 [지표 테이블 grain 글](/posts/metric-table-grain/)에 예시와 함께 정리했다.

non-additive 중 비율이 가장 자주 틀린다. 비율끼리 더하거나 평균 내지 않고, 분자와 분모를 각각 더한 다음 마지막에 나눈다.

예를 들어 국가별 퍼센트를 먼저 구한 뒤 "기타"로 합치면 "기타" 칸이 100%를 넘을 수 있다. 전환율 60%인 나라와 70%인 나라를 더하면 130%가 된다. 분자·분모 행을 국가와 날짜로 맞춰 붙이고, "기타"로 접은 상태에서 `SUM(분자) / SUM(분모)`로 나눠야 한다.

## 두 팩트를 한 리포트에 붙이려면 무엇이 같아야 하나

결제 수와 재생 수를 국가별로 한 표에 놓고 싶다고 하자. 결제 팩트를 국가별로 집계하고, 재생 팩트도 국가별로 집계한 뒤, 국가 컬럼을 기준으로 두 결과를 옆으로 붙인다.

| 국가 | 결제 수 | 재생 수 |
|---|---|---|
| KR | 120 | 3400 |
| JP | 80 | 2100 |

이 붙이기가 되려면 두 팩트가 국가를 같은 이름, 같은 값으로 들고 있어야 한다. 이렇게 서로 다른 팩트 테이블이 같은 컬럼 이름과 같은 값 집합으로 쓰는 차원을 conformed dimension이라 한다. 그리고 따로 집계한 팩트 결과를 공통 차원 기준으로 나란히 붙이는 것을 Kimball은 drill-across라고 부른다.

한 팩트는 국가를 `KR`로, 다른 팩트는 `South Korea`로 들고 있으면 붙인 리포트의 행이 어긋난다. "기타"로 접는 나라 목록이 팩트마다 달라도 마찬가지다. 둘 다 에러 없이 틀린 숫자를 낸다.

지표마다 SQL 블록을 만들어 `UNION`으로 이어 붙이는 대시보드라면, 블록마다 같은 "주요 국가 목록 + 기타" 뼈대를 쓰게 된다. [서비스 지표 배치 글](/posts/pyspark-indicator-batch/)에서는 웹과 앱을 가르는 기준이 원천마다 달랐다. 로그 테이블은 user agent로, 다른 테이블은 서비스 타입 컬럼으로 갈라야 했고, 이 조건을 query builder 메서드 두 개로 두었다.

차원 모델링 용어로 다시 읽으면, 각각 국가와 플랫폼이라는 차원을 한 곳에서 정의해 여러 지표가 같은 값을 쓰게 한 구조다.

## 속성이 바뀌면 덮어쓸까, 행을 늘릴까

| 방식 | 속성이 바뀌면 | 지난 팩트는 |
|---|---|---|
| Type 1 | 그 행의 값을 덮어쓴다 | 새 값으로 다시 묶인다. 이력은 사라진다 |
| Type 2 | 새 값으로 행을 하나 더 만든다 | 그때의 행을 계속 가리킨다 |
| Type 3 | 현재 값은 덮어쓰고 직전 값을 별도 컬럼에 둔다 | 현재 값과 직전 값 중 골라 본다 |
| Type 6 | Type 2 행마다 같은 속성의 현재 값 컬럼을 더 둔다 | 그때 값과 지금 값 둘 다로 본다 |

Type 1은 단순하다. 다만 덮어쓴 속성으로 미리 만든 집계 테이블이 있으면 그 집계도 다시 계산해야 한다.

어느 쪽을 고를지는 "그때 무엇이었는지가 숫자를 바꾸는가"로 정한다. 오타 수정처럼 과거를 고쳐도 되는 속성은 Type 1로 둔다. 앞의 멤버십처럼 그때 값이 숫자를 바꾸는 속성은 Type 2로 둔다. 한 차원 안에서도 속성마다 다르게 정할 수 있다.

Type 3은 직전 값 하나만 나란히 보면 될 때 쓰고, 드물게 쓰인다.

Type 6은 Type 2에 Type 1 컬럼을 더한 모양이다. 앞의 사용자로 보면 행이 두 개다.

| membership | current_membership | 유효 기간 |
|---|---|---|
| free | paid | 지난달 1일 ~ 15일 |
| paid | paid | 15일 ~ 현재 |

`membership`으로 묶으면 지난달 숫자가 그때 기준(무료 30, 유료 20)으로 나온다. `current_membership`으로 묶으면 지금 기준(유료 50)으로 나온다. 대신 값이 바뀔 때마다 같은 사용자의 모든 행에서 `current_membership`을 덮어써야 해서 적재가 번거롭다.

## Type 2 행은 어떻게 구분하고 어떻게 찾나

Type 2에서는 한 사용자가 여러 행을 가진다. 그래서 원천의 `user_id`가 차원의 기본 키가 될 수 없다. 행마다 대리 키(surrogate key, 원천과 상관없이 차원 쪽에서 새로 붙이는 행 번호)를 새로 붙이고, 팩트는 이 키를 들고 간다.

원천 키는 같은 사용자의 행들을 잇는 용도로 남긴다. 여기에 유효 시작, 유효 종료, 현재 행 표시 컬럼 세 개가 최소로 붙는다.

아래는 이 컬럼들을 갖춘 사용자 차원 테이블 정의다.

```sql
CREATE TABLE lake.dim_user (
  user_sk     BIGINT,     -- 대리 키, 행마다 다르다
  user_id     BIGINT,     -- 원천 키, 같은 사용자의 행을 잇는다
  membership  STRING,     -- Type 2로 추적
  country     STRING,     -- Type 2로 추적
  valid_from  TIMESTAMP,
  valid_to    TIMESTAMP,  -- 현재 행은 9999-12-31
  is_current  BOOLEAN
) USING iceberg;
```

팩트를 적재할 때는 사건 시각이 들어가는 차원 행을 찾아 그 대리 키를 붙인다. 아래 쿼리는 재생마다 같은 사용자의 차원 행 중 재생 시각을 유효 기간 안에 품은 행 하나를 골라 `user_sk`를 붙인다.

```sql
SELECT p.play_id, p.event_ts, d.user_sk
FROM plays p
JOIN lake.dim_user d
  ON p.user_id = d.user_id
 AND p.event_ts >= d.valid_from
 AND p.event_ts <  d.valid_to;
```

구간은 시작을 포함하고 끝을 뺀다. 이전 행의 `valid_to`와 새 행의 `valid_from`이 같은 시각이기 때문이다.

멤버십이 15일 00:00에 바뀌었다면 무료 행은 `[1일, 15일)`, 유료 행은 `[15일, 9999-12-31)`이다. 15일 00:00 정각의 재생은 유료 행에만 들어간다. `BETWEEN`으로 양끝을 다 넣으면 이 재생이 두 행에 붙어 두 번 세어진다.

현재 행의 `valid_to`를 NULL 대신 먼 미래로 두면 이 조건 하나로 현재 행까지 찾는다.

## 대리 키는 어떻게 만드나

Kimball은 대리 키로 1부터 순서대로 늘어나는 정수를 쓴다. 그런데 여러 Spark 태스크가 나눠 쓰는 배치에서 순번을 내려면, 기존 최댓값을 읽어 이어 붙이는 단계가 따로 필요하다.

아래 예시는 이 글에서 고른 방식으로, 그 단계 없이 `xxhash64(user_id, valid_from)`으로 키를 만든다. 사용자 ID와 유효 시작 시각을 64비트 정수 하나로 해시하는 방식이다. 같은 행은 다시 돌려도 같은 키가 나온다. 대신 64비트 해시라 서로 다른 두 행이 같은 키를 받을 가능성(충돌)이 0은 아니고, 키 값의 크기 순서에는 의미가 없다.

## Iceberg 테이블에 SCD2를 어떻게 MERGE하나

배치마다 바뀐 사용자를 `user_changes`(사용자당 한 행, 바뀐 시각 `changed_at`)로 모았다고 하자. 속성이 바뀐 기존 사용자에게는 두 가지를 해야 한다. 현재 행을 닫고, 새 행을 넣는다.

문제는 MERGE의 규칙이다. MERGE에서 매치된 대상 행은 UPDATE나 DELETE만 할 수 있고, INSERT는 매치되지 않은 원천 행에만 걸린다. 한 원천 행으로는 "닫기"와 "넣기"를 동시에 못 한다. 그래서 바뀐 사용자를 원천에 두 번 넣는다.

- 첫 번째 사본은 `merge_key`가 `user_id`라 현재 행과 매치된다. 이 사본이 현재 행을 닫는다.
- 두 번째 사본은 `merge_key`가 NULL이다. NULL은 어떤 값과도 같지 않아 절대 매치되지 않으므로 INSERT 쪽으로 간다. 이 사본이 새 현재 행이 된다.

사용자 세 명으로 보면 이렇다.

| 경우 | 원천에 들어가는 행 | 결과 |
|---|---|---|
| 사용자 7, free에서 paid로 | 키 7 한 행, 키 NULL 한 행 | 키 7이 free 행을 닫고, 키 NULL이 paid 행을 넣는다 |
| 사용자 8, 값이 그대로 | 키 8 한 행 | 매치되지만 값이 같아 UPDATE 조건에 걸리지 않는다 |
| 사용자 9, 신규 | 키 9 한 행 | 현재 행이 없어 매치되지 않고 INSERT된다 |

```sql
MERGE INTO lake.dim_user t
USING (
  -- 모든 변경 행: 기존 사용자면 현재 행과 매치되고, 신규 사용자면 그대로 INSERT된다
  SELECT s.user_id AS merge_key, s.* FROM user_changes s
  UNION ALL
  -- 속성이 바뀐 기존 사용자만 한 번 더: 키가 NULL이라 매치되지 않고 새 행이 된다
  SELECT NULL AS merge_key, s.*
  FROM user_changes s
  JOIN lake.dim_user d ON d.user_id = s.user_id AND d.is_current
  WHERE NOT (d.membership <=> s.membership AND d.country <=> s.country)
) s
ON t.user_id = s.merge_key AND t.is_current
WHEN MATCHED AND NOT (t.membership <=> s.membership AND t.country <=> s.country) THEN
  UPDATE SET t.valid_to = s.changed_at, t.is_current = false
WHEN NOT MATCHED THEN
  INSERT (user_sk, user_id, membership, country, valid_from, valid_to, is_current)
  VALUES (xxhash64(s.user_id, s.changed_at), s.user_id, s.membership, s.country,
          s.changed_at, TIMESTAMP '9999-12-31 00:00:00', true);
```

비교는 `<=>`(NULL 안전 비교, 양쪽이 NULL이면 같다고 본다)로 한다. `<>`는 한쪽이 NULL이면 NULL을 돌려준다. 그러면 `country`가 NULL이던 사용자에게 `KR`이 채워져도 "다르다"로 판정되지 않아 변경을 놓친다.

값이 같은 원천 행은 아무것도 바꾸지 않는다. 그래서 같은 배치를 다시 돌려도 버전이 늘지 않는다.

## 한 배치 안에서 두 번 바뀌면 어떻게 되나

Iceberg MERGE는 원천의 한 행만 대상의 한 행을 바꿀 수 있고, 아니면 에러를 낸다. `user_changes`에 같은 사용자가 두 번 있으면 실패하니 사용자당 한 행으로 먼저 줄인다.

그런데 줄이면 중간 버전이 사라진다. 한 배치 안에서 free에서 trial로, trial에서 paid로 바뀐 사용자를 마지막 값 paid로 줄이면 trial 기간은 남지 않는다.

중간 버전까지 남기려면 변경을 시간순으로 정렬하고, `LEAD(changed_at)`(다음 행의 changed_at)로 버전마다 `valid_to`를 계산해 여러 행을 넣어야 한다. 이건 이 MERGE 한 문장으로는 안 된다.

Iceberg가 MERGE를 커밋하는 방식도 알아 둘 만하다. copy-on-write 모드에서는 바꿀 행이 든 데이터 파일만 통째로 다시 쓴다. merge-on-read 모드에서는 파일은 그대로 두고 "이 행은 지워졌다"는 delete 파일을 따로 쓴 뒤, 읽을 때 합친다. SQL MERGE를 쓰려면 Iceberg Spark extensions가 필요하다.

## CDC 테이블을 바로 차원으로 쓸 수 있나

바로는 안 된다. 예를 들어 MySQL CDC(원천 DB의 변경을 이벤트로 뽑아 옮기는 방식)를 Iceberg에 upsert(키가 있으면 덮어쓰고 없으면 넣기)로 적재하는 파이프라인을 보자. Debezium source가 binlog(MySQL이 모든 변경을 순서대로 적는 로그)를 읽어 테이블마다 Kafka 토픽으로 보내고, Iceberg sink가 upsert 모드로 쓴다. 중복 행을 주기 잡으로 정리하는 적용 방식은 [CDC 개념 글](/posts/change-data-capture/)에 있다.

결과는 원천 테이블의 현재 상태를 키마다 한 행으로 들고 있는 테이블이다. 원천을 따라가는 복제본으로는 맞는 모양이다.

차원 모델링 쪽에서 보면 이 테이블은 원천 키 기준의 Type 1이다. 대리 키도 유효 기간도 없고, 지난 값은 다음 변경이 덮는다. 차원으로 쓰려면 그 위에서 정할 것이 남는다.

| 정할 것 | CDC 쪽에 있는 것 | 차원에 필요한 것 |
|---|---|---|
| 변경 시각 | `source.ts_ms`(DB에서 바뀐 시각), `ts_ms`(커넥터가 처리한 시각) | `valid_from`에 어느 시각을 쓸지 |
| 이력 | 변경 이벤트의 `before`, `after`. 토픽에서는 보존 기간까지만 남는다 | 보존 기간과 상관없이 남는 버전 행 |
| 추적할 속성 | 컬럼 하나만 바뀌어도 이벤트가 나온다 | Type 2 컬럼이 바뀐 이벤트만 새 버전 |
| 스냅샷 | 스냅샷으로 읽은 행은 `op = r`로 다시 나온다 | 값이 같으면 버전을 만들지 않기 |
| 삭제 | `op = d` 이벤트 | 차원 행을 지울지, 닫기만 할지 |

앞의 MERGE는 값이 같은 원천 행을 무시한다. 그래서 스냅샷(커넥터가 테이블 전체를 처음부터 다시 읽는 것)으로 같은 행이 다시 와도 버전이 늘지 않는다.

반대로 upsert된 현재 상태 테이블을 배치마다 비교하는 방식은 한계가 있다. 두 배치 사이에 여러 번 바뀐 값 중 마지막 것만 본다. 중간 이력까지 필요하면 변경 이벤트를 따로 보관해 거기서 버전을 만든다. 그렇게 만든 Type 2 행은 원천이 행을 지우거나 토픽 보존 기간이 지나도 남는다.

## 참고 자료

- [Kimball: Grain](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/grain/)
- [Kimball: Additive, Semi-Additive, and Non-Additive Facts](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/additive-semi-additive-non-additive-fact/)
- [Kimball: Conformed Dimensions](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/conformed-dimension/)
- [Kimball: Dimension Surrogate Keys](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/dimension-surrogate-key/)
- [Kimball: Type 1](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-1/), [Type 2](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-2/), [Type 3](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-3/), [Type 6](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/type-6/)
- [Iceberg: Spark Writes (MERGE INTO)](https://iceberg.apache.org/docs/latest/spark-writes/)
- [Spark SQL: MERGE INTO](https://spark.apache.org/docs/latest/sql-ref-syntax-dml-merge-into.html)
- [Spark SQL: Built-in Functions (xxhash64, lead)](https://spark.apache.org/docs/latest/api/sql/)
- [Debezium 3.7 MySQL connector (change event structure, op, source.ts_ms)](https://debezium.io/documentation/reference/3.3/connectors/mysql.html)

## English summary

A dimension that keeps only current values quietly moves past facts to new attribute values, so last month's numbers change. A Type 2 dimension adds a row per change with a surrogate key and a half-open validity range, and each fact carries the key of the row that was valid at event time. On Iceberg, one Spark MERGE can close the current row and insert the new one if changed keys appear twice in the source: once to match and close, once with a NULL key to insert. A CDC pipeline with an upsert sink lands the latest row per key, which works as a Type 1 copy of the source but is not yet a dimension. Building Type 2 on top of it costs another table and batch step, and comparing current-state snapshots still misses changes made between two runs.
