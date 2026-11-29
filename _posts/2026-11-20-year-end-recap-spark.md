---
title: "연말 결산 화면을 Spark SQL 잡 18개와 HBase 한 행으로 만들었다"
date: 2026-11-20 04:24:00 +0900
categories: [Batch & Query, Spark]
tags: [spark, spark-sql, hive, hbase, java, window-function]
description: "연말 결산 화면을 빠르게 열기 위해 1년 치 재생 로그를 Spark SQL 잡 18개로 미리 집계하고 사용자 ID를 행 키로 HBase 한 행에 담은 구조를 정리한다."
mermaid: true
---

연말 결산 화면은 사용자 한 명에게 "올해 가장 많이 들은 앨범, 계절별로 많이 들은 곡, 가장 많이 들은 날, 장르 비율" 같은 것을 한꺼번에 보여 준다. 화면을 열 때마다 1년 치 재생 로그를 사용자별로 집계하면 응답이 너무 늦다. 이 잡들은 항목을 전부 미리 계산해 HBase에 넣어 둔다. HBase는 행 키(행을 찾는 기본 키) 하나로 행을 바로 읽어 오는 저장소다. API는 사용자 한 명의 결과를 한 번에 읽기만 한다.

이전 회사에서 음악·오디오 서비스의 데이터 쪽을 맡았다. 결산 화면을 채우는 Spark 잡들은 내가 만들었다. 회사 내부 이름과 테이블은 뺐다.

```mermaid
flowchart LR
  L[("Hive<br/>재생 로그")] --> Q["query builder<br/>공통 CTE + 항목별 SQL"]
  M[("Hive<br/>곡·앨범·아티스트 메타")] --> Q
  Q --> J["항목별 Spark 잡 18개"]
  J -->|"일부 항목"| T[("Hive 중간 테이블<br/>type · dt 파티션")]
  T --> J
  J -->|"mapPartitions + Put"| H[("HBase<br/>사용자 ID = 행 키")]
  H --> A["결산 API<br/>연도별 조회"]
```

## 항목 하나가 잡 하나

결산 화면의 항목마다 잡 클래스를 하나씩 두었다.

| 잡 | 계산하는 것 |
|---|---|
| 앨범, 아티스트, 장르, 무드 | 사용자별 상위 N개와 재생 수 또는 점수 |
| 계절, 월별 곡, 가장 많이 들은 날 | 기간마다 사용자별 1위 곡이나 상위 곡, 재생 수 1위 날짜 |
| 시간·곡 수, 트렌드 | 총 재생 시간과 곡 수, 나중에 인기 곡이 된 곡을 그 전에 들었는지 |
| 믹스 | 사용자별로 많이 들은 곡, 분위기별 곡, 추천 곡 목록 |
| 기본값, 플레이리스트, 파티 | 사용자와 상관없는 공용 목록 |

흐름은 모두 같다. 대부분 인자로 나라와 연도를 받고, query builder(SQL 문자열을 만드는 Java 코드)에서 SQL을 받아 `spark.sql`로 돌린 뒤 결과를 HBase에 쓴다.

월별 잡은 1월부터 12월까지 기간만 바꿔 같은 쿼리를 돌린다. 그래서 1년 로그를 열두 번 읽는다.

## SQL은 CTE 조각을 이어 붙여 만든다

쿼리는 Java static 메서드가 문자열로 만든다. CTE(`WITH 이름 AS (...)`로 쿼리 앞에 이름 붙여 둔 중간 결과)를 조각처럼 이어 붙이는 식이다.

항목마다 다른 부분은 뒤쪽 순위 계산뿐이다. 앞쪽의 "사용자별로 어떤 곡을 몇 번 들었나"는 공통 CTE 하나를 거의 모든 항목이 같이 쓴다. 결과는 `(user_id, track_id, cnt)` 같은 행이다. 예를 들어 사용자 A가 곡 1을 30번, 곡 2를 12번 들었으면 `(A, 1, 30)`, `(A, 2, 12)` 두 행이 나온다.

이 CTE를 만드는 메서드는 플래그(옵션 인자) 몇 개로 조건 몇 줄을 끼웠다 뺐다 한다.

| 플래그 | 바뀌는 것 |
|---|---|
| 연 단위로 묶을지 | 묶지 않으면 날짜 컬럼이 남아, 날짜·기간 항목에서 쓴다 |
| 과거 연도인지 | 연도 조건이 `=` 대신 `<`가 된다. 올해 처음 들은 아티스트를 고를 때 쓴다 |
| 월 | 월 조건이 붙는다 |
| 사용자 목록 포함 | 올해 한 번이라도 들은 사용자 목록 CTE가 앞에 붙는다 |

공통 CTE는 무료 재생을 빼고 유료 재생만 센다. 해외 쪽은 총 재생 시간이 일정 이상인 재생만 남기고, 일부 재생 위치에서 나온 로그는 뺀다.

국내와 해외 서비스는 로그 테이블도, 메타 테이블도, ID 모양도 달랐다. 그래서 메서드 안에서 나라별로 원천을 읽는 CTE를 따로 만들었다. 해외 쪽 숫자 ID는 국내와 같은 문자열 ID 모양으로 바꿨다. 두 CTE가 같은 컬럼 이름으로 나오니, 뒤쪽 순위 SQL은 나라와 상관없이 하나다.

연도 같은 값은 SQL 문자열에 그대로 이어 붙였다. 값이 사용자 입력이 아니라 잡 인자라서 쓸 수 있는 방식이다.

## 사용자별 순위와 목록 한 줄

순위는 대부분 윈도 함수(행을 줄이지 않고, 같은 묶음 안의 다른 행을 보고 값을 계산하는 함수) 하나로 끝난다. `RANK() OVER (PARTITION BY user_id ORDER BY cnt DESC, ...)`는 사용자마다 재생 수가 큰 순서로 1, 2, 3 순위를 매긴다. 바깥 쿼리에서 상위 N개만 남긴다. 재생 수가 같을 때는 곡이나 앨범의 인기 점수를 두 번째 정렬 기준으로 넣었다.

남긴 행은 사용자당 한 줄로 접는다. 세 단계다.

1. `DISTRIBUTE BY user_id`: 같은 사용자의 행을 같은 파티션으로 보낸다.
2. `SORT BY user_id, rnk`: 파티션 안에서 사용자별로 순위 순서대로 정렬한다. `ORDER BY`와 달리 전체가 아니라 파티션 안에서만 정렬한다.
3. `COLLECT_LIST`로 사용자별 값을 리스트로 모으고, `CONCAT_WS(',')`로 쉼표를 넣어 문자열 하나로 이어 붙인다.

곡 ID 목록 한 칸, 재생 수 목록 한 칸이 같은 순서로 나온다. 예를 들어 사용자 A의 상위 3개가 앨범 7, 3, 9이고 재생 수가 40, 25, 10이면 `albums = "7,3,9"`, `cnts = "40,25,10"`이 된다.

```sql
-- 구조만 보여 주는 스케치
SELECT user_id,
       CONCAT_WS(',', COLLECT_LIST(CAST(album_id AS STRING))) albums,
       CONCAT_WS(',', COLLECT_LIST(CAST(cnt AS STRING)))      cnts
FROM (
  SELECT * FROM ranked WHERE rnk <= :n
  DISTRIBUTE BY user_id SORT BY user_id, rnk
)
GROUP BY user_id;
```

안쪽 쿼리가 순위대로 정렬해 넘기고, 바깥 `GROUP BY`가 그 순서대로 리스트를 모으기를 기대하는 구조다.

다만 Spark 문서는 `collect_list`를 비결정적 함수라고 적는다. 셔플(같은 키의 행을 같은 파티션으로 모으려고 executor끼리 데이터를 다시 나눠 주고받는 일) 뒤 행 순서에 따라 결과가 달라질 수 있다는 뜻이다. 그래서 이 목록 순서는 문서가 보장하는 동작이 아니다.

`RANK`는 동점에 같은 순위를 준다. 그래서 `rnk = 1`만 남기는 항목은 동점이면 사용자 한 명에 행이 여러 개 나온다. 곡 1과 곡 2를 똑같이 20번 들었다면 둘 다 1위다. HBase 같은 칸에는 그중 하나만 남는데, 어느 행이 남을지는 정해져 있지 않다.

## 항목마다 다르게 센 것

| 항목 | 세는 방법 |
|---|---|
| 아티스트 | 곡 하나에 아티스트가 여러 개면 재생 수를 그 개수로 나눠 각각에 더한다 |
| 트렌드 | 연도별 트렌드 곡 테이블과 조인해, 사용자가 처음 들은 날이 그 곡이 트렌드가 된 날보다 이른 곡만 남긴다 |
| 좋아하는 아티스트 | 사용자 안 순위와 함께 `PERCENT_RANK() OVER (PARTITION BY artist_id ...)`로 그 아티스트 청취자 중 위치를 구한다 |

아티스트 쪽 예를 들면, 곡 하나를 10번 들었고 그 곡의 아티스트가 둘이면 각 아티스트에 5씩 더한다.

`PERCENT_RANK`는 묶음 안에서 순위를 0부터 1 사이 비율로 바꾼다. 아티스트별로 묶었으니, 그 아티스트를 들은 사람 중 이 사용자가 상위 몇 % 쯤인지가 나온다.

## 규모를 다루는 방식

1년 치 로그를 큰 비용 없이 돌리려면 조인과 셔플에 들어가는 행을 어떻게 줄일지가 핵심이었다.

- 원천 로그를 먼저 `(user_id, track_id, cnt)`로 줄이고 나서 메타 테이블과 조인한다. 재생 한 번이 한 행이던 로그가 사용자와 곡 조합당 한 행으로 줄어든다.
- 믹스는 사용자별로 넉넉한 상위 곡을 먼저 자르고 메타 조인 뒤에 한 번 더 자른다. 조인에 들어가는 행이 줄어든다.
- 세션 설정에서 `spark.sql.autoBroadcastJoinThreshold`를 `-1`로 두어 자동 브로드캐스트 조인을 껐다. 브로드캐스트(작은 쪽 데이터 전체를 모든 executor에 한 벌씩 복사해 보내는 방식)를 Spark가 크기를 보고 알아서 고르지 않게 한 것이다. 브로드캐스트 타임아웃은 길게 잡았다.
- 동적 파티션 덮어쓰기(`partitionOverwriteMode=dynamic`)를 켰다. `INSERT OVERWRITE`가 결과에 행이 있는 파티션만 바꾸는 모드다.
- 솔팅(키에 임의 값을 붙여 몰린 키를 여러 파티션으로 흩는 기법)이나 skew 조인 힌트 같은 skew(데이터가 일부 키나 파티션에 몰려 있는 상태) 대응 코드는 없다.

## HBase에는 사용자 한 행, 연도는 칸 이름에

좋아하는 아티스트, 믹스, 태그·이미지처럼 단계가 둘인 항목이 있다. 첫 단계 결과는 Hive 중간 테이블의 `type`, `dt` 파티션에 `INSERT OVERWRITE`로 덮어쓴다. 다음 단계가 오늘 날짜 파티션을 읽는다. 덮어쓰기라서 같은 날 다시 돌려도 행이 겹치지 않는다.

최종 결과는 HBase 사용자 테이블에 쓴다. HBase 행 하나에는 칸을 몇 개든 둘 수 있고, 칸은 컬럼 패밀리(칸들을 묶어 함께 저장하는 단위)에 속한다. 행 키는 사용자 ID, 컬럼 패밀리는 결산용 하나, 칸 이름은 `연도_항목_세부` 모양이다.

연도가 칸 이름 앞에 붙어 있어서 올해 결산과 작년 결산이 같은 행에 같이 남는다. 한 행에 `2025_`로 시작하는 칸들과 `2026_`으로 시작하는 칸들이 나란히 있는 식이다.

쓰는 쪽은 모든 잡이 같은 패턴이다. `mapPartitions`는 파티션 하나를 통째로 받아 처리하는 함수라, HBase 테이블 핸들을 파티션마다 한 번만 얻는다. 행마다 칸 몇 개를 담은 `Put`(HBase에 행 하나를 쓰는 요청)을 하나 보낸다.

마지막에 `count()`를 부르는 이유가 있다. Spark에서 `mapPartitions` 같은 변환은 호출해도 계획만 쌓인다. `count()` 같은 액션(결과를 실제로 요구하는 연산)을 불러야 잡이 돌고, 그때 HBase 쓰기도 일어난다.

```java
// 구조만 보여 주는 스케치
rows.mapPartitions((MapPartitionsFunction<Row, Row>) it -> {
    Table table = hbase(country).getTable("user");
    List<Row> out = new ArrayList<>();
    it.forEachRemaining(r -> { put(table, r.getString(0), "recap", cells(year, r)); out.add(r); });
    table.close();
    return out.iterator();
}, RowEncoder.apply(rows.schema())).count();
```

파티션의 행마다 `Put`을 보내고 행은 그대로 돌려준 뒤 핸들을 닫는다.

월별 곡과 계절 항목은 그해 한 번이라도 들은 사용자 목록에 `RIGHT OUTER JOIN`을 한다. 그 달에 결과가 없는 사용자도 행이 남고 값은 null이 되는데, 이걸 `NVL`로 빈 문자열로 바꾼다.

공용 `put` 함수는 null만 건너뛰고 빈 문자열은 쓴다. 그래서 그 달에 들은 곡이 없는 사용자도 빈 값으로 칸이 덮여, 다시 돌렸을 때 예전 값이 남지 않는다.

사용자와 상관없는 공용 목록은 고정된 기본 행 키 하나에 같은 칸 이름 규칙으로 넣었다. 믹스 곡 목록만은 별도 믹스 테이블에 `사용자_연도_종류` 행 키로 들어간다.

## API는 공용 행과 사용자 행을 읽는다

결산 API는 연도와 사용자 ID를 받는다. 주로 공용 행과 사용자 행을 읽고, 믹스는 별도 조회한다.

공용 행은 모든 사용자가 같은 값을 보니, 연도 접두사를 키로 Spring `@Cacheable`(메서드 결과를 인자별로 저장해 두는 어노테이션)에 캐시해서 사용자마다 다시 읽지 않는다.

구독자이면 사용자 행에서 그해 칸 목록을 지정해 `Get`(행 키로 행 하나를 읽는 HBase 요청) 한 번으로 읽는다. 구독자가 아니면 사용자 행 조회는 건너뛴다.

사용자 결과는 쉼표로 이은 문자열이라서, API가 다시 쪼개 곡·앨범 객체 목록으로 만든다. 집계와 순위는 배치가 끝내 두었으니, API에 남는 일은 행 키로 읽고 문자열을 쪼개는 것뿐이다.

## English summary

At a previous company I built the Spark jobs behind a per-user year-end recap page for music and audio services, about eighteen jobs with one per section. Each job takes a country and a year, gets a SQL string from a query builder that reuses one shared play-count CTE, ranks items per user with `RANK() OVER (PARTITION BY user_id ...)`, and folds the top rows into comma-joined lists. Results go to one HBase row per user with the year in the column name, so several years live in the same row. Because all aggregation happens in batch, the API only reads a cached shared row and the user's row by key and splits the strings.
