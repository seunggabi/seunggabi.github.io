---
title: "Iceberg Kafka Connect가 대소문자 섞인 테이블에서 NPE로 죽던 문제"
date: 2026-11-20 01:00:00 +0900
categories: [Ingestion & CDC, Kafka Connect]
tags: [open-source, iceberg, kafka-connect, cdc, java]
description: "대문자가 섞인 테이블 이름 때문에 Iceberg Kafka Connect 싱크 태스크가 NullPointerException으로 죽던 문제와, Apache Iceberg에 머지되기까지의 과정을 설명한다."
mermaid: true
image:
  path: /assets/img/posts/iceberg-kafka-connect-mixed-case/pr.webp
  alt: databricks/iceberg-kafka-connect PR 349 화면
pin: true
---

Iceberg Kafka Connect 싱크 태스크(Kafka 토픽을 읽어 Iceberg 테이블에 쓰는 작업 단위)가 `NullPointerException` 한 줄을 남기고 죽었다. 어느 테이블인지, 어느 컬럼인지는 로그 어디에도 없었다. 태스크는 손으로 재시작해야 했고, 그 태스크가 맡은 다른 테이블도 같이 멈췄다.

로그가 알려주지 않으니 범인 테이블은 손으로 이진 탐색을 해서 찾았다. 커넥터가 맡은 테이블을 절반 빼고 돌려 보고, 죽으면 남은 쪽을 다시 반으로 나누고, 안 죽으면 뺀 쪽을 다시 넣었다. 넣고 빼고를 반복한 끝에 테이블 하나가 남았다.

파고들어 보니 대문자가 섞인 이름이 원인이었다. 이슈는 [#348](https://github.com/databricks/iceberg-kafka-connect/issues/348), 처음 고친 코드는 [#349](https://github.com/databricks/iceberg-kafka-connect/pull/349)에 있다. 이 PR은 머지되지 못했고, 식별자 컬럼 쪽 수정이 2026년 12월 24일 [apache/iceberg#19042](https://github.com/apache/iceberg/pull/19042)로 main에 머지됐다.

![databricks/iceberg-kafka-connect PR 349 화면](/assets/img/posts/iceberg-kafka-connect-mixed-case/pr.webp)
_[databricks/iceberg-kafka-connect#349](https://github.com/databricks/iceberg-kafka-connect/pull/349)_

## NPE는 식별자 컬럼 조회에서 났다

upsert(키가 있으면 덮어쓰고 없으면 넣기)나 delete를 하려면 커넥터가 어떤 컬럼이 키인지 알아야 한다. 같은 키의 기존 행을 찾아야 덮어쓰거나 지울 수 있어서다. 예를 들어 `id=7`인 레코드가 다시 들어오면, 기존 `id=7` 행을 지우고 새 값을 쓴다.

이 키 컬럼을 식별자 컬럼(id columns)이라고 하고, 설정의 `id-columns`에 이름을 적는다. 커넥터는 그 이름으로 Iceberg 스키마에서 필드를 찾는데, 코드가 이랬다.

```java
identifierFieldIds =
    idCols.stream()
        .map(colName -> table.schema().findField(colName).fieldId())
        .collect(toSet());
```

설정에 적은 컬럼 이름마다 스키마에서 필드를 찾고, 그 필드의 ID를 모으는 코드다. 찾지 못한 경우를 따로 처리하지 않는다.

`Schema.findField(String)`는 대소문자를 구분한다. 설정에는 `supplyPlan`이라고 썼는데 스키마에는 `supplyplan`으로 들어가 있으면 `null`이 돌아온다. 거기에 바로 `.fieldId()`를 부르니 NPE가 난다.

CDC(원천 DB의 변경을 이벤트로 뽑아 옮기는 방식) 파이프라인에서는 원천 DB의 이름 규칙이 정리되지 않은 채 넘어오는 경우가 흔하다. 이름을 한쪽으로 통일해 두지 않았다면 언제든 만날 수 있다.

운영에서는 먼저 테이블 DDL로 컬럼 이름을 설정과 맞춰 급한 불을 껐다. 이 설정값만 소문자로 바꾸면 키는 찾지만, 대소문자 무시 옵션이 꺼져 있으면 레코드의 `supplyPlan` 필드가 `supplyplan` 컬럼에 연결되지 않는다. 하지만 이름이 어긋난 테이블이 또 생기면 같은 일이 반복되므로, 커넥터 쪽을 고치기로 했다.

## 테이블 이름은 소문자로 바뀌고 있었다

조사하다가 다른 문제도 하나 찾았다. 동적 라우팅은 레코드의 특정 필드 값으로 적재할 테이블을 고르는 기능이다. 그 필드 값이 `db.orders`면 `db.orders` 테이블에 쓰는 식이다. 커넥터가 이 값을 무조건 소문자로 바꾸고 있었다.

```java
String tableName = routeValue.toLowerCase();
```

레코드에 `db.SupplyPlan`이 들어 있어도 커넥터는 `db.supplyplan`을 찾는다. 대문자를 살려 만든 테이블은 찾지 못한다.

두 문제는 따로 터진다. 둘 다 대소문자에서 시작해서 한 번에 겪으면 원인을 가려내기가 더 어렵다.

```mermaid
flowchart TB
  subgraph A["식별자 컬럼 조회"]
    A1["설정: supplyPlan"] --> A2["findField('supplyPlan')<br/>스키마에는 supplyplan"]
    A2 --> A3["null.fieldId()<br/>NPE, 태스크 종료"]
  end
  subgraph B["동적 라우팅"]
    B1["레코드: db.SupplyPlan"] --> B2["toLowerCase()"]
    B2 --> B3["db.supplyplan을 찾음"]
  end
```

## PR에서 바꾼 것

식별자 컬럼 조회에는 null 체크를 넣었다. 컬럼을 못 찾으면 NPE 대신 어떤 컬럼이 어떤 테이블에 없는지, 그 테이블에 실제로 있는 컬럼은 무엇인지 남기고 실패한다.

```java
NestedField field = table.schema().findField(colName);
if (field == null) {
  String errorMsg = String.format(
      "Identifier column '%s' not found in table '%s'. Available columns: [%s]",
      colName, tableName, availableFields);
  LOG.error(errorMsg);
  throw new IllegalArgumentException(errorMsg);
}
```

실패하는 건 똑같다. 다만 로그만 보고 설정의 어느 줄을 고쳐야 하는지 바로 알 수 있다.

동적 라우팅의 소문자 변환은 설정으로 끌 수 있게 했다.

```properties
# 기본값 true: 지금처럼 소문자로 바꾼다
iceberg.tables.table-name-case-insensitive=false
```

이 값을 `false`로 두면 레코드에 든 테이블 이름의 대소문자를 그대로 살려 테이블을 찾는다.

중간 커밋에서는 소문자 변환을 아예 뺀 적도 있다. 그런데 그러면 레코드에는 대문자가 들어오고 테이블은 소문자로 만들어 쓰던 사람들이 바로 깨진다. 그래서 하위 호환을 위해 기존 동작을 기본값으로 두고 옵션을 추가했다. 처음엔 `dynamic-table-name-case-sensitive`(기본 false)라는 이름이었다가 `table-name-case-insensitive`(기본 true)로 바꿨다.

정리하면 커넥터가 이름의 대소문자를 다루는 곳은 세 군데이고, 사정이 저마다 달랐다.

- 레코드 필드를 테이블 컬럼에 맞출 때(`RecordConverter`): 원래 `iceberg.tables.schema-case-insensitive` 옵션이 있다.
- 식별자 컬럼을 찾을 때: 같은 컬럼 이름인데도 이 옵션을 타지 않고, 늘 대소문자를 구분했다.
- 동적 라우팅으로 테이블 이름을 고를 때: 그런 옵션 자체가 없고, 늘 소문자로 바꿨다.

그 밖에 레코드를 쓰다 실패하면 토픽, 파티션, 오프셋, 테이블 이름을 로그에 남기게 했다. 테스트는 `WorkerTest`에 대소문자를 유지하는 경우와 소문자로 바꾸는 경우를 나눠 추가했다.

## 저장소가 Apache Iceberg로 옮겨 갔다

이 PR은 머지되지 않았다. 저장소가 더 이상 관리되지 않아서 올린 날 닫았다. 저장소 README 맨 위에는 이런 안내가 있다. 코드를 Apache Iceberg 프로젝트에 기증했고, 이 저장소는 더 이상 관리하지 않는다. 지금 커넥터 코드는 `apache/iceberg`의 `kafka-connect` 모듈에 있다.

옮겨 간 커넥터는 동작 범위도 다르다. databricks 커넥터에는 upsert와 delete가 있었지만, 지금의 Apache Iceberg 커넥터는 CDC 연산을 적용하지 않고 모든 레코드를 append한다. 그래도 `id-columns`에 적은 컬럼을 못 찾으면 writer를 만들다가 태스크가 실패하는 건 같다.

upsert가 빠진 건 equality delete 때문이다. 기존 행을 찾지 않고 지울 키만 파일로 남기는 방식이라 쓰기는 빠르지만, 컴팩션 전까지 읽기가 느려진다. 개발 중인 v4 스펙에서는 equality delete를 새로 쓰는 것도 금지된다. 대신 커밋 전에 삭제 벡터로 바꾸는 PR([#18003](https://github.com/apache/iceberg/pull/18003))이 진행 중이다. 그래서 upsert가 필요해 아직 databricks 커넥터를 쓰는 곳도 있고, 나도 그렇다.

2026년 11월 `apache/iceberg` main을 확인해 보니 반만 고쳐져 있었다.

| 문제 | Apache Iceberg main |
|---|---|
| 식별자 컬럼을 못 찾으면 NPE | null 검사만 들어갔다. NPE 대신 `ID column not found: <컬럼>`으로 실패한다 |
| 동적 라우팅이 테이블 이름을 무조건 소문자로 바꿈 | 그대로. `routeValue.toLowerCase(Locale.ROOT)` |

NPE는 사라졌지만 대소문자 문제 자체는 남아 있었다. 에러 메시지에는 테이블 이름과 실제 컬럼 목록이 없고, 식별자 컬럼 조회는 여전히 `schema-case-insensitive`를 타지 않았다.

## Apache Iceberg에 다시 올린 PR

그래서 식별자 컬럼 쪽을 [apache/iceberg#19042](https://github.com/apache/iceberg/pull/19042)로 다시 올렸다. 제목은 "Kafka Connect: Honor schema-case-insensitive for id-columns"다. databricks 때와 달리 새 옵션을 만들지 않고, 이미 있는 옵션이 식별자 컬럼에도 적용되게 했다.

| 바꾼 곳 | 내용 |
|---|---|
| `RecordUtils.createTableWriter` | `iceberg.tables.schema-case-insensitive=true`면 `id-columns`를 찾을 때도 대소문자를 무시한다. 기본값(대소문자 구분)은 그대로다 |
| 에러 메시지 | `ID column not found: ID (table: default.events, top-level columns: id, data, id2)`. 앞부분은 예전 문구 그대로라 기존 로그 검색이 계속 걸린다 |
| 문서 | `schema-case-insensitive` 설명에 식별자 컬럼에도 적용된다고 적었다 |
| 테스트 | `TestRecordUtils`에 대소문자가 다를 때 실패하는 경우와, 옵션을 켜면 `ID`가 `id`로 찾아지는 경우를 추가했다 |

원래는 옵션을 켜면 레코드의 `ID` 필드는 이미 `id` 컬럼에 써졌다. 그런데 키를 `id-columns=ID`로 적으면 그 컬럼을 찾지 못해 실패했다. 같은 옵션 아래에서 데이터와 키가 다르게 동작하던 이 어긋남을 맞춘 것이다. 2026년 11월 20일에 올렸다. 동적 라우팅의 소문자 변환은 이 PR에 넣지 않았다.

## 엔진마다 다른 대소문자 기준

처음에는 옵션이 켜져 있으면 `id-columns`를 무조건 `Schema.caseInsensitiveFindField`로 찾게 했다. 리뷰어 [laskoviymishka](https://github.com/laskoviymishka)가 여기서 허점을 짚었다.

이 메서드는 이름 하나를 찾기 전에 스키마의 모든 컬럼 이름을 소문자로 바꿔 색인을 만든다. 그래서 대소문자만 다른 컬럼이 한 쌍이라도 있으면, 찾으려는 컬럼과 상관없이 예외를 던진다.

```text
테이블 컬럼: id, data, DATA
설정: id-columns=id

Cannot build lower case index: data and DATA collide
```

찾는 건 `id` 하나라 헷갈릴 게 없는데도 실패한다. "그런 테이블이 정말 있을까" 싶지만 있을 수 있다. 컬럼 이름의 대소문자를 다루는 기준이 엔진마다 다르기 때문이다.

| 엔진 | 컬럼 이름의 대소문자 | `data`와 `DATA`를 따로 둘 수 있나 |
|---|---|---|
| [PostgreSQL](https://www.postgresql.org/docs/current/sql-syntax-lexical.html) | 따옴표로 감싸면 구분하고, 아니면 소문자로 바꾼다 | 따옴표를 쓰면 가능 |
| [MySQL](https://dev.mysql.com/doc/refman/8.4/en/identifier-case-sensitivity.html) | 구분하지 않는다 | 불가능 |
| [Flink SQL](https://nightlies.apache.org/flink/flink-docs-release-1.16/docs/dev/table/sql/queries/overview) | 적은 그대로 두고 구분한다 | 가능 |
| Spark SQL | 기본은 구분하지 않는다. `spark.sql.caseSensitive=true`면 구분한다 | 옵션을 켜면 가능 |
| [Athena](https://docs.aws.amazon.com/athena/latest/ug/tables-databases-columns-names.html) | 소문자로 바꿔서 처리한다 | 이름만으로는 구분하지 못한다 |
| Iceberg 스키마 | `findField`는 구분한다 | 가능 |

한 엔진에서는 서로 다른 두 컬럼이 다른 엔진에서는 같은 이름이 된다. Iceberg 테이블은 여러 엔진이 같이 쓰므로, 커넥터는 대소문자만 다른 컬럼이 함께 있을 수 있다고 보고 동작해야 한다.

이 PR에서 실제로 위험했던 건 옵션을 켜고 name mapping(`schema.name-mapping.default`)도 쓰는 테이블이다. 이런 테이블은 레코드 필드를 맞출 때 소문자 색인을 거치지 않아서 `data`와 `DATA`가 있어도 잘 돌았다. 처음 수정안대로면 writer를 만드는 단계에서 새로 실패했을 것이다. name mapping이 없으면 필드를 맞추는 단계에서 이미 충돌이 난다.

그래서 정확히 같은 이름을 먼저 찾고, 없을 때만 대소문자를 무시하게 바꿨다.

```java
NestedField field = schema.findField(colName);
if (field == null && caseInsensitive) {
  field = schema.caseInsensitiveFindField(colName);
}
```

승인과 함께 요청이 하나 더 왔다. 정확히 같은 이름이 없고 충돌하는 컬럼도 있으면 여전히 위의 예외가 나는데, 거기에는 어느 테이블의 어느 식별자 컬럼인지가 없었다. NPE 한 줄만 보고 헤맸던 처음과 같은 문제다. 그래서 예외를 잡아 두 정보를 붙였다.

```text
Cannot resolve ID column Id case-insensitively (table: default.events): Cannot build lower case index: data and DATA collide
```

테스트도 보강했다. 처음 테스트는 writer가 만들어지는지만 봐서, `id-columns`가 무시돼도 통과할 수 있었다. 이제는 `ID`가 실제로 어느 필드로 연결되는지 확인하고, 대소문자만 다른 컬럼이 섞인 스키마도 검사한다.

## 머지된 뒤

PR은 2026년 12월 24일 main에 머지됐다. 2026년 9월에 나온 1.12.0에는 들어 있지 않으므로, 릴리스 버전을 쓴다면 이 수정이 포함된 다음 릴리스를 기다려야 한다.

설정에는 `supplyPlan`, 테이블에는 `supplyplan`인 같은 상황이 시점마다 이렇게 끝난다.

| 시점 | 결과 |
|---|---|
| databricks 커넥터 | NPE로 태스크가 죽는다. 어느 테이블, 어느 컬럼인지 로그에 없다 |
| #19042 이전의 Apache Iceberg main | `ID column not found: supplyPlan`으로 실패한다. 이유는 보이지만 여전히 죽는다 |
| [#19042](https://github.com/apache/iceberg/pull/19042) 머지 후 | `schema-case-insensitive=true`면 `supplyplan`을 찾아 정상으로 돈다. 옵션을 끄면 테이블 이름과 컬럼 목록이 담긴 에러로 실패한다 |

기본값은 대소문자 구분 그대로라서, 옵션을 켜지 않은 사용자에게 바뀌는 건 에러 메시지뿐이다. 동적 라우팅이 테이블 이름을 소문자로 바꾸는 동작은 아직 main에 그대로 있다.

## 배운 점

- **급한 불을 끄는 것과 원인을 고치는 것은 다르다.** DDL로 이름을 맞추면 그 테이블은 살아난다. 하지만 원인은 커넥터가 키 컬럼을 찾는 방식에 있었고, 그대로 두면 다음 테이블에서 또 터진다.
- **에러 메시지에는 이름이 있어야 한다.** 테이블 이름 하나만 찍혔어도 이진 탐색은 필요 없었다. 그래서 이번 PR에서는 동작을 고치면서 메시지에 테이블과 컬럼 이름도 넣었다.
- **고치기 전에 범위부터 확인한다.** 커넥터가 대소문자를 다루는 곳은 레코드 필드, 식별자 컬럼, 테이블 이름 세 군데였고 규칙이 저마다 달랐다. 이걸 펼쳐 놓고 보니 새 옵션을 만들 일이 아니라, 있는 옵션이 빠뜨린 곳을 채울 일이었다. 저장소가 아직 관리되는지도 PR을 올리기 전에 봤어야 했다.
- **내 환경에서 맞는 코드가 모두에게 맞지는 않는다.** 내 테이블만 봤을 때는 첫 수정으로 충분했다. 여러 엔진이 같이 쓰는 테이블까지 생각하면 `data`와 `DATA`가 함께 있을 수 있었고, 그건 리뷰를 받고서야 알았다.

## English summary

The Iceberg Kafka Connect sink crashed with a NullPointerException when an identifier column name differed only by case, because the lookup was case sensitive and had no null check. The log named neither the table nor the column, so I found the table by manual binary search, taking half of the tables out of the connector and putting them back. I also found that dynamic routing always lowercased table names. My first PR added a clear error message, an option to keep table name case, and better logs. I closed it because the repository is no longer maintained, and the code now lives in Apache Iceberg. Apache Iceberg had added a null check, so the task failed with a clear message instead of an NPE, but the same config still failed. I opened apache/iceberg#19042 for the rest of the identifier column problem. Instead of adding a new option, it makes the existing schema-case-insensitive option also apply to id-columns, and the error now shows the table and its columns. Engines treat column name case differently, so a table can hold both `data` and `DATA`. Review caught that a purely case-insensitive lookup throws when any two columns differ only by case, so the merged version tries the exact name first and falls back only when there is no match. It was merged into main on December 24, 2026 (KST) and is not in the 1.12.0 release. What I took away: fix the root cause and not only the failing table, map every place that shares the rule before changing one, and check the change against engines other than your own. Note that the Apache Iceberg connector is append-only today, while the databricks one supported upserts and deletes.
