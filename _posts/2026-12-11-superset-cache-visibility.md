---
title: "Superset 차트 캐시를 보이게 만든 PR 일곱 개"
date: 2026-12-11 09:00:00 +0900
categories: [BI & Serving, Superset]
tags: [open-source, superset, cache, python, react, celery]
description: "Superset 캐시가 언제 것이고 언제 만료되는지, 설정이 맞는지 알 수 없던 문제와 IN 필터 값 순서로 캐시가 갈라지던 문제를 PR 일곱 개로 고쳤다. 화면 표시, 캐시 키, doctor, 이벤트 로그를 정리한다."
---

2026년 12월 8일부터 10일(UTC) 사이에 apache/superset에 캐시 관련 PR 일곱 개가 머지됐다. 모두 결과 캐시(차트 쿼리 결과를 저장해 두었다가 같은 요청에 다시 내주는 것)를 다룬다. 기능 하나를 크게 넣은 것이 아니라, 캐시를 둘러싼 "알 수 없다"를 하나씩 줄이는 작은 변경들이다.

묶어 보면 문제는 네 가지였다.

- 대시보드를 보는 사람은 숫자가 언제 캐시된 것이고 언제 바뀔지 알 수 없다.
- 같은 결과를 내는 쿼리인데 IN 필터 값의 순서만 달라도 캐시를 따로 쓴다.
- 운영자는 캐시 설정이 제대로 되어 있는지 한곳에서 확인할 방법이 없다.
- 비동기 쿼리를 켜면 이벤트 로그로 캐시 적중률과 미스 지연을 제대로 잴 수 없다.

Superset Discussions에 캐시와 쿼리 성능 로드맵 [#47175](https://github.com/apache/superset/discussions/47175)을 올려 두었다. 이 가운데 다섯 개 PR은 본문에 로드맵의 몇 단계인지 적었다. 캐시 키 정리(1단계, #47102), 캐시 나이와 만료(2단계, #47101), 설정 검사(3단계, #47120), 요청별 데이터(4단계, #47176, #47178)다. #47099와 #47100은 로드맵을 올리기 전에 머지되어 본문에 단계 표기가 없지만, 로드맵에서는 2단계에 들어 있다. 이어지는 PR은 아직 열려 있고, 글 끝에 적었다.

| PR | 내용 | 머지(UTC) |
|---|---|---|
| [apache/superset#47100](https://github.com/apache/superset/pull/47100) | 캐시 타임아웃 0과 -1 설명 | 2026-12-08 15:04 |
| [apache/superset#47099](https://github.com/apache/superset/pull/47099) | 차트 캐시 만료 시각 표시 | 2026-12-08 18:02 |
| [apache/superset#47176](https://github.com/apache/superset/pull/47176) | 비동기 read-back 표시 | 2026-12-10 04:40 |
| [apache/superset#47102](https://github.com/apache/superset/pull/47102) | IN 필터 값 순서와 무관한 캐시 키 | 2026-12-10 04:40 |
| [apache/superset#47120](https://github.com/apache/superset/pull/47120) | `superset doctor` 명령 | 2026-12-10 04:41 |
| [apache/superset#47101](https://github.com/apache/superset/pull/47101) | 대시보드 헤더에 캐시 나이 표시 | 2026-12-10 04:46 |
| [apache/superset#47178](https://github.com/apache/superset/pull/47178) | 비동기 쿼리 지연 이벤트 로그 | 2026-12-10 09:33 |

## 캐시된 숫자가 언제 것인지 모른다

차트가 캐시에서 나오면 차트 메뉴의 "Force refresh" 아래에 "Cached 5 minutes ago" 같은 문구가 뜬다. 언제 캐시됐는지는 알려 주지만 언제까지 그 결과를 계속 쓸지는 알려 주지 않는다. 숫자가 지금 것인지 궁금한 사람은 캐시가 1분 뒤에 바뀌는지 하루 뒤에 바뀌는지 모르니 강제 새로고침을 누르게 된다. 그러면 캐시를 건너뛰고 쿼리가 다시 데이터베이스로 간다.

### 만료 시각을 같이 보여 준다

[apache/superset#47099](https://github.com/apache/superset/pull/47099)는 그 문구에 만료 시각을 붙였다. 타임아웃이 양수면 "Cached 17 minutes ago, expires in 43 minutes", 0이면 "Cached 17 minutes ago, no expiry set"이 된다. 타임아웃을 모르거나 계산한 만료 시각이 이미 지났으면(서버와 브라우저의 시계가 어긋난 경우 등) 전처럼 "Cached ..."만 쓴다.

고칠 곳은 서버에도 있었다. 차트 데이터 응답에는 원래 `cache_timeout` 필드가 있다. 그런데 캐시 적중일 때 이 값은 지금 요청에 대해 계산한 타임아웃이지, 캐시에 쓸 때의 타임아웃이 아니다. 비동기 최소 TTL(`GLOBAL_ASYNC_QUERIES_MIN_CACHE_TTL`), 요청별 타임아웃, 또는 쓴 뒤에 바뀐 차트·데이터셋·데이터베이스 설정 때문에 둘이 다를 수 있다. 그래서 캐시 값 옆에 쓸 때의 타임아웃을 함께 저장하고, 읽을 때 꺼낸다. 아래에서 추가한 줄은 마지막 한 줄이고, 위 두 줄은 원래 있던 코드다.

```python
                "queried_dttm": self.queried_dttm,
                "dttm": self.queried_dttm,  # Backwards compatibility
                "cache_timeout": timeout,
```

응답은 저장된 값이 있으면 그것을, 없으면 전처럼 계산한 값을 쓴다.

```python
            "cache_timeout": (
                cache.cache_timeout
                if cache.cache_timeout is not None
                else self.get_cache_timeout()
            ),
```

이 변경 전에 쓴 캐시 항목에는 저장된 타임아웃이 없다. 그 항목은 지금까지와 같은 값으로 돌아가므로 순차 배포 중에도 깨지지 않고, 시간이 지나면 저절로 만료된다. 새 엔드포인트나 마이그레이션은 없다.

### 0은 "캐시 안 함"이 아니다

캐시 타임아웃은 차트, 데이터셋, 데이터베이스 세 곳에서 정할 수 있다. 데이터베이스 설정의 도움말만 0과 -1을 제대로 설명하고 있었다. 0은 "캐시하지 않음"처럼 읽히지만 flask-caching(Superset이 쓰는 Flask 캐시 라이브러리)에서는 "만료 없음"이다. 누군가 강제 새로고침을 하기 전까지 같은 결과가 계속 나온다.

[apache/superset#47100](https://github.com/apache/superset/pull/47100)은 차트와 데이터셋의 도움말을 데이터베이스 쪽과 맞추고, 관리 문서 `cache.mdx`에 표를 넣었다. 동작은 바뀌지 않는다.

| 값 | 차트 데이터에 미치는 효과 |
|---|---|
| 비어 있음 | 차트, 데이터셋, 데이터베이스, `DATA_CACHE_CONFIG["CACHE_DEFAULT_TIMEOUT"]`, 최상위 `CACHE_DEFAULT_TIMEOUT` 순으로 넘어간다 |
| 양수 | 그 초만큼 캐시한다 |
| `0` | 만료 없이 캐시한다 |
| `-1` | 캐시를 건너뛴다. 요청마다 데이터베이스에 쿼리한다 |

### 대시보드 전체의 캐시 나이

만료 시각은 차트 메뉴를 하나씩 열어야 보인다. [apache/superset#47101](https://github.com/apache/superset/pull/47101)은 대시보드 헤더의 수정자·소유자 정보 옆에 "Cached data: up to 2 hours old" 같은 한 줄을 넣었다. 나이는 불러온 차트 중 가장 오래된 `cached_dttm`으로 정하고, 페이지를 열어 두면 1분마다 갱신된다.

기본값은 꺼짐이다([꺼 둔 환경을 그대로 두는 일](/posts/superset-opt-in-setting-off/)은 다운로드 사유 기능 때도 신경 쓴 부분이다). 대시보드 설정 "Show chart query timestamps"(차트별 "Last queried at" 표시와 같은 설정)를 켰을 때만 보이고, 캐시에서 나온 차트가 하나도 없거나 편집 모드, 임베디드 대시보드, 모바일에서는 숨는다. 이미 redux 상태에 있는 값만 읽으므로 네트워크 요청이 늘지 않는다.

툴팁에는 캐시에서 나온 차트 수가 나오고, 새로 쿼리한 차트가 하나라도 있으면 그 수도 나온다. 편집 권한이 있는 사람에게만 한 줄이 더 보인다.

```tsx
  if (userCanEdit && neverExpireCount > 0) {
    lines.push(
      tn(
        '%s chart has a cache timeout of 0, so its cached data never expires.',
        '%s charts have a cache timeout of 0, so their cached data never expires.',
        neverExpireCount,
        neverExpireCount,
      ),
    );
  }
```

편집 권한은 헤더에 원래 있던 `userCanEdit` 검사를 그대로 쓴다. 편집 권한이 없는 사람에게는 이 줄이 툴팁에도 접근성 레이블에도 나오지 않는다. 항목은 클릭 동작이 없는 버튼이라 키보드 포커스로도 툴팁이 열리고, `aria-label`에 같은 내용이 들어간다.

`cached_dttm`은 UTC로 읽는다. 새 캐시 항목은 `+00:00`으로 끝나지만 예전 버전이 쓴 항목에는 시간대가 없어서, 그대로 `Date.parse`에 넘기면 브라우저의 지역 시간으로 읽힌다. 그래서 시간대가 없으면 `Z`를 붙여 파싱한다.

## IN 필터 값 순서만 달라도 캐시를 따로 쓴다

차트 결과의 캐시 키는 `QueryObject.cache_key()`가 만든다. 이 키는 `filter` 목록을 그대로 해시한다. 네이티브 셀렉트 필터는 사용자가 고른 순서대로 값을 보내므로 `country IN ['US', 'KR']`과 `country IN ['KR', 'US']`는 같은 행을 돌려주는데도 캐시 항목이 두 개 생긴다. 한 사람은 US 다음 KR을, 다른 사람은 KR 다음 US를 고르면 두 번째 사람은 캐시를 놓치고 웨어하우스에 같은 쿼리를 다시 보낸다.

[apache/superset#47102](https://github.com/apache/superset/pull/47102)는 캐시 키를 만들 때만 IN·NOT IN 값의 사본을 정렬한다. 실제로 실행하는 쿼리와 `QueryObject.filter`의 순서는 그대로다.

```python
        for flt in self.filter:
            val = flt.get("val")
            if (
                str(flt.get("op")).upper() in set_ops
                and isinstance(val, list)
                and len({literal_kind(value) for value in val}) == 1
            ):
                keys = [sort_key(value) for value in val]
                if keys != sorted(keys):
                    reordered = True
                    normalized_filter.append({**flt, "val": sorted(val, key=sort_key)})
                    continue
            normalized_filter.append(flt)
        if reordered and not self._filter_value_order_may_matter():
            cache_dict["filter"] = normalized_filter
```

`len({literal_kind(value) ...}) == 1` 조건은 모든 값의 타입이 같을 때만 정렬한다는 뜻이다. SQLAlchemy는 IN 바인드의 타입을 첫 값으로 정한다. 그래서 리터럴 바인드에서 `[1, 1.5]`는 `IN (1, 1)`로, `[1.5, 1]`은 `IN (1.5, 1)`로 렌더링된다. 문자열도 ASCII와 아닌 것을 다른 종류로 본다. SQL Server에서는 첫 값이 `Unicode`일 때만 `N'...'` 접두사가 붙기 때문이다. 순서가 바뀌었는지는 `==`가 아니라 정렬 키로 판단한다. 파이썬에서 `1 == 1.0 == True`라서다.

{% raw %}더 조심한 쪽은 템플릿이다. 가상 데이터셋이나 사용자 SQL이 `{{ filter_values('country')[0] }}`처럼 값의 순서를 읽으면, 두 순서가 다른 SQL을 만든다. 이때는 캐시를 나눠 쓰면 안 된다. `_filter_value_order_may_matter()`가 참이면 정렬한 목록을 쓰지 않는다. 템플릿 처리가 켜져 있고 템플릿이 들어갈 수 있는 문장 중 하나라도 Jinja 태그(`{{`나 `{%`)를 담고 있으면 참이다. 사용자 템플릿 프로세서를 쓰거나, 시간 오프셋이 있거나, 차트를 원본으로 하는 주석 레이어가 있거나, 데이터소스가 `SqlaTable`이 아니거나, 이 검사 자체가 예외를 내도 참이다. 템플릿 쪽 판단은 `SqlaTable.filter_value_order_may_matter()`가 맡고, 맨 앞에서 기능 플래그를 본다.{% endraw %}

```python
        if not is_feature_enabled("ENABLE_TEMPLATE_PROCESSING"):
            return False
```

`ENABLE_TEMPLATE_PROCESSING`은 기본값이 꺼짐이다. 그때는 시간 오프셋, 차트 주석 레이어, `SqlaTable`이 아닌 데이터소스 같은 앞의 예외를 빼면 타입이 같은 모든 목록에 정규화가 적용된다. 템플릿이 들어갈 수 있는 문장 목록은 `SqlaTable.get_templatable_statements()`로 옮겨서, 기존의 `has_extra_cache_key_calls()`와 새 검사가 같은 목록을 쓴다. 새 템플릿 위치가 이 목록에 빠지면 실패하는 테스트도 넣었다.

배포 직후에는 순서가 정렬되지 않았던 IN 필터를 가진 쿼리의 키가 한 번 바뀐다. 그 항목은 한 번 캐시를 놓치고 새 키로 다시 쌓인다. PR 본문에는 적중률이 얼마나 오르는지 같은 수치는 적지 않았다.

## 캐시 설정이 맞는지 확인할 곳이 없다

설정 실수는 눈에 잘 띄지 않는다. `DATA_CACHE_CONFIG`가 `NullCache`로 남아 차트 결과가 전혀 캐시되지 않거나, 키 접두사가 빈 캐시가 Celery 큐와 같은 Redis 데이터베이스에 있거나, `GLOBAL_ASYNC_QUERIES`를 켰는데 워커와 웹 서버가 데이터 캐시를 공유하지 못하는 경우다.

[apache/superset#47120](https://github.com/apache/superset/pull/47120)은 `superset doctor` 명령을 추가했다. 결과마다 `ok`, `info`, `warn`, `fail` 중 하나와 메시지, 고칠 방법을 한 줄씩 출력한다. 첫 PR에는 검사 세 개만 넣었다.

- `cache-backends`: 캐시별 백엔드 클래스. 데이터 캐시의 `NullCache` 등을 경고한다.
- `shared-keyspace`: 키 접두사가 빈 Redis 캐시가 Celery 브로커나 결과 백엔드와 같은 서버·db를 쓰면 경고한다. 그 캐시에 누가 `clear()`를 부르면 `FLUSHDB`가 실행되어 대기 중인 Celery 작업까지 지워진다.
- `async-queries`: `GLOBAL_ASYNC_QUERIES`가 켜졌을 때 데이터 캐시가 프로세스 하나에만 사는 `SimpleCache`면 경고한다.

세 검사 모두 설정과 Superset이 시작할 때 이미 만든 캐시 객체만 읽는다. 연결을 열지 않고, 데이터베이스에 쿼리하지 않고, 아무것도 쓰지 않는다. 설정 파일 대신 실제 백엔드 객체를 보기 때문에 `CACHE_REDIS_URL`과 `CACHE_REDIS_HOST` 중 무엇이 적용됐는지, 접두사를 안 정했을 때 flask-caching이 쓰는 `flask_cache_` 기본값까지 그대로 본다.

```python
    if isinstance(backend, SimpleCache):
        return [
            Result(
                WARN,
                "GLOBAL_ASYNC_QUERIES is on but DATA_CACHE_CONFIG uses SimpleCache, "
                "which lives in one process. Workers write results that web "
                "servers cannot read.",
                "Use a shared backend such as RedisCache.",
            )
        ]
```

PR 본문에 실은 예시에서 `superset doctor --strict`의 마지막 부분은 이렇다.

```
Async
  warn  async-queries    GLOBAL_ASYNC_QUERIES is on but DATA_CACHE_CONFIG uses SimpleCache, which lives in one process. Workers write results that web servers cannot read.
                         fix: Use a shared backend such as RedisCache.

0 failed, 2 warnings, 1 info.
$ echo $?
1
```

종료 코드는 실패가 없으면 0, 실패가 있으면 1이고, `--strict`를 주면 경고만 있어도 1이다. 메시지에 들어가는 URL의 인증 정보(사용자 이름과 비밀번호)는 결과를 만들 때 `***`로 가린다. Redis `maxmemory_policy` 확인, 캐시별 쓰기 왕복, 타임아웃 0이나 -1인 차트 찾기 같은 검사는 네트워크나 메타데이터 DB 접근이 필요해서 후속 PR로 미뤘다.

## 비동기 쿼리는 이벤트 로그로 잴 수 없다

`GLOBAL_ASYNC_QUERIES`를 켜면 캐시를 놓친 차트 요청은 202를 돌려주고 Celery 워커가 쿼리를 실행한다. 작업이 끝나면 클라이언트가 같은 요청을 `async_mode` 없이 다시 보내 캐시에 담긴 결과를 읽는다. 그래서 이벤트 로그에는 `ChartDataRestApi.data` 행이 두 개 생기고, 두 번째 행은 평범한 캐시 적중처럼 보인다. 미스 하나가 미스 하나와 적중 하나로 세어진다.

[apache/superset#47176](https://github.com/apache/superset/pull/47176)은 그 두 번째 요청에 쿼리 인자를 붙였다.

```ts
  if (asyncReadBack) qs.async_read_back = 'true';
```

본문 필드가 아니라 쿼리 인자로 한 데는 이유가 있다. 차트 데이터 스키마는 모르는 본문 필드를 거절하므로, 새 프런트엔드가 예전 백엔드에 보내면 400이 난다. 모르는 쿼리 인자는 무시된다. 이 표시는 "캐시 적중"이 아니라 "비동기 결과를 다시 읽는 요청"이라는 뜻이다. 그 사이 캐시가 밀려났으면 다시 계산해도 표시는 붙으므로, 분석할 때는 `is_cached`와 함께 봐야 한다.

반대편 문제도 있었다. 202를 돌려준 요청 행에는 쿼리 시간이 없고, 실제로 쿼리한 워커는 이벤트 로그에 아무것도 남기지 않았다. [apache/superset#47178](https://github.com/apache/superset/pull/47178)은 캐시를 놓쳐 쿼리를 실행한 워커 작업마다 `async_chart_query` 이벤트를 하나 남긴다.

```python
        event_logger.log_with_context(
            action="async_chart_query",
            duration=timedelta(milliseconds=query_ms),
            log_to_statsd=False,
            include_request_data=False,
            job_id=str(get_context().task_uuid),
            slice_id=slice_.id if slice_ else None,
            dashboard_id=dashboard_id or get_query_log_context().get("dashboard_id"),
            query_index=query_index,
            is_totals_prerequisite=is_totals_prerequisite,
            query_ms=query_ms,
            status=str(status) if status else None,
            cache_key=result.payload.get(CACHE_KEY_PAYLOAD_KEY),
        )
```

쿼리가 실패해서 돌아와도 `status: failed`로 남으므로, 미스 지연을 계산할 때는 `status`로 걸러야 한다. `query_ms`는 웨어하우스 시간만이 아니라 연결, 실행, 가져오기, DataFrame 생성을 합친 Superset 쪽 벽시계 시간이고, 문서에도 그렇게 적었다. 로그 쓰기에서 난 예외는 잡아서 작업이 실패하지 않게 했다. StatsD 카운터는 늘리지 않는다.

## 아직 열려 있는 것

같은 주제의 PR 가운데 아직 열려 있는 것도 많다. 이 글을 쓰는 시점(2026년 12월 11일)에 열려 있는 캐시 관련 PR은 다음과 같다. 설명은 PR 제목을 옮긴 것이다.

- [apache/superset#47103](https://github.com/apache/superset/pull/47103) 차트 캐시 타임아웃 옆에 최근 캐시 사용량 표시
- [apache/superset#47181](https://github.com/apache/superset/pull/47181) doctor: 레지스트리와 캐시 백엔드, 타임아웃, 정리(pruning) 검사
- [apache/superset#47182](https://github.com/apache/superset/pull/47182) doctor: 차트 데이터 로그에서 피할 수 있었던 캐시 미스를 가진 차트 찾기
- [apache/superset#47183](https://github.com/apache/superset/pull/47183) doctor: 관리자 Doctor 페이지, REST API, 검토용 내보내기
- [apache/superset#47184](https://github.com/apache/superset/pull/47184) doctor: 제안한 차트 `cache_timeout` 적용과 되돌리기
- [apache/superset#47185](https://github.com/apache/superset/pull/47185) MCP: 캐시 타임아웃과 요청 통계를 주는 `get_chart_performance` (머지된 버전은 요청 통계를 빼고 실제 타임아웃과 그 출처만 준다)
- [apache/superset#47188](https://github.com/apache/superset/pull/47188) doctor: 데이터셋·차트·데이터베이스 정의의 사용자별 캐시 키 검사
- [apache/superset#47202](https://github.com/apache/superset/pull/47202) doctor: 변경 전 기간과 비교해 doctor 변경의 효과 재기

차트 데이터 이벤트에 캐시와 쿼리 정보를 기록하는 [apache/superset#47121](https://github.com/apache/superset/pull/47121)은 2026-12-10 23:35(UTC)에, 기존 차트 캐시·쿼리 지표에 opt-in `chart_id` 태그를 붙이는 [apache/superset#47177](https://github.com/apache/superset/pull/47177)은 2026-12-12 07:16(UTC)에 머지됐다.

이 가운데 #47103, #47182, #47183, #47184, #47188, #47202는 draft다. 열려 있는 PR이라 머지 전에 내용이 바뀔 수 있다. #47185는 2026-12-15에 머지됐다.

## 스스로 묻고 답하기

### 비동기 쿼리를 켜면 헤더가 "몇 초 전"으로만 나오지 않나

그렇다. `GLOBAL_ASYNC_QUERIES`를 켜면 처음 불러올 때 쿼리를 백그라운드 작업이 실행하고, 클라이언트는 그 작업이 채운 캐시에서 결과를 가져온다. 그래서 그 차트는 `is_cached: true`에 몇 초 전의 `cached_dttm`으로 돌아오고, 헤더는 "Cached data: up to a few seconds old"가 된다. 차트별 "Cached ..." 툴팁도 같은 값을 보여 주고, 나이 자체는 정확하다.

### 헤더의 기존 메타데이터 바에 항목을 추가하면 되지 않나

`MetadataBar`는 `@superset-ui/core`에 있고 정해진 항목 타입만 받는다. 캐시 나이 타입을 넣으려면 대시보드에서만 쓰는 용도로 공유 컴포넌트와 타입을 바꿔야 한다. 그래서 같은 줄 옆에 별도 항목으로 두고, 언제 보이는지는 메타데이터 바와 같은 규칙을 따르게 했다.

## 참고 자료

- [apache/superset#47099](https://github.com/apache/superset/pull/47099)
- [apache/superset#47100](https://github.com/apache/superset/pull/47100)
- [apache/superset#47101](https://github.com/apache/superset/pull/47101)
- [apache/superset#47102](https://github.com/apache/superset/pull/47102)
- [apache/superset#47120](https://github.com/apache/superset/pull/47120)
- [apache/superset#47176](https://github.com/apache/superset/pull/47176)
- [apache/superset#47178](https://github.com/apache/superset/pull/47178)
- [Roadmap: getting more answers from less warehouse time (#47175)](https://github.com/apache/superset/discussions/47175)
- [Superset 캐시 설정 문서](https://github.com/apache/superset/blob/master/docs/admin_docs/configuration/cache.mdx)

## English summary

Seven of my cache-related pull requests were merged into Apache Superset between December 8 and 10, 2026 (UTC). The dashboard chart menu now shows when a cached result expires, using the timeout the entry was stored with, and the dashboard header can show how old the cached data is. The chart and dataset help texts now explain that a timeout of 0 means no expiry. Cache keys no longer depend on the order of IN filter values, unless a template could read that order. A new `superset doctor` command checks the cache configuration without opening connections. With async queries, the read-back request is marked in the event log, and the worker logs the query latency of each cache miss. Of the follow-up pull requests, [#47177](https://github.com/apache/superset/pull/47177), which adds opt-in `chart_id` tags to the existing chart cache and query metrics, was merged on December 12, 2026 (UTC). The rest are still open.
