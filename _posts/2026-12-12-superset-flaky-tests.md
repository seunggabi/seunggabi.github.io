---
title: "다른 PR의 CI에서 가끔 깨지던 Superset 테스트 네 개"
date: 2026-12-12 06:30:00 +0900
categories: [BI & Serving, Superset]
tags: [open-source, superset, pytest, flaky-test, python, ci]
mermaid: true
description: "apache/superset에서 상관없는 PR의 CI를 가끔 깨뜨리던 테스트 네 개를 고쳤다. 소켓 타임아웃, 락을 푸는 타이머, 무작위 테스트 데이터, import 때 바뀌는 전역 상태가 원인이었다. 각각 타임아웃 상수, 타이머의 용도, 비교 대상, 환경 변수를 설정하는 순서를 바꿔 고쳤다."
image:
  path: /assets/img/posts/superset-flaky-tests/thumb.webp
  alt: "apache/superset PR #47326 화면"
---

평소 몇 밀리초면 끝나는 Hive 테스트가 내 PR [#47183](https://github.com/apache/superset/pull/47183)의 CI 로그에 `2.95s call`로 찍혀 있었고, 결과는 실패였다.

```
E       AssertionError: ['OpenSession', 'ExecuteStatement', 'CloseOperation', 'ExecuteStatement', 'GetOperationStatus', 'GetResultSetMetadata', ...]
E       assert 'CloseOperation' == 'FetchResults'
```

2026년 12월 10일(UTC)의 unit-tests 잡이었다. #47183은 Doctor 페이지를 추가하는 PR이고 Hive 코드를 건드리지 않는다.

코드가 그대로인데 실행마다 통과와 실패가 갈리는 테스트를 flaky 테스트라고 한다. 12월 9일과 10일(UTC)에 이런 테스트를 고치는 PR을 네 개 올렸고, 이 Hive 테스트가 마지막이었다.

| PR | 깨진 테스트 | 흔들린 이유 | 바꾼 것 |
|---|---|---|---|
| [#47326](https://github.com/apache/superset/pull/47326) | Hive 전송 정리 테스트 | 느린 러너에서 2초 소켓 타임아웃이 응답보다 먼저 끝남 | 클라이언트 타임아웃을 상수 30초로 (+10/-4) |
| [#47253](https://github.com/apache/superset/pull/47253) | Teams 콜백 busy 테스트 | 1초 뒤 락을 푸는 타이머가 요청보다 먼저 실행됨 | 타이머를 30초 멈춤 방지용으로 (+2/-1) |
| [#47260](https://github.com/apache/superset/pull/47260) | TreeTable 게스트 배치 테스트 두 개 | 무작위로 만든 이름이 그룹 안에서 겹침 | 행 수 대신 서로 다른 이름 수를 비교 (+3/-2) |
| [#47237](https://github.com/apache/superset/pull/47237) | MCP 엔트리포인트 테스트 | import 때 `click.echo`를 바꾸는 코드가 같은 워커의 다른 테스트에 남음 | import 전에 `FASTMCP_TRANSPORT=sse` 설정 (+7/-1) |

![apache/superset PR #47326 화면](/assets/img/posts/superset-flaky-tests/pr-47326.webp){: width="2200" height="1210" }
_#47326 본문 첫머리. 다른 PR의 CI에서 나온 실패를 그대로 붙였다_

## 타임아웃 2초가 왜 순서를 바꾸나

이 테스트는 [#45845](https://github.com/apache/superset/pull/45845)에서 들어왔다. 운영 코드에는 Hive 쿼리가 시간 제한(Celery의 `SoftTimeLimitExceeded` 등)에 걸리면 커서를 버리는 가드 코드가 있다. 이 테스트는 그때 서버에 더 아무것도 보내지 않는지 본다. 가짜 HiveServer2를 띄우고, FetchResults 응답을 읽는 순간 시간 제한 예외를 일으킨 뒤, 서버가 마지막으로 받은 요청이 FetchResults인지 확인한다.

fixture(테스트마다 가짜 서버와 연결을 준비하는 pytest 함수)는 클라이언트 소켓에 2초 읽기 타임아웃을 걸어 두었다. 응답이 영영 안 오는 회귀가 생겨도 테스트가 멈추지 않고 실패하게 하려는 장치다. 문제는 부하가 걸린 CI 러너에서 가짜 서버의 응답이 2초 넘게 늦은 경우다.

```mermaid
sequenceDiagram
    participant C as pyhive 클라이언트
    participant S as 가짜 HiveServer2
    C->>S: FetchResults
    Note over C: 2초 안에 응답 헤더가 안 옴, 소켓 타임아웃
    Note over C: 시간 제한이 아니므로 가드는 커서를 버리지 않음
    C->>S: closing(cursor)가 CloseOperation 전송
    S-->>C: 늦게 도착한 FetchResults 응답
    Note over C: 이 응답을 읽을 때 테스트 훅이 SoftTimeLimitExceeded 발생
    Note over S: 마지막 요청 = CloseOperation
```

소켓 타임아웃은 가드가 잡는 시간 제한 예외가 아니어서, 가드는 커서를 버리지 않았고 `closing(cursor)`가 CloseOperation을 보냈다. 그래서 `assert raised.value is timeout`은 통과하고 마지막 요청 검사만 깨진다.

고친 것은 숫자 하나다. `test_impala_transport.py`에 `CLIENT_TIMEOUT_SECONDS = 30`을 두고 Impala 쪽 fixture와 Hive 쪽 fixture(소켓, HTTP)가 모두 이 값을 쓰게 했다. 타임아웃을 없애지 않았으므로 진짜 회귀가 생기면 여전히 멈추지 않고 실패한다.

재현은 가짜 서버의 FetchResults에 `time.sleep(2.5)`를 넣어서 했다. `test_impala_transport.py`와 `test_hive_transport.py` 두 파일을 함께 돌리면 고치기 전에는 421개 중 42개가 깨졌고 CI와 같은 `'CloseOperation' == 'FetchResults'`가 나왔다. 고친 뒤에는 같은 지연에서 421개가 모두 통과했다. 지연 없이 로컬에서 2,400번 돌렸을 때는 한 번도 깨지지 않았다. 러너가 2초 넘게 멈춰야만 나오는 실패라서다.

## 요청보다 먼저 락을 풀던 1초 타이머

Teams 콜백은 Teams SDK가 인증한 설치 이벤트를 받는 `/api/v1/teams/events/` 엔드포인트다. 요청마다 SDK 서버의 `on_request` 콜백을 바꿔 끼우므로 락으로 한 번에 하나씩만 처리하고, 정해진 시간 안에 락을 못 잡으면 503을 돌려준다. 이 동작을 보는 `test_busy_callback_skips_sdk_and_installation_processing[True]`가 다른 PR의 CI에서 이렇게 깨졌다.

```
ValueError: not enough values to unpack (expected 3, got 0)
```

테스트는 콜백 락을 먼저 잡고, 요청이 들어오면 콜백이 바쁘다는 503이 나오는지 본다. 락은 `Timer(1.0, lock.release)`로 1초 뒤에 풀리게 해 두었다. 느린 러너에서는 요청이 `lock.acquire(timeout=...)`에 닿기 전에 타이머가 먼저 실행됐다. 락이 풀려 있으니 콜백은 바쁘지 않고, mock으로 바꿔 둔 `server.handle_request`가 `MagicMock`을 돌려주고, `Response()`가 그 mock을 status로 받다가 위 에러를 냈다. `[False]` 케이스는 락에 가기 전에 401을 돌려주므로 이 타이밍 문제가 없다.

1초는 "요청이 1초 안에 락에 닿는다"는 가정이었다. 바꾼 뒤에는 타이머가 30초짜리 멈춤 방지 장치일 뿐이다. 30초 안에는 타이머가 돌지 않으니 락은 요청 내내 잡혀 있고, 요청이 끝나면 테스트에 원래 있던 `finally` 블록이 타이머를 취소하고(`Timer.cancel()`은 타이머가 아직 기다리는 중이면 실행을 막는다) 락을 푼다. 요청 앞에 `time.sleep(1.5)`를 넣어 느린 러너를 흉내 내면 1초 타이머 버전만 깨진다.

## 무작위 이름이 겹치면 행 수가 하나 많다

TreeTable 차트의 데이터 API를 임베디드 대시보드의 게스트 사용자로 호출하는 배치 테스트 두 개는 SQLite CI에서 `25 == 24`, `16 == 15`처럼 하나씩 어긋났다.

테스트 데이터 `birth_names`는 `name`을 3~10자의 무작위 소문자 문자열로 채운다. 테스트는 주(state)별 자식 행을 가져오는 쿼리와 `COUNT_DISTINCT(name)`으로 개수를 세는 쿼리를 함께 보내고, 보여 준 행 수가 그 개수와 같은지 본다. 한 주 안에서 이름이 한 번이라도 겹치면 행은 25개인데 서로 다른 이름은 24개가 된다.

```python
assert len({row["name"] for row in shown}) == min(total, 100)
```

보여 준 행에서 서로 다른 이름 수를 세도록 바꿨다. 보내는 요청은 그대로다. 데이터를 만들기 전에 `random`의 seed를 고정하고 20,000개 seed를 돌려 보니 8개에서 CA나 NY 안의 이름이 겹쳤고, 2개는 (주, 성별) 그룹 안에서 겹쳤다. seed 4215에서는 CA 남자아이 행이 14개인데 서로 다른 이름은 13개다.

## import 한 번이 같은 워커의 다른 테스트를 바꾼다

`superset/mcp_service/__main__.py`는 import될 때 `FASTMCP_TRANSPORT`가 없으면(기본값 stdio) `click.echo`와 `click.secho`를 stderr로 쓰는 함수로 바꿔 끼운다. MCP(AI 도구가 서버와 주고받는 프로토콜)의 stdio 전송에서는 서버가 stdout에 MCP 메시지 말고는 아무것도 쓰면 안 되기 때문이다. 이 교체는 되돌리지 않는다. 그리고 Python은 한 번 import한 모듈을 `sys.modules`에 두고 다시 실행하지 않으니, 바뀐 `click.echo`는 그 프로세스가 끝날 때까지 남는다.

같은 파일의 앞 두 테스트는 import 전에 `monkeypatch.setenv("FASTMCP_TRANSPORT", ...)`를 하는데, `test_add_default_middlewares_installs_response_caching`만 하지 않았다. 이 테스트가 워커에서 그 모듈을 처음 import하면, 같은 워커에서 이후에 도는 테스트가 모두 stderr용 `click.echo`를 받는다. `CliRunner(...).invoke(...).stdout`으로 click 출력을 읽는 테스트는 종료 코드 0에 빈 문자열을 본다. Superset의 unit 테스트는 pytest-xdist(테스트를 여러 워커 프로세스에 나눠 돌리는 pytest 플러그인)로 `pytest -n auto --dist loadfile`처럼 돈다. `loadfile`은 한 파일의 테스트를 한 워커에 묶어 보낼 뿐이라, 어떤 파일들이 같은 워커에 모이느냐에 따라 결과가 달라졌다.

고친 방법은 앞 두 테스트와 같다. import 전에 `monkeypatch.setenv("FASTMCP_TRANSPORT", "sse")`를 한다. monkeypatch는 테스트가 끝나면 환경 변수를 되돌리므로 다른 테스트에 새는 것도 없다. 이 테스트 뒤에 `click.echo.__module__`을 보는 테스트를 붙이고 xdist를 끄면(`-p no:xdist`) 고치기 전에는 바로 `'superset.mcp_service.__main__' == 'click.utils'`로 깨진다.

## 타임아웃과 재현에 남는 질문

### 타임아웃을 30초로 늘리면 테스트가 느려지지 않나

느려지지 않는다. 타임아웃은 응답이 안 올 때만 기다리는 상한이고, 정상 실행에서는 응답이 몇 밀리초 안에 온다. Hive와 Impala 전송 테스트 두 파일은 바꾸기 전과 후 모두 직렬로 약 80초가 걸렸다. pytest-repeat로 Hive 파일을 200번 반복한 실행은 22,200개가 통과했다.

### 왜 로컬에서는 안 깨지나

무작위 데이터가 원인인 TreeTable을 빼면, 세 테스트 모두 깨지는 조건이 코드가 아니라 실행 환경에 있다. Hive는 러너가 2초 넘게 멈춰야 하고, Teams는 요청이 1초 안에 락까지 가지 못해야 한다. MCP는 `--dist loadfile`이 어떤 파일들을 같은 워커에 모으느냐에 달려 있다.

## 참고 자료

- [apache/superset#47326](https://github.com/apache/superset/pull/47326), [CI 실패 잡](https://github.com/apache/superset/actions/runs/48595622427/job/149370896139)
- [apache/superset#47253](https://github.com/apache/superset/pull/47253)
- [apache/superset#47260](https://github.com/apache/superset/pull/47260)
- [apache/superset#47237](https://github.com/apache/superset/pull/47237)
- [apache/superset#45845](https://github.com/apache/superset/pull/45845) (Hive 전송 테스트가 들어온 PR)
- [pytest-xdist: Distributing tests](https://pytest-xdist.readthedocs.io/en/stable/distribution.html)
- [pytest: monkeypatch](https://docs.pytest.org/en/stable/how-to/monkeypatch.html)
- [Python: threading.Timer](https://docs.python.org/3/library/threading.html#timer-objects)
- [Python: socket.settimeout](https://docs.python.org/3/library/socket.html#socket.socket.settimeout)
- [Python: The module cache](https://docs.python.org/3/reference/import.html#the-module-cache)
- [MCP: Transports (stdio)](https://modelcontextprotocol.io/specification/2025-06-18/basic/transports)

## English summary

I fixed four flaky tests in Apache Superset that failed now and then on CI for unrelated pull requests. A Hive test hit its own 2 second socket timeout on a slow runner. A Teams test released its lock from a 1 second timer before the request arrived. Two TreeTable tests counted rows, but the random test data could repeat a name. An MCP test imported a module that swaps `click.echo` for the rest of the worker. For each one I forced the failing condition, such as a 2.5 second delay or a fixed random seed, to show the old test fails and the new one passes. I kept the timeouts, because a real regression should still fail and not hang the test run.
