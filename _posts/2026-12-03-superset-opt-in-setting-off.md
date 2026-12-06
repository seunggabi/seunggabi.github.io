---
title: "Superset CSV·XLSX 다운로드에 사유를 받는 기능을 넣었다 (PR 44499)"
date: 2026-12-03 18:00:00 +0900
categories: [BI & Serving, Superset]
tags: [open-source, superset, react, python, frontend]
description: "Superset에서 CSV·XLSX를 내려받을 때 사유를 묻고 Action Log에 남기는 기능 REQUIRE_DOWNLOAD_REASON을 PR 44499로 넣었다. 화면의 입력 창, 서버의 거절, 예약 리포트, 그리고 설정을 꺼 둔 환경을 그대로 두는 분기를 코드로 정리한다."
---

[apache/superset#44499](https://github.com/apache/superset/pull/44499)로 Superset에 다운로드 사유 기능을 넣었다. 설정 `REQUIRE_DOWNLOAD_REASON`을 켜면 CSV·XLSX를 내려받을 때 "왜 내려받나"를 묻는 창이 뜨고, 입력한 사유가 Action Log(Superset의 활동 기록)에 남는다. 사유 없이 API를 직접 부르면 서버가 400으로 거절한다. 2026년 12월 3일(UTC)에 master에 머지됐다.

기능을 제안하고 커뮤니티 투표를 거친 과정은 [SIP-230 글](/posts/superset-download-reason-sip/)에 적었다. 이 글은 코드 쪽 이야기다.

기본값은 꺼짐이다. 그래서 코드를 짜면서 가장 신경 쓴 것은 꺼 둔 환경에서 아무것도 바뀌지 않게 하는 일이었다. 예를 들어 SQL Lab(브라우저에서 SQL을 직접 실행하는 화면)의 CSV 내려받기 버튼은, 스트리밍 내보내기를 쓰지 않을 때 `href`가 있는 링크다. 새 탭에서 열기나 Ctrl+클릭을 브라우저가 알아서 처리한다. 여기에 사유 창을 끼워 넣으려면 클릭 이벤트에서 `preventDefault()`를 불러 이동을 가로채야 한다. 그러면 이 기능을 쓰지 않는 환경에서도 링크가 다르게 움직일 수 있다.

## 링크의 기본 동작은 어떻게 남기나

SQL Lab의 다운로드 핸들러(클릭했을 때 실행되는 함수)는 맨 앞에서 빠져나간다.

```tsx
const confirmLimit =
  limitingFactor === LimitingFactor.Dropdown && limit === rowsCount;
if (!isDownloadReasonRequired() && !confirmLimit) {
  // 설정이 꺼져 있으면 링크의 기본 이동을 그대로 둔다
  logAction(LOG_ACTIONS_SQLLAB_DOWNLOAD_CSV, {});
  return;
}
event.preventDefault();
```

`confirmLimit`은 원래 있던 조건이다. 결과 행 수가 드롭다운에서 고른 LIMIT과 같으면 "LIMIT만큼만 내려받는다"는 확인 창을 띄운다. 사유도 LIMIT 확인도 필요 없으면 클릭을 가로채지 않는다.

둘 다 필요하면 사유를 먼저 묻고 LIMIT 확인 창을 띄운다. 두 창이 겹치지 않는다. 다운로드 로그(`logAction`)는 실제로 내려받기가 시작될 때 남긴다. 창에서 취소한 클릭은 로그에 들어가지 않는다.

사유를 묻는 함수 `requestDownloadReason()`은 설정이 꺼져 있으면 빈 문자열로 바로 끝나는 Promise(나중에 값을 주는 비동기 객체)를 돌려준다. 그런데도 호출하는 쪽에서 `isDownloadReasonRequired()`를 한 번 더 확인한다. `await`는 이미 끝난 Promise라도 뒤의 코드를 한 박자 늦게 실행한다. 꺼진 상태에서는 `await`를 아예 거치지 않는다.

## 서버에서 거절하는 곳

설정을 읽는 곳은 함수 하나다.

```python
def is_download_reason_required() -> bool:
    return bool(current_app.config.get(DOWNLOAD_REASON_CONFIG_KEY, False))


def check_download_reason() -> str | None:
    reason = get_download_reason()
    if reason is None and is_download_reason_required():
        raise DownloadReasonRequiredError()
    return reason
```

차트 데이터 API, SQL Lab의 CSV 내보내기 두 개, 대시보드 Excel 내보내기가 `check_download_reason()`을 부른다. 설정이 꺼져 있으면 사유가 없어도 그냥 지나간다. 켜져 있고 사유가 없으면 400(잘못된 요청) 응답이다.

사유는 `download_reason`이라는 이름으로 URL의 쿼리스트링(`?` 뒤에 붙는 `이름=값`)이나 폼 본문에 실린다. `get_download_reason()`은 둘을 차례로 보고 공백이 아닌 첫 값을 고른다. 쿼리에 공백만 있고 폼에 제대로 된 사유가 있으면 폼의 값을 쓴다. 255자를 넘는 부분은 자르고, 입력 창에도 같은 제한을 뒀다.

## 예약 리포트의 URL은 바뀌지 않나

예약 리포트(Alerts & Reports, 정해진 시각에 차트를 보내 주는 기능)는 사람 대신 같은 내보내기 API를 부른다. 설정을 켠 환경에서 리포트가 400으로 막히지 않으려면 리포트도 사유를 보내야 한다. 그렇다고 URL에 늘 붙이면 꺼 둔 환경의 요청까지 달라진다. 리뷰어 rusackas가 이 지점을 짚었고, 설정이 켜졌을 때만 파라미터를 만들도록 했다.

```python
def _download_reason_params(self) -> dict[str, Any]:
    if not is_download_reason_required():
        return {}
    return {
        "download_reason": (
            f"Scheduled report: {self._report_schedule.name} "
            f"(id={self._report_schedule.id})"
        )
    }
```

이 함수의 결과를 URL 인자에 합치므로, 빈 dict가 돌아오면 URL은 전과 같다. 켜진 환경에서는 Action Log(Superset의 활동 기록)에 남은 사유 문자열만 봐도 리포트가 내려받은 것인지 알 수 있다.

## JSON은 묻지 않는다

차트 내보내기 함수 `exportChart`는 CSV와 XLSX뿐 아니라 JSON도 만든다. 서버가 사유를 요구하는 것은 표 형식인 CSV와 XLSX다. 프런트엔드가 JSON에도 창을 띄우면 서버가 요구하지 않는 입력을 사용자에게 시키게 된다. 그래서 두 조건이 모두 맞을 때만 묻는다.

```ts
if (
  isDownloadReasonRequired() &&
  DOWNLOAD_REASON_FORMATS.includes(resultFormat)  // ['csv', 'xlsx']
) {
  const reason = await requestDownloadReason();
  if (reason === null) {
    return; // 취소
  }
  downloadReason = reason;
}
```

## 꺼짐과 켜짐을 각각 테스트한다

| 테스트 | 확인하는 것 |
|---|---|
| `test_setting_off_missing_reason_passes` | 꺼져 있으면 사유 없이 통과 |
| `test_setting_on_missing_reason_raises_400` | 켜져 있고 사유가 없으면 400 |
| `test_export_csv_without_reason_when_setting_off` | SQL Lab CSV가 꺼진 상태에서 전처럼 동작 |
| `test_blank_query_value_falls_back_to_form_body` | 쿼리가 공백이면 폼 값 사용 |
| `json export is not gated and never prompts` | JSON은 창이 뜨지 않음 |
| `resolves with an empty reason and no dialog when the setting is off` | 꺼져 있으면 창 없음 |

[`UPDATING.md`](https://github.com/apache/superset/blob/master/UPDATING.md)(업그레이드할 때 읽는 변경 안내)에는 켰을 때 400을 돌려주게 되는 엔드포인트를 적었다. API를 직접 부르는 클라이언트는 설정을 켜기 전에 `download_reason`을 보내도록 고쳐야 한다. 같은 항목의 마지막 문장은 "Nothing changes while the setting is off."다.

SIP 투표가 통과한 뒤, 11월 코드 리뷰에서 나온 두 가지(`UPDATING.md`에 남은 기능 플래그 시절 표현, 범위 밖으로 바뀐 주석 하나)를 반영한 상태로 rusackas가 승인하고 머지했다. 변경은 파일 21개, 추가 973줄과 삭제 29줄이다.

## 스스로 묻고 답하기

### 브라우저는 설정이 켜진 것을 어떻게 아나

백엔드의 설정 가운데 프런트엔드에 넘기는 키 목록에 `REQUIRE_DOWNLOAD_REASON`을 추가했다. 페이지를 열 때 받는 초기 데이터에 값이 들어오고, `isDownloadReasonRequired()`가 그 값을 읽는다.

### 프런트엔드에서만 막으면 안 되나

창은 화면에서 누를 때만 뜬다. API를 직접 부르면 지나간다. 그래서 거절은 서버가 하고, 창은 사용자가 400을 만나지 않게 미리 묻는다. 예외는 Explore(차트를 만드는 화면)에서 서버 페이지네이션 없이 화면에 보이는 데이터를 CSV·XLSX로 받는 경우다. 브라우저가 파일을 바로 만들어 내보내기 API를 거치지 않으므로, 사유는 프런트엔드 이벤트 로그에 실어 보낸다.

## 참고 자료

- [apache/superset#44499](https://github.com/apache/superset/pull/44499)
- [SIP-230](https://github.com/apache/superset/issues/44512)
- [Superset UPDATING.md](https://github.com/apache/superset/blob/master/UPDATING.md)
- [MDN: Event.preventDefault()](https://developer.mozilla.org/en-US/docs/Web/API/Event/preventDefault)
- [MDN: await](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Operators/await)

## English summary

I added a download reason feature to Apache Superset: an optional setting asks for a reason before CSV or XLSX downloads and records it in the Action Log. It is off by default, so the old behavior stays when it is off. The SQL Lab download link still works like a normal link. The URL of a scheduled report does not change. JSON exports are never asked. When the setting is on, the server rejects a request with no reason, because a dialog alone cannot stop a direct API call.
