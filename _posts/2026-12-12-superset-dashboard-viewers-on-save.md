---
title: "Superset 대시보드를 편집 모드에서 저장하면 뷰어가 빠지던 문제"
date: 2026-12-12 05:30:00 +0900
categories: [BI & Serving, Superset]
tags: [open-source, superset, react, typescript, frontend, access-control]
description: "ENABLE_VIEWERS를 켠 Superset에서 대시보드 편집 모드의 속성 창으로 바꾼 뷰어가 저장 요청에 실리지 않았다. 값이 떨어진 세 곳을 모두 고쳤고, 값이 없을 때는 빈 배열 대신 키를 빼서 보낸다. 같은 버그를 고치던 기여자가 직접 테스트해 맞다고 확인했다."
image:
  path: /assets/img/posts/superset-dashboard-viewers-on-save/thumb.webp
  alt: "apache/superset PR #46239 화면"
---

기능 플래그 `ENABLE_VIEWERS`를 켠 Superset에서 대시보드를 편집 모드로 연다. 속성 창(Edit properties, 컴포넌트 `PropertiesModal`)에서 뷰어를 한 명 추가하고 Apply, 이어서 화면 위쪽 Save를 누른다. 저장 요청은 나간다. 그런데 새로고침한 뒤 속성 창을 다시 열면 방금 넣은 뷰어가 없다. 저장 요청 `PUT /api/v1/dashboard/<id>`의 본문을 열어 보면 `viewers` 키가 없다. 한편 같은 뷰어를 대시보드 목록에서 바꾸면(Edit > Access > Viewers > Save) 잘 저장된다. 같은 속성 창인데 어디서 열었느냐에 따라 결과가 갈렸다.

## 대시보드 뷰어는 무엇인가

뷰어는 2026년 7월 머지된 [apache/superset#38831](https://github.com/apache/superset/pull/38831)에서 들어왔다. 이 PR은 사용자, 그룹, 역할(Role)을 하나로 다루는 Subject 모델을 만들고 리소스 권한을 두 가지로 나눴다.

| 구분 | 하는 일 | 대시보드 쪽 테이블 |
|---|---|---|
| editors | 리소스를 수정한다. 예전 `owners`를 대신한다 | `dashboard_editors` |
| viewers | 대시보드와 차트를 볼 수 있다. `ENABLE_VIEWERS` 플래그로 켠다 | `dashboard_viewers` |

뷰어는 역할 단위로 대시보드 접근을 주던 예전 `DASHBOARD_RBAC`를 대신한다. 하위 호환을 위해, 뷰어가 한 명도 없는 대시보드는 예전처럼 데이터셋 권한으로 누가 보는지가 정해진다. 뷰어 목록이 비어 있느냐 아니냐에 따라 접근 모델 자체가 바뀌는 셈이다.

## 같은 속성 창이 왜 두 갈래로 움직이나

속성 창 컴포넌트 `PropertiesModal`은 `onlyApply` prop에 따라 동작이 다르다. 목록에서 열면 `onlyApply`가 꺼져 있고, 모달이 직접 PUT을 보낸다. 이 경로의 본문에는 뷰어가 원래 들어 있었다.

```tsx
    if (isFeatureEnabled(FeatureFlag.EnableViewers)) {
      moreOnSubmitProps.viewers = viewers;
      morePutProps.viewers = mapSubjectValuesToIds(viewers || []);
    }
```

편집 모드의 헤더는 같은 모달을 `onlyApply`로 띄운다. 이때 Apply는 서버에 아무것도 보내지 않는다. 바뀐 값을 `onSubmit`으로 헤더에 넘기고, 헤더는 그 값을 redux의 `dashboardInfo`에 넣은 뒤 저장 안 된 변경이 있다고 표시한다. 서버에 쓰는 일은 나중에 상단 Save가 한다. 모달이 넘기는 값에는 `viewers`가 있었다. 빠진 곳은 그 뒤였다.

## 뷰어가 떨어진 세 곳

Apply에서 PUT까지 값은 아래 순서로 지나가고, 고치기 전에는 세 단계 모두에서 `viewers`가 빠졌다.

| 위치 | 고치기 전 |
|---|---|
| `Header.handleOnPropertiesChange` | `updates.viewers`를 `dashboardInfoChanged`에 넘기지 않았다 |
| `Header.overwriteDashboard` | Save가 만드는 저장 데이터에 `viewers`가 없었다 |
| `saveDashboardRequest` | 덮어쓰기 PUT 본문을 필드마다 직접 적어 만드는데, 그 목록에 `viewers`가 없었다 |

어느 한 곳만 고치면 다음 단계에서 다시 떨어진다. 그래서 [apache/superset#46239](https://github.com/apache/superset/pull/46239)에서 세 곳을 모두 고쳤다. 헤더 쪽 변경은 이렇다. 위는 `handleOnPropertiesChange`, 아래는 `overwriteDashboard`다.

```tsx
        editors: updates.editors,
        ...(updates.viewers !== undefined && { viewers: updates.viewers }),

      editors: dashboardInfo.editors,
      ...(isFeatureEnabled(FeatureFlag.EnableViewers) && {
        viewers: dashboardInfo.viewers,
      }),
```

`overwriteDashboard`는 `useCallback`으로 감싸여 있어서 의존성 배열에도 `dashboardInfo.viewers`를 넣었다. 빠지면 Save가 예전 뷰어를 기억하는 콜백을 계속 쓴다. `DashboardInfo` 타입에는 `viewers?: Subject[]`를 선택 필드로 더했다.

## 빈 배열과 키가 없는 것은 다르다

`saveDashboardRequest`에서 `editors`는 `ensureIsArray(editors)`로 늘 배열을 만든다. 뷰어도 같은 줄을 복사하면 간단하다. 하지만 그러면 값이 없을 때(`undefined`) `[]`이 나간다. 빈 배열은 뷰어를 비우라는 뜻이고, 앞에서 본 대로 뷰어가 없는 대시보드는 접근 모델이 데이터셋 권한으로 돌아간다. 뷰어를 모르는 저장 경로가 접근 범위를 바꾸게 된다. 그래서 값이 있을 때만 키를 넣었다.

```ts
      // omit when not provided so the backend leaves viewers untouched
      ...(viewers != null && {
        viewers: ensureIsArray(viewers as JsonObject[]).map((o: JsonObject) =>
          hasId(o) ? o.id : o,
        ),
      }),
```

헤더는 플래그로 한 번 더 막는다. `ENABLE_VIEWERS`가 꺼져 있으면 `overwriteDashboard`가 `viewers` 키를 만들지 않으므로, 플래그를 끈 환경의 PUT 본문은 이 PR 전과 같다. 테스트도 이 경계에 맞췄다.

| 테스트 | 기대 |
|---|---|
| `viewers: [{ id: 3 }, { id: 4 }]`로 덮어쓰기 | 본문 `viewers`가 `[3, 4]` |
| `viewers: []`로 덮어쓰기 | 본문 `viewers`가 `[]` (뷰어 비우기) |
| `viewers` 없이 덮어쓰기 | 본문에 `viewers` 키 없음 |
| 헤더 Save, `ENABLE_VIEWERS` 켬과 끔 | 켜면 저장 데이터에 `viewers`가 있고, 끄면 키가 없음 |

## 같은 버그를 고치던 사람

PR은 2026년 11월 16일(UTC)에 올렸다. 사흘 뒤인 11월 19일, Madhu94가 같은 증상을 [#46371](https://github.com/apache/superset/issues/46371)로 올렸다. 재현 순서는 `ENABLE_VIEWERS`로 띄우고, 관리자로 테스트 사용자에게 뷰어 권한을 주고, 저장하는 것이었다.

![Madhu94가 올린 이슈 #46371의 재현 순서](/assets/img/posts/superset-dashboard-viewers-on-save/issue.webp)
_Madhu94가 올린 이슈 #46371_

Madhu94는 같은 날 이슈보다 먼저 같은 문제를 고치는 [#46367](https://github.com/apache/superset/pull/46367)(WIP)도 열어 두었다. 그러다 이 문제에 PR이 이미 있다는 댓글을 남기고 #46371과 #46367을 차례로 닫았다. 그리고 #46239를 직접 테스트해 보고 변경이 맞다는 댓글을 남겼다(11월 19일). 11월 29일에는 내가 villebro에게 리뷰를 부탁했다. #38831로 뷰어를 넣은 사람이라서다. 같은 댓글에서 Madhu94에게도 테스트해 줘서 고맙다고 적었다.

## 리뷰 봇이 짚은 사전 검사

`ConfirmDashboardDiff` 플래그가 켜져 있으면 저장 전에 사전 검사(precheck)가 돈다. 서버의 현재 대시보드를 GET으로 받아 바뀐 항목이 있으면 덮어쓸지 묻는다.

PR을 연 직후 CodeAnt 봇이 `dashboardState.ts`에 인라인 제안을 달았다. 덮어쓰기에는 `viewers`를 보내면서 사전 검사에는 넣지 않아, 그사이 다른 사람이 바꾼 뷰어를 조용히 덮어쓸 수 있다는 지적이었다.

12월 7일 rusackas가 그 스레드에 사전 검사는 `css`와 필터 범위만 비교한다고 답했고, 같은 날 승인했다. 그리고 PR은 12월 8일(UTC)에 sadpandajoe가 master에 머지했다.

## 묻고 답하기

### 뷰어를 모두 지우고 저장하면 어떻게 되나

모달이 빈 목록을 넘기므로 값은 `undefined`가 아니라 `[]`이고, PUT 본문에 `viewers: []`가 실려 뷰어가 비워진다. 키를 빼는 것과 빈 배열을 보내는 것을 나눈 이유가 이것이다.

### 그사이 다른 사람이 뷰어를 바꿨다면

덮어쓴다. 사전 검사는 editors, 제목, slug도 보지 않으므로, 화면이 들고 있던 viewers 목록이 그대로 들어간다. editors와 같은 기준이다.

## English summary

In Apache Superset with `ENABLE_VIEWERS` on, viewers changed in the dashboard properties modal in edit mode were lost on Save. The value was dropped in three places between Apply and the `PUT` request, and my pull request #46239 carries it through all three. Another contributor, Madhu94, was fixing the same bug, tested my change, and confirmed it. I send `viewers` only when the value exists, because an empty list clears the viewers, and a dashboard with no viewers falls back to dataset permissions.

## 참고 자료

- [apache/superset#46239 fix(dashboard): persist viewers when saving from edit mode](https://github.com/apache/superset/pull/46239)
- [apache/superset#38831 feat: introduce Subject model and entity editors/viewers](https://github.com/apache/superset/pull/38831)
- [apache/superset#46371 Cannot add viewers to a dashboard when ENABLE_VIEWERS is on.](https://github.com/apache/superset/issues/46371)
- [apache/superset#46367 Madhu94의 같은 버그 수정 PR (닫힘)](https://github.com/apache/superset/pull/46367)
