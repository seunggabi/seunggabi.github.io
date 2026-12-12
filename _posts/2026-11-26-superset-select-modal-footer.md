---
title: "Superset 모달에서 드롭다운이 Save 버튼을 덮던 문제"
date: 2026-11-26 05:40:00 +0900
categories: [BI & Serving, Superset]
tags: [open-source, superset, react, antd, frontend]
description: "Superset 모달에서 Roles 드롭다운이 Save 버튼을 덮던 원인과, 공통 Select가 열릴 때 팝업 방향을 정하도록 바꾼 과정(PR 46572, 머지). CI를 막은 master 린트 오류(PR 46582)도 함께 고쳤다."
image:
  path: /assets/img/posts/superset-select-modal-footer/thumb.webp
  alt: Superset Edit User 모달에서 Roles 드롭다운이 Save 버튼을 덮은 화면
---

Superset의 List Users에서 사용자를 편집하다가 생긴 일이다. Roles 멀티 셀렉트를 열고 역할 하나를 고르면, 드롭다운이 모달 아래쪽의 Cancel과 Save를 덮는다.

![수정 전: Roles 드롭다운이 모달 푸터를 덮는다](/assets/img/posts/superset-select-modal-footer/before-open.webp){: width="640" height="664" }

저장하려면 빈 곳을 한 번 눌러 드롭다운을 닫고 Save를 다시 눌러야 했다. Esc도 드롭다운을 닫지만, 한 번 더 누르면 모달 전체가 닫히고 고친 내용이 사라진다.

## 화면 안에 있으니 뒤집지 않는다

antd(Superset이 쓰는 React UI 컴포넌트 라이브러리) Select는 팝업이 뷰포트(브라우저 창에서 지금 보이는 영역) 아래로 넘칠 때만 위로 뒤집는다.

드롭다운 팝업은 셀렉트 바로 옆이 아니라 다른 DOM 노드 밑에 그려진다. 이것을 포털(컴포넌트를 DOM 트리의 다른 위치에 그리는 React 기능)이라고 한다. 모달 안에서는 팝업이 `.ant-modal-container`로 포털된다. 그런데 이 컨테이너에는 모달 푸터도 들어 있다.

그래서 팝업과 푸터 버튼이 같은 상자 안에서 겹친다. 아래로 열린 팝업이 푸터 버튼을 덮어도 뷰포트 안에만 있으면, antd는 뒤집을 이유가 없다.

이 포털 구조는 [#45604](https://github.com/apache/superset/pull/45604)가 일부러 유지했고 `antdDomContract.test.tsx`가 검사한다. 그래서 포털 위치는 그대로 두고 방향만 바꾸기로 했다.

Superset의 셀렉트는 대부분 공통 `Select`와 `AsyncSelect`를 거친다. 사용자 편집 모달 하나가 아니라 모달 안의 셀렉트는 모두 같은 문제를 겪을 수 있다. 그래서 고치는 위치도 공통 컴포넌트로 잡았다.

## 푸터까지 남은 거리로 방향을 정한다

[#46572](https://github.com/apache/superset/pull/46572)는 팝업을 열 때 트리거(눌러서 팝업을 여는 셀렉트 입력칸) 아래에서 푸터 위까지의 공간을 잰다.

`getBoundingClientRect()`는 요소가 화면에서 차지하는 위치를 픽셀로 돌려준다. `top`은 위 끝, `bottom`은 아래 끝의 y 좌표다. 이걸로 아래 공간(푸터 위 끝 - 트리거 아래 끝)과 위 공간(트리거 위 끝 - 모달 위 끝)을 구한다.

```tsx
const triggerRect = trigger.getBoundingClientRect();
const spaceBelow = footer.getBoundingClientRect().top - triggerRect.bottom;
const spaceAbove = triggerRect.top - modal.getBoundingClientRect().top;
if (spaceBelow >= estimatePopupHeight(rowCount)) return undefined;
if (spaceAbove <= spaceBelow) return undefined;
return direction === 'rtl' ? 'topRight' : 'topLeft';
```

함수가 돌려주는 값은 antd의 `placement`(팝업을 트리거의 어느 쪽에 붙일지)다. `undefined`면 antd 기본 배치를 쓴다는 뜻이다.

아래 공간이 예상 팝업 높이보다 작고 위쪽이 더 넓을 때만 위로 연다. 예를 들어 아래 공간이 150px, 예상 높이가 300px, 위 공간이 350px이면 위로 연다. 아래가 300px 이상이면 그냥 아래로 연다.

위로 열 때 왼쪽 끝을 맞출지 오른쪽 끝을 맞출지도 정한다. 보통은 `topLeft`다. RTL(아랍어처럼 오른쪽에서 왼쪽으로 쓰는 화면 방향)이면 `topRight`다.

팝업은 모달 컨테이너 안에 그려지니, 위쪽 공간도 뷰포트가 아니라 모달 위 끝까지만 잰다. 뷰포트 위쪽이 넉넉해도 트리거가 모달 위 끝에 붙어 있으면 기본 배치를 그대로 둔다. 이 경우도 테스트로 넣었다. 모달 밖에 있거나 푸터가 없으면 `undefined`를 돌려 antd 기본 배치를 그대로 쓴다.

팝업이 그려지기 전에 정해야 하니 높이는 추정한다. 옵션 수에 한 줄 높이를 곱하되 목록 최대 높이에서 자르고, 여백과 푸터 줄을 더하는 식이다.

| 항목 | 값 |
|---|---|
| 옵션 한 줄 | 32px |
| 목록 최대 높이 | 256px (antd 기본 `listHeight`) |
| 목록 여백과 푸터 줄 | 48px |
| 그룹 옵션 | 헤더 1줄 + 하위 옵션 수 |
| 도움말 문구 | 1줄 |

표대로 어림하면, 옵션이 3개면 32 × 3 = 96px에 48px를 더해 144px쯤이다. 옵션이 20개면 640px지만 최대 256px에서 잘려 256 + 48 = 304px쯤이 된다.

`AsyncSelect`는 열고 나서야 옵션을 불러온다. 옵션이 아직 없으면 `pageSize`(한 번에 불러오는 옵션 수)만큼 있다고 보고 계산한다. 그래서 처음 열 때부터 방향이 맞는다.

방향은 열 때 한 번만 정한다. 열려 있는 동안 다시 재면 옵션을 고를 때마다 목록이 위아래로 튈 수 있다.

![수정 후: 드롭다운이 위로 열리고 Save가 보인다](/assets/img/posts/superset-select-modal-footer/after-open.webp){: width="660" height="550" }
_머지한 코드를 Storybook(컴포넌트를 따로 띄워 보는 개발 도구)에 띄운 화면_

## Done은 따로 떼어 냈다

멀티 셀렉트는 하나를 고를 때마다 팝업이 열린 채로 남는다. 여러 개를 고르라는 뜻이니 맞는 동작이다. 처음 올린 PR에는 Select all, Clear 옆에 팝업을 닫는 Done도 함께 넣었다.

이 버튼은 화면을 많이 바꾼다. 모달 밖의 필터를 포함해 모든 멀티 셀렉트 팝업에 Done이 생긴다. 리뷰어도 이 점을 짚었다. 보고된 겹침은 방향 변경만으로 해결되니 Done은 나누자는 의견이었고, 그대로 따랐다. [#46572](https://github.com/apache/superset/pull/46572)에는 방향 결정만 남겼고, 이 PR은 2026년 12월 1일(한국 시간)에 머지됐다. Done은 [#46717](https://github.com/apache/superset/pull/46717)로 옮겼다.

Done만 넣어서는 닫히지 않는다. Done 버튼은 팝업 안에 있다. 버튼을 누르면 팝업 안에서 mousedown(마우스 버튼을 누르는 순간의 이벤트)이 일어나고, antd는 이때 팝업을 다시 연다. 그래서 [#46717](https://github.com/apache/superset/pull/46717)은 열림 여부를 antd에 맡기지 않고 컴포넌트가 직접 쥔다. 코드로는 `open={isDropdownVisible}`이다. 호출하는 쪽이 `open`을 직접 넘기면 뒤에 오는 `{...props}`가 덮어써서 그 값이 이긴다.

상태를 직접 쥐면 빈틈이 하나 생긴다. 열린 채로 셀렉트가 disabled가 되면 antd가 닫힘을 알려 주지 않는다. 그래서 disabled가 켜지는 순간 직접 닫는다. disabled는 `disabled` prop 말고 antd context(상위 컴포넌트가 내려 주는 설정)로도 켜진다. `ConfigProvider componentDisabled`나 `Form disabled`가 그렇다. 이 값은 공개 API인 `ConfigProvider.useConfig()`로 읽는다.

푸터 버튼 간격도 함께 고쳤다. 원래 스타일은 첫 버튼(`:first-of-type`)과 마지막 버튼(`:last-of-type`)에 padding을 따로 줬다. 버튼이 정확히 두 개라고 가정한 것이다. 버튼이 하나이거나 셋이 되면 간격이 어긋난다. 그래서 모든 버튼에 같은 padding을 주고, 버튼 사이 간격은 `gap`에 맡겼다.

![Done을 누르면 드롭다운이 닫히고 선택은 남는다](/assets/img/posts/superset-select-modal-footer/after-done.webp){: width="640" height="664" }
_처음 PR에서 Done을 누른 화면. Done은 지금 [#46717](https://github.com/apache/superset/pull/46717)에 있다_

## Esc와 바깥 클릭으로도 닫힌다

[#46717](https://github.com/apache/superset/pull/46717) 리뷰에서는 Esc나 바깥 클릭이 이미 있는데 버튼이 필요한지 묻는 의견이 나왔다. Storybook에 모달과 멀티 셀렉트를 만들고, Done이 없는 master에서 Edge로 확인했다.

| 동작 | 드롭다운 | 모달 |
|---|---|---|
| Esc 한 번 | 닫힘 | 유지 |
| Esc 두 번 | 닫힘 | 닫힘 |
| 모달 안 빈 곳 클릭 | 닫힘 | 유지 |
| 모달 바깥 클릭 | - | 닫힘 |

[#46717](https://github.com/apache/superset/pull/46717) 브랜치에서도 결과는 같았다. 닫는 방법은 이미 있다. 다만 Esc를 한 번 더 누르거나 모달 바깥을 누르면 저장하지 않은 채 모달이 닫힌다. Done은 이 동작을 바꾸지 않고, 화면에 보이는 닫기 버튼을 하나 더할 뿐이다. 리뷰를 거쳐 Done은 모달 안의 멀티 셀렉트에만 붙이기로 했다. 모달 밖에서는 Esc와 바깥 클릭으로 충분하니 화면이 그대로다. [#46717](https://github.com/apache/superset/pull/46717)은 2026년 12월 12일(한국 시간)에 머지됐다.

Done은 마우스용이다. Tab을 누르면 포커스가 Done에 닿기 전에 팝업이 닫히는데, 기존 Select all, Clear도 같다.

## jsdom으로 확인할 수 있는 것

프런트엔드 테스트는 jsdom(Node에서 브라우저 DOM을 흉내 내는 라이브러리)에서 돈다. jsdom은 레이아웃을 계산하지 않아서 `getBoundingClientRect()`가 모두 0을 돌려준다. 게다가 antd가 팝업 위치를 다시 맞춘다. 그래서 컴포넌트를 그려 놓고 팝업이 어디 떴는지 보는 테스트는 의미가 없다.

대신 방향 판단은 헬퍼 함수 단위로 테스트했다. [#46572](https://github.com/apache/superset/pull/46572) 리뷰에서는 컴포넌트에서 `placement`를 지워도 테스트가 모두 통과한다는 점이 나왔다. 그래서 팝업을 열 때 `getPopupPlacement`가 불리는지 spy(함수 호출을 기록하는 테스트 도구)로 확인하는 테스트를 더했다. 이 테스트는 호출 여부만 본다. 계산한 값이 antd에 전달되는지는 보지 못한다.

[#46717](https://github.com/apache/superset/pull/46717)의 `popupFooter.test.tsx`는 Select와 AsyncSelect 각각에서 이런 것을 본다.

- Done이 팝업을 닫고 선택을 유지하는지
- 모달 밖 멀티 셀렉트와 단일 선택에는 Done이 없는지
- 닫은 뒤 클릭이나 입력으로 다시 열리는지
- prop이나 antd context로 disabled가 되면 닫히고, 다시 켜도 닫혀 있는지

[#46572](https://github.com/apache/superset/pull/46572)의 실제 배치는 사용자 편집 모달과 비슷한 구성을 Storybook에 만들어 1280×900 브라우저에서 확인했다.

## CI를 막은 건 master였다

PR의 `lint-frontend`가 실패했다. 로그의 에러는 내 변경과 상관없는 파일에서 나왔다.

```text
x import(no-named-as-default): Module "redux-mock-store" has named export "configureStore"
Found 2292 warnings and 1 error.
```

이 린트 규칙은 default export(모듈이 이름 없이 내보내는 대표 값)를 가져오면서, 같은 모듈의 named export(이름을 붙여 내보낸 값)와 같은 이름을 붙이면 막는다. 둘을 헷갈리기 쉬워서다.

두 PR이 엇갈린 결과였다.

- [#46317](https://github.com/apache/superset/pull/46317)이 `import/no-named-as-default`를 에러로 올렸다.
- [#45824](https://github.com/apache/superset/pull/45824)가 `redux-mock-store`의 default export를 `configureStore`라는 이름으로 가져오는 테스트를 추가했다. 그 이름은 같은 모듈의 named export이기도 하다.

두 PR 모두 각자의 CI는 통과했다. 각자는 상대 변경이 없는 상태에서 검사받았다. 둘이 master에서 만나자 에러가 됐다.

[#46582](https://github.com/apache/superset/pull/46582)는 import 이름을 `createMockStore`로 바꾼다. 같은 폴더의 `UsersList.test.tsx`를 비롯해 저장소의 다른 테스트 대부분이 쓰는 이름이다. 두 줄짜리 변경이고 동작은 그대로다. 11월 26일에 승인을 받아 머지됐다.

## English summary

In Superset's user edit modal, the Roles multi-select dropdown covered the Cancel and Save buttons. Inside a modal, the popup renders in the modal container, which also holds the footer. The popup stays inside the viewport, so antd never flips it. My PR [#46572](https://github.com/apache/superset/pull/46572) measures the space between the select and the footer when the popup opens. If the popup does not fit below and there is more room above, it opens upward. I measure the direction only once per open, so the list does not jump while someone picks options. The PR is merged. At first it also added a Done button to multi-select popups. A reviewer suggested a split, so Done moved to [#46717](https://github.com/apache/superset/pull/46717). After review it shows only inside modals, and it is now merged. A lint error on master blocked CI, so I fixed it in [#46582](https://github.com/apache/superset/pull/46582), which is now merged.
