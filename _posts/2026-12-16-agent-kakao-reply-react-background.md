---
title: "macOS 카카오톡에서 화면을 뺏지 않고 답장과 공감 보내기"
date: 2026-12-16 06:40:00 +0900
categories: [AI & Tooling, Automation]
tags: [open-source, ai-agents, kakaotalk, macos, python, automation]
description: "agent-kakao의 macOS 답장과 공감이 대상 메시지를 고르고 누르는 방식, 그리고 작업 중인 창을 뺏지 않는 --background-only를 정리했다."
mermaid: true
image:
  path: /assets/img/posts/agent-kakao-reply-react-background/thumb.webp
  alt: agent-kakao v1.5.0 릴리스 노트
---

[agent-kakao](https://github.com/seunggabi/agent-kakao)는 인용 답장을 읽을 수는 있었지만 보낼 수는 없었다. 공감 명령도 없었다. 그래서 외부 사용자가 [두 기능을 제안하는 이슈](https://github.com/seunggabi/agent-kakao/issues/71)를 올렸다. 도구 자체는 [첫 글](/posts/agent-kakao/)에서, Windows 쪽 답장과 공감은 [Windows 글](/posts/agent-kakao-windows-reply-react/)에서 다뤘다. 여기서는 macOS와, 작업 중인 창을 건드리지 않는 옵션을 적는다.

```bash
agent-kakao reply family "응, 7시에 보자" --to-text "저녁 몇 시에 볼까?"
agent-kakao react family --to-text "저녁 몇 시에 볼까?" --type check
agent-kakao react family --to-text "저녁 몇 시에 볼까?" --remove
```

![agent-kakao v1.5.0 릴리스 노트](/assets/img/posts/agent-kakao-reply-react-background/release.webp)

## 어느 메시지에 답하는지 어떻게 정하나

터미널에서는 말풍선을 손으로 가리킬 수 없다. 그래서 글 내용으로 찾는다. `--to-text`는 필수이고, 메시지 전체 글이나 한 메시지에만 있는 일부 글을 준다. `--sender`, `--date`, `--time`은 범위를 좁힐 때 쓴다. 날짜나 정확한 시각이 없는 메시지가 있어서 이 셋은 선택으로 두었다.

```mermaid
flowchart LR
    E["허용 목록과 전송 스위치 확인"] --> A["--to-text로 불러온 메시지 검색"]
    A --> B{"몇 개가 맞나"}
    B -->|"0개"| C["message_not_found"]
    B -->|"2개 이상"| D["candidates 반환, 아무것도 안 함"]
    B -->|"1개"| F["답장 또는 공감"]
```

여러 개가 맞으면 가장 최근 것을 고르지 않는다. 후보를 돌려주고 호출한 쪽이 좁힌다. 한 번 보낸 답장은 agent-kakao가 고치거나 지우지 않는다. 답장은 `send`의 길이 제한, 중복 검사, 전송 한도를 그대로 지난다. 공감은 글을 남기지 않지만 분당 전송 수에는 한 건으로 센다.

## macOS에서는 어떻게 누르나

Mac 카카오톡은 메시지 메뉴가 접근성 API로 보인다. 답장은 메뉴의 `답장`을 누르고, 입력창 위 미리보기가 대상 메시지를 가리키는 동안에만 `전송`을 누른다. 전송 전에 하나라도 다르면 답장 모드를 닫는다.

공감은 메뉴의 `리액션`이 여는 선택 창에서 종류를 고른다. 종류는 `heart`, `like`, `check`, `smile`, `wow`, `sad` 여섯 가지다. 대상 메시지 셀에 붙은 선택 창만 누른다. 다른 메시지의 창이 함께 열려 있을 수 있기 때문이다.

빼기는 사정이 다르다. 이미 달린 공감 칩은 화면에 그려져 있을 뿐 접근성 트리에 없다. 그래서 `--remove`만 검사를 거친 실제 마우스 클릭을 한 번 쓴다. 공감이 한 종류이고 누른 사람이 나뿐일 때만 뺀다.

## 작업 중인 창을 뺏지 않을 수 있나

macOS의 답장과 공감 달기는 마우스를 쓰지 않지만, 메시지 메뉴가 열리지 않으면 카카오톡을 잠깐 앞으로 올려 다시 시도한다. 다른 앱에서 일하던 화면이 그 순간 바뀐다. [v1.6.0](https://github.com/seunggabi/agent-kakao/releases/tag/v1.6.0)의 `--background-only`는 그 재시도를 하지 않는다.

```bash
agent-kakao send club "토요일에 만나요" --background-only
agent-kakao reply club "네, 좋아요" --to-text "세 시 어때요?" --background-only
```

이 기능도 외부 기여자의 제안과 커밋에서 시작했다. 리뷰 수정을 얹어 [PR #89](https://github.com/seunggabi/agent-kakao/pull/89)로 합쳤다. `send`, `reply`, `react --type`에 붙일 수 있고 릴리스된 것은 macOS용이다.

조건은 좁다. 이미 열려 있는 허용 방 창 하나에서만 동작한다. 방이 닫혀 있거나, 제목이 같은 창이 둘이거나, 화면이 잠겼거나, 카카오톡이 이미 맨 앞이면 멈춘다. 승인 창이 필요한 방도 거부한다. `--remove`는 실제 클릭이 필요해서 함께 쓸 수 없고, MCP 호출에서도 받지 않는다. 창 제목을 확인하느라 화면 기록 권한이 필요하다.

다른 Space의 창은 접근성 창 목록에 안 보일 수 있다. 이때는 카카오톡 안의 **창** 메뉴에서 그 방을 선택하고, 끝나면 이전 창으로 되돌린다. 그사이 사용자가 다른 창을 골랐다면 되돌리지 않는다. 되돌리지 못하면 결과에 `background_restore_failed`가 붙는다. 전송은 이미 끝났으니, 호출한 쪽이 실패로 알고 다시 보내지 않도록 따로 표시한 것이다.

## Windows의 background-only는 아직 릴리스 전이다

이 글을 쓰는 시점에는 [PR #93](https://github.com/seunggabi/agent-kakao/pull/93)이 열려 있고 릴리스에 없다. 지금 Windows에서 옵션을 주면 `background_unsupported`로 끝난다.

PR에 적은 조사 결과는 이렇다. `WM_SETTEXT`로 글을 넣으면 Enter를 보내도 전송되지 않고 줄만 바뀐다. `EM_REPLACESEL`로 넣으면 전송된다. 가려진 창은 `PrintWindow`로 읽을 수 있다. 다만 메시지 메뉴는 실제 마우스 커서 자리에 뜬다. 앞으로 가져오지 않아도 화면에는 잠깐 보인다는 뜻이다.

## 전송 안전장치를 두고

### 공감도 왜 전송 스위치를 켜야 하나

방에 글은 남지 않지만 상대에게 보이는 행동이다. 그래서 `send`와 같은 방별 스위치와 승인 창 뒤에 두었고, strict 안전 모드에서는 거부한다.

### --background-only가 실패하면 앞으로 올려서라도 보내나

아니다. 옵션을 준 호출은 조건이 맞지 않으면 그대로 멈춘다.

## 참고 자료

- [agent-kakao 저장소](https://github.com/seunggabi/agent-kakao)와 [백엔드 문서](https://github.com/seunggabi/agent-kakao/blob/main/docs/BACKEND.md)
- [macOS 답장과 공감 PR #77](https://github.com/seunggabi/agent-kakao/pull/77)
- [선택 창을 대상 셀에서 찾는 PR #90](https://github.com/seunggabi/agent-kakao/pull/90), [background-only PR #89](https://github.com/seunggabi/agent-kakao/pull/89)

## English summary

I added quote replies and reactions to agent-kakao on macOS. A command names the target message by its text. If two messages match, nothing happens and the caller gets the list. The tool presses menu items through the Accessibility API. The `--background-only` option never raises KakaoTalk to the front, so it stops when a send would need that. The Windows version of this option is still an open pull request.
