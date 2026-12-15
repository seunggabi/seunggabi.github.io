---
title: "접근성 트리가 없는 카카오톡 Windows 앱에서 답장과 공감 누르기"
date: 2026-12-16 06:00:00 +0900
categories: [AI & Tooling, Automation]
tags: [open-source, kakaotalk, windows, ocr, automation, python, ai-agents]
mermaid: true
description: "agent-kakao v1.5.0에서 Windows 카카오톡에 인용 답장과 공감을 넣었다. 메시지 목록이 화면에 직접 그려져 있어서 말풍선 색, 우클릭 후 복사, 4배 확대 OCR, 입력창 위치로 상태를 읽었다."
image:
  path: /assets/img/posts/agent-kakao-windows-reply-react/thumb.webp
  alt: "seunggabi/agent-kakao PR #80 화면"
---

[agent-kakao](https://github.com/seunggabi/agent-kakao)의 `reply`(인용 답장)와 `react`(공감)는 macOS에만 있었다. 같은 명령을 Windows에서 치면 이렇게 끝났다.

```text
reply_unsupported
react_unsupported
```

명령 모양은 이미 정해져 있었다. 대상 메시지를 고르고, 후보가 여럿이면 멈추고, 허용 목록과 전송 스위치를 확인하는 Bridge 쪽은 OS와 상관없이 돌아간다. 비어 있던 건 Windows 백엔드의 `reply_text`, `react` 두 메서드였다. 12월 13일 오전에 [이슈 #79](https://github.com/seunggabi/agent-kakao/issues/79)로 적고, 다음 날 새벽 [PR #80](https://github.com/seunggabi/agent-kakao/pull/80)을 머지해 v1.5.0으로 냈다.

```text
reply <방> "확인했습니다" --to-text "<원문>" [--sender] [--date] [--time] [--dry-run]
react <방> --to-text "<원문>" --type check
react <방> --to-text "<원문>" --remove
```

## 왜 Windows는 바로 안 됐나

macOS 카카오톡은 메시지와 메뉴 항목이 접근성 트리에 나온다. 접근성 트리는 앱이 화면 요소를 이름과 역할로 다른 프로그램에 알려 주는 구조다. Windows 카카오톡의 메시지 목록은 앱이 픽셀로 직접 그린다(owner-drawn). Win32로도, UI Automation으로도 메시지 글자나 행이 보이지 않는다.

우클릭 메뉴도 마찬가지다. `EVA_Menu`라는 최상위 창이 뜨는데, 크기만 있고 항목은 없다. [첫 글](/posts/agent-kakao/)에서는 채팅 목록 메뉴를 항목 묶음 개수로 구분했다. 말풍선 메뉴는 방 종류마다 항목 구성이 다르다.

| 방, 메시지 | 메뉴에 있는 것 |
|---|---|
| 나와의 채팅, 내 메시지 | 답장, 공유, ChatGPT, 공지, 복사, 수정, 삭제 ... 리액션 없음 |
| 오픈채팅, 다른 사람 메시지 | 댓글, 리액션, 공유, 나에게, ChatGPT, 공지, 복사 ... 답장 대신 댓글 |

오픈채팅에서는 답장이 있던 첫 자리에 댓글이 있다. 그래서 위치가 아니라 글자로 항목을 찾았다.

## 대상 메시지는 어떻게 가리키나

말풍선은 색으로 찾았다. 내 말풍선은 카카오 노란색 `(254, 229, 0)`, 다른 사람 말풍선은 흰색이다. `ui.bubbles`는 목록 캡처를 아래에서 위로 훑어 같은 색이 이어지는 덩어리를 말풍선 하나로 묶는다.

색만으로는 어떤 메시지인지 모른다. 기기에서 확인해 보니 말풍선 옆을 우클릭하면 그 메시지가 선택됐다. Escape로 메뉴를 닫고 목록에 `Ctrl+C`를 보내면 그 메시지 글자만 복사된다. 왼쪽 클릭으로는 아무것도 선택되지 않았다. 그래서 말풍선마다 우클릭, Escape, `Ctrl+C`로 글자를 읽어 대상과 비교했다.

| 규칙 | 이유 |
|---|---|
| 클릭은 말풍선 옆, 시간이 그려지는 자리 | 말풍선 안의 링크나 사진을 누르지 않는다 |
| 높이 100px 미만 메뉴는 무시 | 행 밖을 누르면 `전체 선택` 하나짜리 메뉴가 뜨고, 그때 복사하면 예전 선택이 나온다 |
| End에서 시작해 PageUp으로 최대 6쪽 | 대상이 화면 위에 있어도 찾되, 끝없이 올라가지 않는다 |
| 대상 글자는 불러온 채팅 전체에서 한 번만 | 복사한 행에는 보낸 사람이 없어 같은 글자를 구분할 수 없다 |

마지막 규칙 때문에 쓸 수 있는 경우가 줄어든다. 같은 글자가 두 번 있으면 `--sender`, `--date`로 후보를 좁혀도 `bubble_mismatch`로 멈춘다. 복사한 행에는 글자만 있어서, 화면의 어느 말풍선이 몇 번째인지 맞춰 볼 수 없기 때문이다. 찾은 뒤에는 채팅을 한 번 더 읽고, 새로 캡처한 화면에서 같은 자리에 같은 말풍선이 있는지 다시 본다.

## 메뉴에서 '답장'은 어떻게 찾나

메뉴를 연 뒤 메뉴 창만 4배로 캡처해 Windows OCR(`Windows.Media.Ocr`)에 넣는다. 기기에서 답장 바의 인용문을 읽어 보니 1~3배에서는 틀렸고 4배에서 맞았다. 메뉴도 같은 4배로 읽는다.

답장은 `답장`이 든 줄을 찾는다. 리액션은 OCR이 `리`를 자주 틀리게 읽어서 `액션`으로만 찾는다. 맞는 줄이 정확히 하나일 때만 그 줄의 y좌표를 쓰고, 없거나 둘 이상이면 누르지 않고, 메뉴를 닫은 뒤 `reply_unavailable`이나 `react_unavailable`로 끝난다.

메뉴를 열기 전과 글자를 읽은 뒤, 목록 픽셀이 대상을 찾았을 때와 같은지 비교한다. 메뉴가 열린 사이 목록이 움직였으면 메뉴를 닫고 `bubble_mismatch`를 낸다. 클릭 직전에 메뉴가 아직 떠 있는지도 본다. 메뉴가 닫힌 뒤 누르면 클릭이 목록의 링크나 사진에 떨어진다.

## 답장 모드에 들어갔는지는 무엇으로 아나

답장을 누르면 입력창 위에 `나에게 답장`과 인용문, X가 있는 바가 생긴다. 이 바도 그려진 것이라 접근성으로는 읽을 수 없다. 대상은 메뉴를 열기 전에 이미 고정했으니, 여기서는 답장 모드가 열렸는지만 보면 된다. 두 가지가 바뀌었다.

- 입력창 왼쪽 끝이 목록 왼쪽 끝에서 14px 떨어져 있던 것이 34px로 밀린다. 글을 입력했든 안 했든 같다.
- 빈 입력창의 안내 문구가 `답장 메시지 입력`으로 바뀐다.

```python
def _replying(self, hwnd):
    return self._rect(self._child(hwnd, EDIT_CLASS)).left - self._rect(self._child(hwnd, LIST_CLASS)).left >= 25
```

위치로 판단하니 사람이 답장 바를 열어 두고 글을 쓰던 중이어도 알아챈다. 그때 `reply`와 `react`는 아무것도 누르지 않고 `input_not_empty`로 끝난다. 사람이 쓰던 답장을 덮어쓰지 않기 위해서다.

```mermaid
flowchart TD
    A["입력창 비어 있고 답장 바 없음?"] -->|아니오| X1["input_not_empty"]
    A -->|예| B["말풍선 색으로 찾고 우클릭, Esc, Ctrl+C로 대조"]
    B -->|없음| X2["bubble_not_found"]
    B --> C["같은 자리 우클릭, 4배 OCR로 '답장' 줄 찾기"]
    C -->|없음 또는 목록 이동| X3["메뉴 닫고 멈춤"]
    C --> D["입력창 34px 이동 + '답장 메시지 입력' 확인"]
    D -->|안 바뀜| X4["reply_unverified"]
    D --> E["붙여넣고 입력창 = 보낼 글?"]
    E -->|다름| X5["답장 모드 나가고 입력창 비움"]
    E -->|같음| F["Enter"]
```

Escape는 조심해서 쓴다. 답장 모드에서 Escape를 누르면 바만 닫히는데, 아무것도 열려 있지 않을 때 누르면 채팅창 자체가 닫혔다. 그래서 실패 정리는 답장 모드가 보이는 동안에만 Escape를 누른다. 다른 팝업이 첫 번째 Escape를 받아 갈 수 있어서 두 번까지 누르고, 그 이상은 누르지 않는다.

## 공감은 어디서 누르고 어디서 확인하나

리액션을 누르면 채팅창에 딸린 `EVA_Window` 창이 따로 뜬다. 검색용 `Edit` 하나와 이모지 격자가 있다. 툴팁이 없고 검색 결과에 이모티콘이 섞여서, 종류는 이름이 아니라 열 위치로 골랐다. `기본` 줄은 하트, 엄지, 체크, 웃음, 놀람, 슬픔 순이고 macOS와 같다.

그 줄은 색으로 찾는다. 첫 칸은 빨강, 둘째는 노랑, 셋째는 파랑, 나머지 셋은 노랑인 가로줄이다. 한 번 쓴 적이 있으면 위에 `최근 사용` 줄이 생겨서, 맞는 줄 중 가장 아래 묶음을 쓴다.

공감이 달리면 메시지 아래에 종류별 알약 모양 버튼이 생기고 그 옆에 버튼 두 개가 더 붙는데, 마지막 버튼이 '공감한 사람' 창을 연다. 사람마다 한 줄이고, 내 줄에는 아바타 옆에 어두운 `나` 배지가 있다. `ui.who_reacted`는 정해진 x 구간에서 배지 색 `(92, 82, 74)`에 가까운 픽셀이 60개 이상인지 센다. 배지는 채워진 원이라 픽셀이 많고, 이름 글자의 가장자리는 몇 개뿐이다. 공감을 누른 뒤 이 배지가 보여야 `verified: true`다.

`--remove`는 더 좁다. 내 공감 알약을 누르면 지워지지만, 남의 알약을 누르면 오히려 공감이 추가된다. 그래서 알약이 한 종류이고 목록에 나 한 사람만 있을 때만 누른다. 그 밖에는 `react_remove_unavailable`로 끝내고 카카오톡에서 직접 지우게 했다. 누르고 난 뒤 확인에서 오류가 나도 예외를 올리지 않고 `verified: false`를 낸다. 재시도하면 공감이 다시 켜지기 때문이다.

## 보낸 답장을 고치려 하면

`edit`와 `unsend`는 맨 아래 내 말풍선을 다룬다. 보낸 답장은 수정도 삭제도 하지 않는다는 규칙이 macOS에는 이미 있었다(`bubble_is_reply`). Windows에서는 답장 말풍선을 픽셀로 알아봤다. 인용문 아래에 말풍선보다 한 단계 어두운 노란 선이 가로로 그어져 있다. `ui.has_divider`는 말풍선 폭의 80% 이상이 그 색인 줄이 있으면 답장으로 본다. 긴 메시지의 미리보기에도 같은 선이 있어서 거기서도 거절되는데, 거절 쪽으로만 틀리니 그대로 두었다.

## 어디서 돌려 봤나

Windows 11 Pro 10.0.26300, 카카오톡 26.10.0.5364, 100% 배율, 기본 테마에서 돌렸다. 답장은 나와의 채팅에서 보냈다. 나와의 채팅 메뉴에는 리액션이 없어서, 공감은 22명이 있는 오픈채팅에서 다른 사람 메시지 하나에 달았다가 지웠다.

| 명령 | 방 | 결과 |
|---|---|---|
| `reply` | 나와의 채팅 | `sent: true, verified: true` |
| 답장 바를 손으로 열어 둔 채 `reply` | 나와의 채팅 | `input_not_empty`, 전송 없음 |
| `react --type like` | 오픈채팅 | `reacted: true, verified: true` |
| `react --remove` | 오픈채팅 | `removed: true, verified: true` |
| 답장인 말풍선에 `edit_last` | 나와의 채팅 | `bubble_is_reply`, 클릭 없음 |

공감은 방에 글을 쓰지 않지만 전송과 같은 스위치를 요구하고, 분당 전송 수에 한 건으로 센다. 허용 목록에 없는 방은 두 명령 모두 `room_not_allowed`로 막힌다.

픽셀 위치는 100% 배율, 기본 테마 기준이다. 다른 배율에서는 확인 단계가 실패하고, 확인이 실패하면 누르지 않게 했다. 기기에서는 공감 중 `like`만 눌렀고, 나머지 다섯 종류는 macOS와 같은 열 순서를 따른다. PageUp으로 위쪽을 찾는 경로는 테스트로, 여러 사람이 공감했을 때의 `--remove` 거절은 합성 이미지 테스트로 검증했다. 위 표는 리뷰를 반영한 마지막 커밋 전에 돌렸고, 그 커밋에서 더한 확인(찾은 뒤 채팅 다시 읽기, 클릭 직전 메뉴 확인, 공감 후 오류 처리)은 테스트로 확인했다.

## 참고 자료

- [seunggabi/agent-kakao#79](https://github.com/seunggabi/agent-kakao/issues/79), [#80](https://github.com/seunggabi/agent-kakao/pull/80), [v1.5.0 릴리스](https://github.com/seunggabi/agent-kakao/releases/tag/v1.5.0)
- [docs/BACKEND.md "Windows: reply and react"](https://github.com/seunggabi/agent-kakao/blob/v1.5.0/docs/BACKEND.md)
- [agent_kakao/backends/windows.py](https://github.com/seunggabi/agent-kakao/blob/v1.5.0/agent_kakao/backends/windows.py), [agent_kakao/ui.py](https://github.com/seunggabi/agent-kakao/blob/v1.5.0/agent_kakao/ui.py)
- [Microsoft: Windows.Media.Ocr](https://learn.microsoft.com/en-us/uwp/api/windows.media.ocr)
- [Microsoft: UI Automation overview](https://learn.microsoft.com/en-us/windows/win32/winauto/uiauto-uiautomationoverview)

## English summary

I added quote reply and reactions to agent-kakao on KakaoTalk for Windows in v1.5.0. The app draws its message list and menus itself, so Win32 and UI Automation show nothing. I find bubbles by color, read each one back with a right-click, Escape and Ctrl+C, and read menu labels with Windows OCR at 4x zoom. Reply mode shows up as the input box moving right and a "답장 메시지 입력" placeholder. Reactions are checked in the who-reacted window by the "나" badge. When a check fails, it stops without clicking. The target text must appear only once in the chat. A copied row carries only the text, not the sender, so I refuse duplicates instead of guessing by position.
