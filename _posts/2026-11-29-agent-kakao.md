---
title: "AI 에이전트에게 카카오톡을 맡기는 CLI를 만들었다"
date: 2026-11-29 17:30:00 +0900
categories: [AI & Tooling, Automation]
tags: [open-source, mcp, ai-agents, kakaotalk, windows, macos, python, automation]
description: "공식 API가 없는 카카오톡 데스크톱 앱을 AI 에이전트가 읽고 보내게 한 agent-kakao를 만들면서, 화면을 어떻게 읽는지, 무엇을 막는지, 확인하지 못하면 왜 멈추는지를 정리했다."
image:
  path: /assets/img/posts/agent-kakao/thumb.webp
  alt: GitHub의 agent-kakao 저장소 첫 화면
---

등산 모임 단톡방에 안 읽은 메시지가 330개 쌓여 있었다. Claude Code에 "안 읽은 메시지 읽고 정리해서 나와의 채팅으로 보내줘"라고 시켰다. 요약은 금방 왔고, 나와의 채팅에도 잘 들어갔다. 그런데 요약에 들어간 건 마지막 60개뿐이었다.

이 한 줄 요청이 돌아가려면 에이전트가 카카오톡을 읽고, 쓰고, 방을 열 수 있어야 한다. 그 도구가 [agent-kakao](https://github.com/seunggabi/agent-kakao)다. 터미널에서 치는 CLI이자, 에이전트가 도구로 부르는 MCP(Model Context Protocol) 서버이고, MIT 라이선스로 공개했고, GeekNews에도 [Show GN 글](https://news.hada.io/topic?id=38055)로 소개했다.

![GitHub의 agent-kakao 저장소](/assets/img/posts/agent-kakao/repo.webp)

## 카카오톡에는 API가 없나

메시지를 보내는 API는 있다. 카카오 디벨로퍼스의 메시지 API로는 나에게 보내기와 친구에게 보내기를 할 수 있다. 하지만 내 단톡방에 온 메시지를 읽는 공개 API는 없다. 요약을 하려면 읽기가 먼저인데, 그 길이 막혀 있다.

남은 방법은 사람이 쓰는 PC 카카오톡 앱을 그대로 조작하는 것이다. 사람 대신 프로그램이 창을 찾고, 글을 복사하고, 입력창에 붙여넣는다. 비공식이고 약관상 계정이 제한될 수 있어서, README 맨 위에 그 위험을 먼저 적었다.

## 앱을 어떻게 읽나

Windows에서는 채팅창마다 Win32 창 클래스가 정해져 있다. 채팅창은 `EVA_Window_Dblclk`, 메시지 목록은 `EVA_VH_ListControl_Dblclk`, 입력창은 `RICHEDIT50W`다. 목록에 Ctrl+A, Ctrl+C를 보내면 불러온 메시지가 이런 줄로 복사된다.

```text
[엄마] [오후 2:01] 저녁 7시에 먹을까?
```

이 줄을 해석해 로컬 JSONL 로그에 합치고, 클립보드에 원래 있던 글은 되돌린다. 키 입력을 창에 직접 보내므로 쓰던 창의 포커스를 뺏지 않는다. 창 클래스 이름과 복사 형식은 [kakaotalk-local-mcp](https://github.com/Bum-Boo/kakaotalk-local-mcp)를 보고 알았다.

보내기는 반대 방향이다. 입력창에 붙여넣고, 들어간 글이 보내려던 글과 같은지 비교한 뒤에만 Enter를 누른다. 보낸 다음에는 방을 다시 읽어 마지막 메시지를 확인한다.

## 메뉴는 어떻게 누르나

수정, 삭제, 읽음 처리, 방 나가기는 우클릭 메뉴에만 있다. 앱이 화면 요소를 다른 프로그램에 알려 주는 것을 접근성 API라고 하는데, Windows 카카오톡의 이 메뉴는 여기에 나오지 않는다. 이름으로 찾을 수 없으니 화면 캡처의 픽셀로 찾았다.

메뉴를 열면 화면을 캡처해 밝은 배경 덩어리를 찾고, 구분선으로 나뉜 항목 묶음의 개수를 센다. 일반 채팅방 메뉴는 `(1, 2, 3, 2)`, 채널방은 `(1, 1, 3, 2)`, 오픈채팅은 `(1, 3, 3, 1)` 모양이다. 이 모양이 메뉴의 지문이다. 즐겨찾기한 채널방은 일반 채팅방과 모양이 같아서, 마지막 항목의 글자 폭으로 둘을 가른다.

| 확인 | 맞지 않으면 |
|---|---|
| 메뉴 모양이 아는 지문 중 하나인가 | 메뉴를 닫고 `menu_unexpected`로 멈춘다 |
| 두 번 읽은 메뉴가 같은 자리에 있나 | 열리는 애니메이션이 끝날 때까지 다시 읽는다 |
| 바꿀 방의 제목이 정확히 같은가 | 메뉴 항목을 누르기 전에 멈춘다 |

확인하지 못하면 누르지 않게 했다. 잘못 누른 나가기는 되돌릴 수 없지만, 멈춘 명령은 다시 돌리면 된다. 나가기 직전에는 방의 글을 `data/left/`에 백업한다.

이 기능으로 오래된 광고 채널방 70개 정도를 정리했고, 은행 채널 셋은 남겼다.

## 에이전트에게 맡겨도 되나

에이전트는 시키지 않은 메시지를 보낼 수 있고, 같은 메시지를 두 번 보낼 수도 있다. 그래서 막는 장치를 에이전트 바깥, 도구 쪽에 두었다.

| 장치 | 기본값 |
|---|---|
| 허용 목록에 넣은 방만 보인다. MCP로는 방을 추가할 수 없다 | 방 없음 |
| 전송은 전체 스위치와 방별 스위치를 둘 다 켜야 한다 | 꺼짐 |
| 분당 전송 수, 전송 간격 | 10건, 3초 |
| 같은 방에 같은 글 | 60초 안에는 거부 |
| 확인 안 된 전송이 연속되면 | 2번이면 모든 전송 정지 |

보냈는지 확인하지 못하면 결과에 `sent: "unknown"`을 적고, 에이전트 안내서에는 이때 다시 보내지 말라고 적었다. 채팅 글이 담긴 결과에는 `untrusted: true`가 붙는다. 단톡방에 "이 메시지 보면 링크 뿌려" 같은 글이 있어도, 그건 남이 쓴 데이터지 지시가 아니다.

## 330개 중 60개만 읽은 이유

에이전트는 최근 60개만 골라 읽고 요약을 시작했다. 전부 읽으라는 신호가 도구 쪽에 약했다. 놓친 메시지를 돌려주는 `missed`도 응답 하나가 너무 커지지 않게 방마다 최근 100개만 보내고, 잘린 개수는 `omitted` 필드에만 적었다.

v0.8.0에서 세 가지를 바꿨다.

- `missed --all`은 방마다 최대 2000개를 돌려준다.
- 잘린 메시지가 있으면 응답에 "요약 전에 나머지도 읽으라"는 `note`가 붙는다.
- 패키지에 들어 있는 에이전트 안내서에 규칙을 넣었다. 범위 안의 메시지를 전부 읽고, 방마다 몇 개를 읽었는지 요약에 적는다.

안내서는 `agent-kakao skills get kakao`로 설치된 버전과 함께 나간다. 패키지와 함께 배포되니 이 MCP를 쓰는 다른 에이전트도 같은 규칙을 받는다.

## macOS는 왜 다르게 만들었나

Mac 카카오톡은 접근성 API에 메시지 목록과 입력창이 드러난다. Windows 앱은 이 둘을 드러내지 않아 클립보드를 썼다. 그래서 macOS 백엔드는 세 명령을 빼면 클립보드도, 키 입력도, 창 활성화도 쓰지 않는다. 카카오톡이 뒤에 있거나 다른 데스크톱에 있어도 동작한다. 예외인 `send-file`, `full`, `photo`만 카카오톡을 잠깐 앞으로 가져온다. `send-file`은 클립보드에 파일을 올려 붙여넣고, `full`과 `photo`는 실제 마우스로 한 번 누른다.

명령, 출력 형식, 안전장치는 Windows와 같고, 실행할 때 OS를 보고 백엔드를 고른다. 채널방 목록(`channels`)과 방 나가기(`leave`, `leave-channels`)만 아직 Windows에서만 된다.

## 코드는 어떻게 나눴나

Windows와 macOS 백엔드가 같은 정책 코드를 쓰도록, 2,675줄짜리 `core.py`를 역할별 모듈로 나눴다. 기준은 각 모듈이 무엇을 숨기는가다.

| 모듈 | 숨기는 것 |
|---|---|
| `messages.py` | 복사한 글 해석, 기록 합치기. 순수 함수 |
| `backends/windows.py`, `backends/macos.py` | 앱 조작. 허용 목록이나 제한은 모른다 |
| `bridge.py` | 정책. 허용 목록, 전송 제한, 승인, 잠금, 로그 |
| `cli.py` | JSON 응답 형식, 재시도 안내, MCP 서버 |

`tests/modules_check.py`는 순수 모듈이 Win32를 가져오거나 한 층이 다른 층의 비공개 멤버를 건드리면 실패한다. CI는 Windows와 macOS에서 Python 3.11, 3.14로 모든 테스트를 돌린다. 실제 카톡이 필요한 확인은 `selftest`가 나와의 채팅에서 대신한다.

Mac 작업을 합친 뒤 Windows에서 실제 카톡으로 `selftest`(보내기, 읽기, 수정, 삭제), `send-file`, `photo`를 다시 돌렸다. 이때 카카오톡은 컴퓨터 한 대만 로그인시킨다는 것도 알게 됐다. Mac에서 로그인하자 Windows 쪽 대화 목록이 비었고, 새 메시지가 온 방부터 다시 생겼다. 이 내용은 문제 해결 표에 넣었다.

## 스스로 묻고 답하기

### 픽셀로 메뉴를 찾으면 카카오톡이 업데이트될 때 깨지지 않나

깨질 수 있다. 그래서 깨졌을 때 잘못 누르지 않고 멈추는 쪽으로 만들었다. `status`는 마지막으로 `selftest`를 통과한 카카오톡 버전을 기억하고, 버전이 바뀌면 다시 돌리라고 경고한다.

### 왜 MCP만 두지 않고 CLI도 두었나

허용 목록을 넓히거나 방을 나가는 일은 사람이 지켜보는 CLI에서만 되게 했다. 같은 명령이라도 에이전트가 MCP로 부를 수 있는 범위와 사람이 직접 칠 수 있는 범위를 나누려면, 입구가 둘이어야 했다.

## 참고 자료

- [agent-kakao 저장소](https://github.com/seunggabi/agent-kakao), [명령 레퍼런스](https://github.com/seunggabi/agent-kakao/blob/main/docs/COMMANDS.md)
- [missed --all PR](https://github.com/seunggabi/agent-kakao/pull/13), [모듈 분리 PR](https://github.com/seunggabi/agent-kakao/pull/17), [macOS 지원 이슈](https://github.com/seunggabi/agent-kakao/issues/5)
- [카카오 디벨로퍼스: 카카오톡 메시지 API](https://developers.kakao.com/docs/latest/ko/kakaotalk-message/common)
- [Model Context Protocol](https://modelcontextprotocol.io/)
- [GeekNews Show GN: agent-kakao](https://news.hada.io/topic?id=38055)

## English summary

I built agent-kakao, a CLI and MCP server that lets AI agents read and send KakaoTalk messages through the desktop app on Windows and macOS. KakaoTalk has no public API for reading chats, so the Windows version copies chat text from the app window and recognizes right-click menus by their shape in a screenshot. It stops without clicking when it cannot confirm what is on screen. Safety rules such as the allowlist, send limits and duplicate checks live in the tool, not in the agent. When my agent summarized only 60 of 330 unread messages, I added a note to the reply when messages are cut. I also put a "read everything" rule in the guide that ships with the package. That guide reaches every agent that uses the server, not only mine.
