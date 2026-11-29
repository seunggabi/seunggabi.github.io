---
title: "Mac 정리를 둘로 나눴다: 매시간 도는 mac-ops와 한 번 점검하는 mac-optimize"
date: 2026-11-30 05:00:00 +0900
categories: [AI & Tooling, Automation]
tags: [open-source, macos, zsh, launchd, cli, claude-code, mcp, automation]
description: "지운 것을 72시간 안에 되돌릴 수 있는 Mac 정리 CLI mac-ops와, AI 에이전트가 진단하고 내가 고른 것만 정리하는 Claude Code 스킬 mac-optimize를 만들었다. 무엇을 옮기고, 무엇은 건드리지 않고, 왜 두 개로 나눴는지를 차례로 정리했다."
image:
  path: /assets/img/posts/mac-ops-and-mac-optimize/thumb.webp
  alt: mac-ops와 mac-optimize 소개 이미지
---

Mac 정리에는 두 종류의 일이 있다. 하나는 오래된 캐시, 임시 파일, 로그처럼 매일 다시 쌓이는 것을 치우는 일이다. 사람이 신경 쓰지 않아도 알아서 돌아야 하지만, 잘못 지웠을 때 되돌릴 수 있어야 한다. 다른 하나는 서비스를 멈출지, Docker 이미지를 지울지, 안 쓰는 앱을 지울지처럼 사람이 정해야 하는 일이다. 자주 할 일은 아니고, 할 때는 근거가 필요하다.

그래서 도구를 둘 만들었다. 앞의 일은 매시간 정리하되 지운 것을 72시간 안에 되돌릴 수 있는 CLI [mac-ops](https://github.com/seunggabi/mac-ops)가, 뒤의 일은 AI 에이전트가 Mac을 진단하고 내가 고른 것만 정리하는 Claude Code 스킬 [mac-optimize](https://github.com/seunggabi/mac-optimize)가 맡는다. 둘 다 MIT 라이선스로 공개했다.

## 왜 하나로 합치지 않았나

| | mac-ops | mac-optimize |
|---|---|---|
| 형태 | zsh CLI, 매시간 자동 실행 | Claude Code 스킬, 부를 때 한 번 |
| 설치 | Homebrew로 설치, 매시간 작업 등록 | 스킬 파일만 추가, 백그라운드 작업 없음 |
| 맡는 일 | 다시 쌓이는 캐시, 임시 파일, 로그 | 진단, 사람이 정할 일 묻기, 전후 리포트 |

한 번 점검만 원하는 사람에게 백그라운드 작업까지 깔게 할 이유가 없어서 저장소도 나눴다. mac-optimize는 mac-ops가 없어도 돈다.

## mac-ops는 무엇을 옮기나

mac-ops는 정리 대상마다 모듈을 하나씩 두고, 설정 파일에서 켜고 끈다. 기본 설정에서 모듈들이 하는 일은 셋으로 나뉜다. 여기서 휴지통은 macOS 휴지통이 아니라 mac-ops가 따로 두는 폴더(`~/.mac-ops/.trash/`)다.

| 처리 | 대상 |
|---|---|
| 휴지통으로 옮긴다 | 설치돼 있지 않거나 실행 중이지 않은 앱의 캐시 중 30일 넘게 손대지 않은 것, 내 계정의 오래된 임시 파일과 크래시 리포트, 7일 넘은 로그, 지운 앱이 남긴 캐시와 창 상태 |
| 보고만 한다 | 지운 앱의 설정과 데이터 폴더(`Application Support`, `Preferences`, `Containers` 등). 설정을 바꿔야 옮긴다 |
| 꺼 둔다 | Homebrew, 개발 도구 캐시, 브라우저, Docker, 좀비 프로세스(끝났는데 목록에 남은 것), 고아 프로세스(부모가 먼저 끝나 남겨진 것) |

꺼 둔 모듈 중 Docker와 두 프로세스 모듈은 켜도 동작을 따로 정하기 전까지 보고만 한다. 캐시는 지워도 앱이 다시 만들지만, 설정과 데이터는 지우면 앱이 처음 상태로 돌아간다. 그래서 둘을 다르게 다룬다.

![mac-ops run --dry-run 출력](/assets/img/posts/mac-ops-and-mac-optimize/dry-run.webp){: width="1400" height="360" }
_`mac-ops run --dry-run`은 옮길 항목과 이유만 보여 주고 아무것도 옮기지 않는다._

## 옮긴 걸 되돌릴 수 있나

된다. 옮긴 파일은 72시간이 지나야 실제로 지워진다.

```bash
mac-ops restore ~/Library/Caches/com.example.App   # 하나만 되돌리기
mac-ops restore --run 20261128T101500-12345        # 한 번의 실행이 옮긴 것 전부 되돌리기
```

실행마다 무엇을 옮겼는지 기록을 남긴다. 어느 실행이 문제였는지 `mac-ops runs`로 찾고, 그 실행만 통째로 되돌린다. 원래 자리에 이미 새 파일이 생겼다면 덮어쓰지 않고 거부한다. 앱이나 동기화 서비스가 다시 만든 파일이 더 최신일 수 있어서다.

바로 지우는 길은 `purge --all` 하나뿐이다. 이 명령도 지울 개수와 크기를 보여 준 뒤, 터미널에서 `yes`를 직접 쳐야 지운다.

![mac-ops status 출력](/assets/img/posts/mac-ops-and-mac-optimize/status.webp){: width="1400" height="345" }
_`mac-ops status`는 마지막 실행, 휴지통 크기, 다음 만료 시각을 보여 준다._

## 무엇은 건드리지 않나

지울 대상을 잘 고르는 것보다 건드리면 안 되는 것을 확실히 피하는 쪽에 더 공을 들였다. 항목 하나는 아래 검사를 모두 통과해야 옮겨진다.

| 장치 | 하는 일 |
|---|---|
| 허용 목록 | 알려진 정리 대상 경로만 본다 |
| 금지 목록 | 시스템 경로, 키체인, 사용자 문서는 건드리지 않는다 |
| 크기 제한 | 2GB가 넘는 파일은 건너뛴다 |
| 사용 중 확인 | 열린 파일, 실행 중인 앱의 캐시와 로그, 최근에 쓴 항목, 보안 소프트웨어 파일은 건너뛴다 |
| 사용자 예외 | `~/.mac-ops/ignore`에 적은 앱, 프로세스, 경로는 뺀다 |
| 프로세스 보호 | `kernel_task`, `WindowServer`, `launchd` 같은 프로세스는 끝내지 않는다 |
| 잠금 | 실행 두 개가 겹치지 않는다 |

`/tmp`도 일부러 보지 않는다. `/tmp`는 `/private/tmp`를 가리키는 링크이고, 그 안에는 다른 사용자와 시스템의 파일도 있다. 게다가 macOS 27은 매일 자정 무렵 `tmp_cleaner`로 접근, 수정, 변경 시각이 모두 3일 넘은 파일을 이미 지운다. 범위를 넓힐 이유가 없었다.

## 매시간 어떻게 도나

`mac-ops install`을 한 번 치면 launchd에 작업이 등록된다. launchd는 macOS가 백그라운드 프로그램을 정해진 시각에 띄워 주는 시스템 서비스로, 리눅스의 cron과 비슷하다. 잠자기 동안 놓친 실행은 깨어난 뒤 한 번 돌린다. 파일을 다루는 모듈은 시간을 줄이려고 병렬로 돌고, 프로세스를 다루는 모듈은 안전을 위해 하나씩 돈다.

필요한 것은 macOS에 들어 있는 `zsh`, `plutil`, `launchd`뿐이다. Python이나 Node.js는 쓰지 않는다.

## AI 에이전트도 mac-ops를 볼 수 있나

mac-ops에는 읽기 전용 MCP 서버도 들어 있다. MCP(Model Context Protocol)는 AI 에이전트가 외부 프로그램을 도구처럼 부를 수 있게 하는 규격이다. 에이전트는 이 서버로 상태, 설정, 실행 기록, 휴지통 목록을 보고 다음 실행을 미리 돌려 볼 수 있다. 정리, 삭제, 되돌리기는 부를 수 없다. macOS에 들어 있는 `osascript`의 JavaScript로 돌아서 따로 설치할 것도 없다.

## 한 번 점검은 어떻게 하나

Mac이 느리거나 디스크가 찼을 때 Claude Code에 `/mac-optimize`라고 치거나 "맥 느려"라고 말하면 시작한다.

| 단계 | 하는 일 |
|---|---|
| 1. 진단 | CPU, 메모리, 스왑, 디스크, 캐시, 자동 실행 항목을 표로 보여 준다 |
| 2. 나눠서 점검 | 서브에이전트 다섯이 캐시, Homebrew, 서비스, 디스크(읽기만), 시스템 상태(읽기만)를 동시에 본다 |
| 3. 내 선택 | 사람이 정할 일을 한 번에 묻고, 고른 것만 실행한다 |
| 4. 리포트 | 전후 수치, 나중에 다시 만들 방법, 확인 못 한 것, 100점 만점 점수를 낸다 |

`/mac-optimize report`는 아무것도 바꾸지 않고 무엇을 할지만 보여 준다.

## 에이전트가 실수하면 어떻게 하나

규칙을 문서로만 주면 에이전트가 잘못 읽을 수 있다. 그래서 Claude Code의 PreToolUse 훅을 같이 넣었다. 에이전트가 셸 명령을 실행하기 직전에 Claude Code가 이 스크립트를 먼저 부르고, 스크립트가 거부하면 명령은 실행되지 않는다. `/tmp` 밖의 재귀 `rm`, Docker 볼륨 정리, `--formula`와 패키지 이름을 함께 주지 않은 `brew upgrade`, `kill -9`, `security dump-keychain -d`, macOS 업데이트 설치, Time Machine 스냅샷 삭제가 막힌다. 훅은 스킬이 도는 동안만 켜진다(중간에 멈추면 최대 12시간 남는다). 서브에이전트 다섯에게도 걸려면 Claude Code 사용자 설정에 따로 등록해야 하고, `python3`가 없으면 아무것도 막지 않고 지나간다.

훅 말고도 스킬 안내서에 이런 규칙을 넣었다.

- `sudo`, 서비스 중지, Docker 정리, 프로세스 종료는 스스로 하지 않는다. 목록으로 보여 주고 고른 것만 한다.
- 옮긴 경로를 `~/.mac-optimize/rebuild/`에 남긴다. Python 가상 환경을 지웠다면 다시 만들 방법(Python 버전과 패키지 목록)도 같이 남긴다.
- mac-optimize가 옮긴 것은 mac-ops 휴지통이 아니라 `/tmp`로 간다. 재부팅하거나 3일이 지나 macOS가 `/tmp`를 비우면 되돌릴 수 없다. 그래서 위의 기록이 중요하다.
- 확보한 공간은 `du`가 아니라 `df`로 확인한다. `df`는 디스크에 실제로 남은 공간이다. `/tmp`로 옮긴 파일은 같은 디스크에 그대로 있고, APFS 클론(복사본이 원본과 블록을 함께 쓰는 파일)은 하나를 지워도 공간이 늘지 않는다. `du`는 파일 크기를 더할 뿐이라 이런 차이를 못 잡는다.

## 둘은 어떻게 같이 쓰나

mac-optimize는 mac-ops가 깔려 있으면 그 상태를 먼저 읽는다. 최근 실행, 설정, 휴지통을 보고 다음 실행을 미리 돌려 본 뒤, 설정·데이터 폴더를 옮기거나 프로세스를 끝내는 옵션이 켜져 있으면 알려 준다. mac-ops가 없으면, 이번에 정리한 캐시와 로그가 다시 쌓이고, 사용자가 묻지 않고 맡기길 원하고, 다른 예약 정리 도구도 없을 때 리포트에서 mac-ops 설치를 권한다.

설치는 이렇게 한다.

```bash
brew install seunggabi/tap/mac-ops
mac-ops run --dry-run        # 먼저 미리보기
mac-ops install              # 매시간 실행 켜기

npx -y skills add seunggabi/mac-optimize -g -a claude-code -y
```

## 참고 자료

- [mac-ops 저장소](https://github.com/seunggabi/mac-ops), [mac-optimize 저장소](https://github.com/seunggabi/mac-optimize)
- [Apple: launchd로 작업 예약하기](https://developer.apple.com/library/archive/documentation/MacOSX/Conceptual/BPSystemStartup/Chapters/ScheduledJobs.html)
- [Claude Code hooks](https://docs.anthropic.com/en/docs/claude-code/hooks)
- [Model Context Protocol](https://modelcontextprotocol.io/)

## English summary

I built two open-source tools to keep my Mac clean. The first is mac-ops, a zsh CLI that launchd runs every hour. It moves old caches, temp files and logs to its own trash, and for 72 hours I can restore one file or a whole run. Riskier modules are off by default, and the process and Docker modules only report. The second is mac-optimize, a Claude Code skill for a one-time checkup. Five subagents check the Mac, it asks before anything that needs a decision, and a hook blocks dangerous commands while it runs. I kept them apart because hourly cleanup and a one-time checkup are different jobs, and a checkup should not require a background service.
