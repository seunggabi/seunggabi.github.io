---
title: "창 제목에 브랜치를 띄우던 IntelliJ 플러그인이 Agent Tabs가 되기까지"
date: 2026-12-06 08:20:00 +0900
categories: [AI & Tooling, JetBrains]
tags: [open-source, intellij, jetbrains, plugin, java, claude-code, tmux]
description: "프로젝트 10~15개를 macOS 창 탭으로 열고 탭마다 Claude Code 에이전트를 돌리면서, 창 제목에 git 브랜치를 붙이던 작은 플러그인 Branch Tab Title이 에이전트 상태, 탭 정렬과 단축키, 프로젝트 패널, 메모리 관리까지 맡는 Agent Tabs로 바뀐 과정을 정리했다."
image:
  path: /assets/img/posts/agent-tabs/thumb.webp
  alt: Agent Tabs의 Project Tabs 패널
---

![Agent Tabs 데모](/assets/img/posts/agent-tabs/demo.gif){: width="1200" height="664" }
_탭 상태가 바뀌고, 단축키로 탭을 오가고, Project Tabs 패널을 여는 장면_

IntelliJ에 프로젝트를 10~15개 열어 두고 일한다. macOS에서는 프로젝트 창을 한 창의 탭으로 합칠 수 있어서, 창 하나에 탭이 여러 개 붙어 있는 모양이 된다. 탭마다 Claude Code 에이전트가 하나씩 돈다. 에이전트는 [claude-dashboard](https://github.com/seunggabi/claude-dashboard)로 tmux 세션 안에서 띄운다. 구조는 [claude-dashboard 글](/posts/claude-dashboard/)에 적었다.

이렇게 쓰다 보니 탭 제목에 무엇이 보이느냐가 중요해졌다. 처음에는 git 브랜치만 띄우는 작은 플러그인 Branch Tab Title을 만들었다. 한 달이 채 안 돼 이름을 [Agent Tabs](https://github.com/seunggabi/jetbrains-agent-tabs)로 바꿨다. 그 사이에 무엇이 늘었고, 왜 이름까지 바꿨는지 적는다.

## 처음에는 창 제목에 브랜치만 붙였다

macOS 창 탭의 제목은 프로젝트 이름과 열린 파일 이름이다. 같은 저장소를 여러 브랜치로 열면 어느 탭이 어느 브랜치인지 알 수 없다. 그래서 창 제목 끝에 브랜치를 붙였다.

```
d ✓ release          a ⏳ feature/PROJ-123_add-login
```

- 브랜치는 `.git/HEAD`에서 1초마다 읽는다. worktree도 읽는다.
- 프로젝트의 터미널 탭 중 제목이 `⏳`로 시작하는 것이 있으면 ⏳, 없으면 ✓를 붙인다. 터미널 제목은 zsh의 `preexec`/`precmd` 훅이 바꾼다.
- 브랜치 이름이 길면 정규식으로 줄인다. `^feature/([A-Z]+-[0-9]+)_(.+)$`를 `$1 $2`로 바꾸면 `PROJ-123 add-login`이 된다.

0.1.0을 11월 11일에 냈고, 13일에 0.1.2까지 냈다. 0.1.1은 macOS 창 탭에서 제목이 첫 값에서 멈추던 문제를 고쳤다. 0.1.2는 제목을 바꾸려고 쓰던 내부 API를 빼고, 프로젝트 프레임의 제목에 꼬리말을 붙이는 공개 API로 바꿨다. 이 버전을 [Branch Tab Title](https://plugins.jetbrains.com/plugin/35988-branch-tab-title)이라는 이름으로 JetBrains Marketplace에 올렸다.

## 탭이 열 개를 넘자 생긴 질문

브랜치가 보이자 다음 질문이 생겼다. 어느 에이전트가 일하는 중이고, 어느 에이전트가 내 답을 기다리고, 어느 에이전트가 끝났나. ⏳와 ✓만으로는 "기다리는 중"을 구분할 수 없었다. 권한을 묻거나 질문을 던진 에이전트는 멈춰 있지만 끝난 게 아니다.

claude-dashboard는 Claude Code 훅으로 세션마다 tmux 옵션 `@claude_state`를 써 둔다. 플러그인이 터미널 제목 대신 이 값을 읽게 했다.

| Claude Code 훅 | `@claude_state` | 탭 표시 |
|---|---|---|
| `UserPromptSubmit`, `PostToolUse` | active | ⏳ 작업 중 |
| `PermissionRequest`, `Notification`(`elicitation_dialog`) | waiting | ❓ 입력 대기 |
| `Stop`, `SessionEnd` | idle | ✓ 끝남 |

백그라운드 탭이 ⏳에서 ✓나 ❓로 바뀌면 탭에 ●를 붙이고 알림을 띄운다. 1.1.0부터는 `hooks/agent-tab-state.sh` 스크립트로 Codex CLI, Gemini CLI, OpenCode도 같은 값을 쓸 수 있다. 다만 이 세 가지 설정은 각 도구의 문서와 패키지로 확인만 했고, 처음부터 끝까지 돌려 보지는 않았다.

## 탭을 어떻게 오가나

탭이 많으면 찾는 데 시간이 든다. 그래서 정렬과 단축키를 넣었다.

- 정렬: release 브랜치(`^release([/-].*)?$`)에 있는 탭은 뒤로 보내고, 각 묶음은 이름순으로 둔다. 배포를 기다리는 저장소는 뒤에, 지금 작업하는 저장소는 앞에 온다. 손으로 끌어 옮긴 탭은 탭이 열리거나 닫힐 때까지 그 자리에 둔다.
- 단축키: 브라우저처럼 번호로 탭을 고른다. 터미널에 포커스가 있어도 동작하도록 터미널보다 먼저 키를 가로챈다. 프로젝트 창이 하나뿐이면 Cmd+T만 가로채고 나머지는 IntelliJ 원래 동작에 맡긴다.

| 키 (macOS) | 동작 |
|---|---|
| Cmd+1 … Cmd+8 | n번째 탭 |
| Cmd+9 | 마지막 탭 |
| Cmd+[ / Cmd+] | 이전 / 다음 탭 |
| Cmd+' | 가장 오래 기다린 ❓ 탭, 없으면 가장 오래된 ● 탭 |
| Cmd+0 | Project Tabs 패널 |
| Cmd+T | 터미널 열기 / 닫기 |

가장 많이 쓰는 키는 Cmd+'다. 에이전트가 기다리는 순서대로 하나씩 처리하면 되므로, 어느 탭을 볼지 고민하지 않아도 된다.

![탭 제목에 표시된 브랜치와 ⏳, ❓, ✓, ●](/assets/img/posts/agent-tabs/tab-states.webp){: width="1920" height="48" }
_infra는 작업 중, mobile은 입력을 기다리는 중이고, api와 mobile에는 아직 보지 않은 변화(●)가 있다_

## 모든 탭을 한 패널에서 본다

Cmd+0으로 여는 Project Tabs 패널에는 탭마다 한 줄씩 나온다.

![Project Tabs 패널](/assets/img/posts/agent-tabs/project-tabs.webp){: width="1920" height="240" }

- 브랜치, 상태(❓는 기다린 시간도, 예: `❓ 3m`)
- PR 번호와 CI 결과(`#123 ✓` / `⏳` / `✗`). 신뢰한 프로젝트에서 60초마다 `gh pr view`로 읽는다. 창 제목에도 붙는다.
- Claude 모델, 컨텍스트 크기, 입력·출력 토큰
- 열린 편집기와 터미널 수, 마지막으로 본 시각

머리글에는 IDE 힙과 플랜 한도(`5h 34% (resets 2h10m) · 7d 53% (resets 3d4h)`)가 나온다. 한도는 Claude Code statusLine이 남기는 HUD 캐시 파일에서 읽는다. 쉬고 있는 에이전트의 컨텍스트가 150k를 넘으면 `/compact`를 한 번 제안하고 패널에 ⚠를 붙인다. 버튼으로 tmux 창에 `/compact`를 보내거나, 브랜치와 최근 프롬프트, git status/diff/log를 묶은 인계 프롬프트(Copy Handoff)를 복사할 수 있다.

## 메모리는 어떻게 아끼나

IntelliJ는 열린 프로젝트가 모두 힙 하나를 같이 쓴다. 프로젝트가 15개면 메모리가 금방 찬다. 그래서 에이전트는 멈추지 않고 창만 닫는 기능을 넣었다. 둘 다 기본으로 꺼져 있다.

- Hibernate: 30분 동안 쓰지 않았고(기본은 release 브랜치일 때만), 에이전트가 ✓이고, 저장하지 않은 파일이 없고, 마지막 창이 아닌 프로젝트를 닫는다. 터미널을 닫아도 tmux 세션에서 분리만 되므로 Claude는 계속 돈다. 패널에는 💤로 남고, 더블클릭이나 Wake로 다시 연다. 잠든 프로젝트의 에이전트가 ❓가 되면 알림에서 바로 연다.
- 편집기 자동 닫기: 60분 동안 손대지 않은 창의 편집기를 닫는다. 저장하지 않은 파일과 고정한 탭은 남긴다.

## 왜 이름을 바꿨나

여기까지 오니 "창 제목에 브랜치를 붙이는 플러그인"이라는 이름이 하는 일과 맞지 않았다. 0.2.0부터 1.2.2까지는 12월 5일과 6일 이틀 동안 나왔다.

| 버전 | 내용 |
|---|---|
| 0.2.0 | release 브랜치 탭을 뒤로, 번호 단축키, 끝난 탭에 ●와 알림 |
| 0.3.0 | Cmd+' 대기열, PR·CI, Claude 5h / 7d 한도 |
| 0.4.0 | 원클릭 설정, Hibernate, 편집기 자동 닫기 |
| 0.4.1 | Agent Tabs로 옮겼다는 알림을 한 번 띄움 |
| 1.0.0 | Agent Tabs로 이름 변경, 새 플러그인 id `seunggabi.agent-tabs`. 기능은 0.4.0과 같음 |

플러그인 id를 바꾸면 Marketplace에서는 다른 플러그인이 된다. 기존 사용자가 자동으로 넘어오지 않으므로, 옛 플러그인의 마지막 버전(0.4.1)이 새 플러그인 링크를 한 번 알려 주게 했다. 새 플러그인을 설치하면 옛 것은 지우면 된다.

저장소 이름도 두 번 바꿨다. `intellij-branch-tab-title`에서 1.0.0 때 `intellij-agent-tabs`로, 1.2.1 때 `jetbrains-agent-tabs`로 바꿨다. 플러그인이 `com.intellij.modules.platform`에만 의존해서 PyCharm, WebStorm, GoLand 같은 다른 JetBrains IDE에서도 동작하기 때문이다. 직접 확인한 IDE는 IntelliJ IDEA뿐이다.

## Marketplace에 올리려면 공개 API만 쓴다

Marketplace는 올린 플러그인을 Plugin Verifier로 검사한다. 내부 API나 deprecated API를 쓰면 경고가 붙는다. 그래서 큰 변경을 낼 때마다 지원 범위의 양 끝인 2025.3(IU-253)과 2026.3(IU-263)에 Verifier를 돌렸다.

- 0.4.0을 만들 때, 플러그인마다 마지막으로 쓴 시각을 보여 주고 안 쓰는 플러그인을 꺼서 메모리를 아끼는 Plugin Usage 화면을 만들었다가 내기 전에 뺐다. 설치된 플러그인 목록을 읽는 API가 2026.3에서 모두 내부 API였다.
- 1.0.1은 Start Agent 터미널 탭을 여는 deprecated `createShellWidget`을 `createNewSession`으로 바꿨다. 2025.3과 2026.3 모두 `createShellWidget`이 안에서 부르던 메서드다. 이후 Verifier 결과는 deprecated, internal, experimental 모두 0개다.

## 남의 저장소를 열 때

에이전트를 자동으로 띄우는 기능은 위험할 수 있다. 내려받은 저장소를 열자마자 그 저장소의 설정과 훅으로 Claude가 시작되기 때문이다. 그래서 IntelliJ가 신뢰한 프로젝트(Trusted Projects)에서만 자동 시작하게 했다.

git을 부르는 곳도 바꿨다. 저장소의 `.git/config`가 명령을 실행하지 못하도록 `-c core.fsmonitor=false`, `core.hooksPath=/dev/null`을 붙이고 외부 diff와 textconv를 끈다. Copy Handoff는 신뢰하지 않은 프로젝트에서 git을 아예 부르지 않는다. PR·CI 조회도 신뢰한 프로젝트에서만 한다.

## 마지막 창을 닫으면 Claude가 뜨던 문제

마지막 프로젝트 창을 닫으면 IntelliJ는 시작 화면용 빈 프로젝트(`~/IdeaProjects/IdeaHome`)를 연다. 이 프로젝트에서도 에이전트가 자동으로 시작됐다. 1.1.1에서 자동 시작을 git 저장소로 제한하고, 이 프로젝트는 패널, Hibernate, Cmd+'에서도 뺐다.

그런데 이렇게 바꾸니 git이 아닌 폴더에서 돌던 claude-dashboard 세션이 IDE를 다시 시작한 뒤에 다시 붙지 않았다. 1.2.2에서 이미 claude-dashboard tmux 세션이 있는 폴더는 git이 아니어도 자동 시작하게 했다. 시작 화면 프로젝트는 여전히 뺀다.

## Windows와 Linux

1.2.0에서 Windows와 Linux를 지원했다. 두 OS에는 창을 탭으로 합치는 기능이 없다. 그래서 같은 순서로 창에 번호를 매기고, 단축키로 그 창을 앞으로 가져온다.

키는 Ctrl+Alt 조합으로 골랐다. 고르기 전에 2025.3과 2026.3의 Windows 키맵(`$default`)과 Linux 키맵(`Default for XWin`, GNOME, KDE)을 번들 플러그인의 단축키까지 포함해 훑었다.

- Ctrl+Alt+0~3, Ctrl+Alt+', Ctrl+Alt+\`는 모든 키맵에서 비어 있었다.
- Ctrl+Alt+4~9는 Windows에서는 비어 있지만 Linux에서는 디버거와 사용처 찾기 키다. 그래서 Linux에서는 기본으로 비워 두고, 원하면 Keymap에서 지정하게 했다.
- Ctrl+Alt+[ / ]는 IDE의 이전 / 다음 프로젝트 창이다. 같은 일을 하므로 창이 두 개 이상이면 Agent Tabs 순서로 바꿔 쓴다.

모든 키는 Keymap에서 바꿀 수 있다. 다른 동작이 같은 키를 쓰거나, Ctrl+Alt가 글자를 입력하는 키(Windows의 AltGr, 예를 들어 독일어 자판의 `[`)이면 가로채지 않는다. 다만 Windows와 Linux 실제 기기에서는 아직 돌려 보지 않았다. 단위 테스트와 Verifier로만 확인했다.

## 테스트와 릴리스

탭 상태 파싱, 브랜치 줄이기, 탭 순서, PR·CI 표시, 단축키 매핑 같은 로직을 순수 함수로 빼고 JUnit 5 테스트 64개를 붙였다. Gradle 없이 `build.sh`가 설치된 IntelliJ의 jar로 컴파일하고, GitHub Actions는 IntelliJ 2025.3 tarball을 받아 PR마다 같은 테스트를 돌린다.

`plugin.xml`의 버전이 바뀐 채로 main에 들어가면 태그와 GitHub 릴리스를 만들고 JetBrains Marketplace에 jar를 올린다. 버전 번호를 올리는 것이 곧 배포다.

## 다른 도구와는 무엇이 다른가

여러 에이전트를 동시에 다루는 도구는 이미 많다. README의 [How it compares](https://github.com/seunggabi/jetbrains-agent-tabs#how-it-compares)에 JetBrains의 Air in IDEs, herdr, Orca, Paseo, cmux, Claude Squad와 나란히 정리했다. 대부분은 별도 앱이나 터미널이고, worktree를 작업마다 하나씩 만드는 도구도 있다.

Agent Tabs는 쓰던 JetBrains IDE를 그대로 두고, worktree도 요구하지 않는다. 에이전트는 tmux에서 돌기 때문에 IDE를 다시 시작해도 계속 돈다. 표의 점수는 "JetBrains IDE 안에서 프로젝트 여러 개를 에이전트와 같이 쓰는 경우"에 얼마나 맞는지를 2026년 12월 기준으로 내가 매긴 주관적인 값이다. 다른 쓰임새라면 표 아래의 "이럴 때는 이 도구" 목록을 보면 된다.

## 설치와 사용

1. JetBrains Marketplace에서 [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs)를 설치한다. 이 글을 쓰는 지금은 검토 중이라, 검색에 나오지 않으면 [GitHub 릴리스](https://github.com/seunggabi/jetbrains-agent-tabs/releases/latest)의 jar를 Settings → Plugins → ⚙ → Install Plugin from Disk로 설치한다. 2025.3 이상에서 동작한다.
2. 프로젝트를 열면 시작 알림에 단축키 목록이 나온다.
3. claude-dashboard가 없으면 알림의 Install을 누른다. 터미널 탭에서 `brew install seunggabi/tap/claude-dashboard && claude-dashboard setup`이 돈다. claude-dashboard는 있는데 훅이 없으면 Run setup을 누른다.
4. macOS라면 Settings → Tools → Agent Tabs → Open new project windows as tabs를 켜고 IDE를 다시 시작한다.

누르기 전에는 아무것도 실행하지 않는다. 기능은 모두 Settings → Tools → Agent Tabs에서 끌 수 있다. 옛 Branch Tab Title을 쓰고 있었다면 Agent Tabs를 설치한 뒤 지우면 된다.

## 스스로 묻고 답하기

### claude-dashboard 없이도 쓸 수 있나

쓸 수 있다. 셸이 터미널 제목을 `⏳ 브랜치` / `✓ 브랜치`로 바꾸게 하면 ⏳와 ✓가 나온다. Claude Code 훅에서 제목을 바꾸면 ❓도 나온다. README에 zsh, tmux, Claude Code 설정 예시가 있다. 다만 IDE를 다시 시작해도 에이전트가 살아 있게 하려면 tmux가 필요하다.

### JetBrains Air가 IDE에 들어오면 필요 없지 않나

Air는 한 프로젝트 안에서 에이전트 세션 여러 개를 다루는 데 맞춰져 있다. 내 쓰임새는 프로젝트마다 창 하나, 에이전트 하나다. 탭 순서, 탭 사이를 오가는 키, 잠재우기처럼 창 단위의 일은 여전히 필요하다. 겹치는 부분이 생기면 그 기능은 빼면 된다.

### 왜 이틀 만에 0.2.0에서 1.2.2까지 갔나

변경을 작게 나눠 PR 23개로 냈고, 버전 번호만 올리면 GitHub 릴리스와 Marketplace 업로드가 자동으로 되기 때문이다. 작은 수정도 따로 배포하는 데 비용이 거의 들지 않았다.

## 참고 자료

- [seunggabi/jetbrains-agent-tabs](https://github.com/seunggabi/jetbrains-agent-tabs), [JetBrains Marketplace: Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs)
- [seunggabi/claude-dashboard](https://github.com/seunggabi/claude-dashboard), [claude-dashboard 글](/posts/claude-dashboard/)
- [JetBrains Marketplace: Branch Tab Title](https://plugins.jetbrains.com/plugin/35988-branch-tab-title)
- [IntelliJ Platform Plugin SDK: Plugin Verifier](https://plugins.jetbrains.com/docs/intellij/verifying-plugin-compatibility.html)

## English summary

I keep 10–15 projects open as macOS window tabs in IntelliJ, each running a Claude Code agent in tmux through claude-dashboard. A small plugin that added the git branch and a terminal ⏳/✓ to the window title grew into Agent Tabs: working, waiting and done states from claude-dashboard hooks, release branches sorted last, Cmd+1…9 and Cmd+' to jump to the agent that has waited longest, a Project Tabs panel with model, context, PR/CI and plan limits, and hibernation of idle projects to save memory. Because the features outgrew the old name, version 1.0.0 moved to a new plugin id, and the repository became jetbrains-agent-tabs since it runs in any JetBrains IDE. Along the way I kept to public APIs for the Marketplace, gated autostart and git calls on trusted projects, added 64 unit tests and automatic releases, and added Windows and Linux support that is not yet tested on real machines.
