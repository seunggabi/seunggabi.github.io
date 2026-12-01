---
title: "oh-my-claudecode에 보낸 PR: 상태 줄 두 가지와 별 질문 건너뛰기"
date: 2026-12-02 04:30:00 +0900
categories: [AI & Tooling, Claude Code]
tags: [open-source, claude-code, typescript, cli, github]
description: "Claude Code 플러그인 oh-my-claudecode에 상태 줄의 저장소·브랜치 표시, 버전·업데이트 알림, 이미 별을 누른 사람에게는 별 질문을 건너뛰는 설치 단계를 보낸 PR 네 개가 머지됐다. 무엇을 어디서 읽는지, 자동으로 별을 누르던 첫 구현을 왜 되돌렸는지 적었다."
image:
  path: /assets/img/posts/oh-my-claudecode-prs/thumb.webp
  alt: GitHub의 oh-my-claudecode 저장소 첫 화면
---

Claude Code 화면 아래에는 상태 줄이 있다. oh-my-claudecode를 깔면 이 자리에 이런 두 줄이 뜬다. 아래는 첫 PR을 실제로 돌려 볼 때 나온 상태 줄을 그대로 옮긴 것이다.

```text
~/seunggabi/pr/oh-my-claudecode | repo:oh-my-claudecode | branch:feat/hud-git-info
[OMC] | 5h:9%(3h1m) wk:30%(2d20h) | thinking | session:0m | ctx:18%
```

윗줄의 `repo:`와 `branch:`는 내가 보낸 PR로 들어갔다. 지금은 아랫줄 `[OMC]` 뒤에 버전과 업데이트 알림도 붙는데, 이것도 내 PR이다. 나머지 두 PR은 설치 마지막에 나오는 GitHub 별 질문을 다룬다.

## oh-my-claudecode는 무엇인가

[oh-my-claudecode](https://github.com/Yeachan-Heo/oh-my-claudecode)(OMC)는 Claude Code 위에 얹는 플러그인이다. 계획, 구현, 리뷰 같은 역할의 에이전트와 스킬을 묶어 두고, 일을 나눠 맡긴다. 2026년 12월 기준으로 별이 4만 개를 넘었다.

![GitHub의 oh-my-claudecode 저장소](/assets/img/posts/oh-my-claudecode-prs/repo.webp)

HUD는 OMC가 Claude Code의 상태 줄(statusline) 자리에 띄우는 화면이다. Claude Code는 설정된 상태 줄 명령을 실행하고, 그 명령이 출력한 글을 화면 아래에 그대로 보여 준다. 컨텍스트 사용률, 돌고 있는 에이전트 수, 사용량 한도 같은 값이 여기 나온다.

2026년 2월에 이 저장소에 보낸 PR 네 개가 머지됐다.

| PR | 내용 | 결과 |
|---|---|---|
| #258 | HUD에 저장소 이름과 브랜치 표시 | 2026-02 머지 |
| #527 | HUD에 OMC 버전과 업데이트 알림 표시 | 2026-02 머지 |
| #801 | 설치할 때 별을 확인하고 누르는 훅 | 2026-02 머지, 뒤에 #803으로 대체 |
| #803 | 이미 별을 누른 사람에게는 묻지 않기 | 2026-02 머지 |

## 저장소와 브랜치는 어떻게 읽나

저장소를 여러 개 오가며 Claude Code를 띄우면, 지금 창이 어느 저장소의 어느 브랜치인지 헷갈린다. 이 불편을 이슈 #257에 적고 #258에서 HUD 요소 두 개를 더했다.

| 요소 | 값을 얻는 명령 |
|---|---|
| `gitRepo` | `git remote get-url origin`의 마지막 경로에서 `.git`을 뗀 이름 |
| `gitBranch` | `git branch --show-current` |

원격 주소는 `https://github.com/user/repo.git`과 `git@github.com:user/repo.git` 두 모양이 있어서 둘 다 처리했다. git 저장소가 아니거나 명령이 실패하면 그 요소는 빈칸이 된다. 경로, 저장소, 브랜치는 `[OMC]`로 시작하는 줄 위에 한 줄로 따로 모았다.

HUD 설정을 읽는 곳도 하나 늘렸다. 원래 HUD 설정은 `~/.claude/.omc/hud-config.json`에만 있었다. Claude Code 설정 파일 `~/.claude/settings.json`의 `omcHud` 키를 먼저 읽고, 없으면 예전 파일, 그것도 없으면 기본값을 쓰게 했다. 예전 파일을 쓰던 사람은 아무것도 바꾸지 않아도 된다.

메인테이너는 요소마다 켜고 끌 수 있게 해 달라고 했고, 실제로 돌려 봤는지 물었다. 요소마다 켜고 끄는 설정을 넣고, 켰을 때와 껐을 때의 상태 줄을 그대로 복사해 댓글로 달았다. 테스트는 `git.test.ts` 18개, `state.test.ts` 8개를 새로 만들고 `defaults.test.ts`에 14개를 더했다. PR을 연 지 5시간 20분쯤 뒤에 머지됐다.

## 버전과 업데이트 알림은 어디서 오나

#527은 HUD 맨 앞의 `[OMC]`에 설치된 버전을 붙인다. 새 버전이 있으면 업데이트 명령까지 보여 준다.

```text
[OMC#4.1.10]
[OMC#4.1.10] -> 4.2.0 omc update
```

버전은 설치된 패키지에서 읽는다. 새 버전이 있는지는 HUD가 직접 확인하지 않는다. OMC의 업데이트 확인 기능이 남겨 둔 `~/.omc/update-check.json`만 읽어서, 이 파일에 새 버전이 적혀 있고 그 버전이 설치된 버전과 다를 때만 알림을 붙인다. 파일이 없거나 깨져 있으면 알림 없이 버전만 그린다. 버전과 업데이트를 확인하는 부분은 네트워크 요청 없이 이 파일만 읽는다.

같은 PR에서 CI 설정도 하나 고쳤다. PR 검사 워크플로가 PR에 라벨과 댓글을 다는데, 포크에서 온 PR은 그 쓰기 권한이 없어 실패했다. PR의 head 저장소가 원래 저장소와 다르면 쓰기 단계를 건너뛰게 했다.

## 별은 누가 누르나

OMC 설치 스킬 `/omc-setup`은 마지막에 GitHub 별을 눌러 줄지 묻는다. 이미 별을 누른 사람도 이 질문을 받았다. 처음 낸 #801은 설치 때 실행되는 TypeScript 훅에서 `gh api`로 별 상태를 확인하고(호출마다 3초 제한), 누르지 않았다면 바로 눌렀다.

| | 첫 구현 (#801) | 지금 (#803) |
|---|---|---|
| 위치 | 설치 훅 TypeScript 모듈 | 설치 스킬 문서의 한 단계 |
| 이미 별을 눌렀다 | 확인만 하고 끝 | 질문 단계를 건너뜀 |
| 누르지 않았다 | 묻지 않고 별을 누름 | 기존 질문으로 묻고, 고르면 누름 |
| 변경 크기 | +1,067줄 | +24줄 (#801 코드는 되돌림) |

머지되고 38분 뒤 되돌리기 PR #802를 열었다. 별을 누르는 일은 사용자 계정에 공개 기록을 남긴다. 누르지 않은 사람에게는 물어야 했는데, #801의 훅 코드에는 사용자에게 묻는 단계가 없었다. 묻는 일은 설치 스킬이 이미 Claude Code의 질문 도구로 하고 있었다. 질문은 스킬에 두고 확인 명령 하나만 더하는 편이 코드도 적고, 묻는 곳도 한 군데로 남는다.

그래서 #803은 스킬 문서의 그 단계 앞에 확인 하나만 넣었다.

```bash
gh api user/starred/Yeachan-Heo/oh-my-claudecode &>/dev/null
# 종료 코드 0: 이미 눌렀다. 질문 없이 다음 단계로
# 0이 아니면: 원래 질문을 띄운다
```

![머지된 oh-my-claudecode PR #803](/assets/img/posts/oh-my-claudecode-prs/pr803.webp)

#803에 #801을 되돌리는 변경까지 담아서 #802는 닫았다. 지금 OMC 설치 스킬의 마지막 단계에도 이 확인이 그대로 있다.

## 참고 자료

- [oh-my-claudecode 저장소](https://github.com/Yeachan-Heo/oh-my-claudecode)
- [#258 HUD 저장소·브랜치 표시](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/258), [#527 버전·업데이트 알림](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/527)
- [#801 자동 별](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/801), [#802 되돌리기](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/802), [#803 별 상태 먼저 확인](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/803)
- [Claude Code 상태 줄 설정](https://docs.anthropic.com/en/docs/claude-code/statusline)

## English summary

Four of my pull requests to oh-my-claudecode, a plugin for Claude Code, were merged. Two add things to its status line: the git repository name and branch, and the installed version with an update notice. The version and update check reads a cache file and makes no network call itself. The other two are about the GitHub star prompt in the `/omc-setup` skill. My first version starred the repository automatically when the user had not starred it. 38 minutes after the merge I opened a revert, and the final PR replaced the hook. The final change only checks the star status first and skips the question for people who already starred. Starring leaves a public record on the user's account, so the setup step still asks before starring.
