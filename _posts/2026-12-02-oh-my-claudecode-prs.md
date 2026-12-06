---
title: "oh-my-claudecode에 보낸 PR: 상태 줄 두 가지와 별 질문 건너뛰기"
date: 2026-12-02 04:30:00 +0900
categories: [AI & Tooling, Claude Code]
tags: [open-source, claude-code, typescript, cli, github]
description: "Claude Code 플러그인 oh-my-claudecode에 상태 줄의 저장소·브랜치 표시, 버전·업데이트 알림, 이미 별을 누른 사람에게는 별 질문을 건너뛰는 설치 단계를 보낸 PR 네 개가 머지됐다. 각 값을 어디서 읽는지, 별 질문을 어디에 두었는지 적었다."
image:
  path: /assets/img/posts/oh-my-claudecode-prs/thumb.webp
  alt: GitHub의 oh-my-claudecode 저장소 첫 화면
---

Claude Code 화면 맨 아래에는 상태 줄(statusline)이 있다. Claude Code가 설정된 명령을 실행하고, 그 명령이 출력한 글을 그대로 보여 주는 자리다. 플러그인 [oh-my-claudecode](https://github.com/Yeachan-Heo/oh-my-claudecode)를 깔면 여기에 HUD라는 상태 화면이 뜬다. 아래는 [내 첫 PR](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/258)을 실제로 돌려 볼 때 나온 HUD다.

```text
~/seunggabi/pr/oh-my-claudecode | repo:oh-my-claudecode | branch:feat/hud-git-info
[OMC] | 5h:9%(3h1m) wk:30%(2d20h) | thinking | session:0m | ctx:18%
```

윗줄의 `repo:`와 `branch:`가 그 PR로 들어갔다. 지금은 아랫줄 `[OMC]` 안에 설치된 버전이, 그 뒤에 업데이트 알림이 붙는데, 이것도 내 PR이다.

## oh-my-claudecode는 무엇인가

[oh-my-claudecode](https://github.com/Yeachan-Heo/oh-my-claudecode)(OMC)는 Claude Code 위에 얹는 플러그인이다. 계획, 구현, 리뷰 같은 역할의 에이전트와 스킬을 묶어 두고 일을 나눠 맡긴다. 2026년 12월 기준으로 별이 4만 개를 넘었다. HUD에는 컨텍스트 사용률, 돌고 있는 에이전트 수, 사용량 한도 같은 값이 나온다.

![GitHub의 oh-my-claudecode 저장소](/assets/img/posts/oh-my-claudecode-prs/repo.webp)

2026년 2월에 이 저장소에 보낸 PR 네 개가 머지됐다. 둘은 HUD, 둘은 설치 스킬 `/omc-setup`의 마지막 단계에 관한 것이다.

| PR | 내용 |
|---|---|
| [#258](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/258) | HUD에 저장소 이름과 브랜치 표시 |
| [#527](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/527) | HUD에 OMC 버전과 업데이트 알림 표시 |
| [#801](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/801), [#803](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/803) | 설치 마지막의 GitHub 별 질문을, 이미 별을 누른 사람에게는 건너뛰기 |

## 저장소와 브랜치를 HUD에 어떻게 띄웠나

저장소를 여러 개 오가며 Claude Code를 띄우면, 지금 창이 어느 저장소의 어느 브랜치인지 헷갈린다. 이 불편을 이슈 [#257](https://github.com/Yeachan-Heo/oh-my-claudecode/issues/257)에 적고 [#258](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/258)에서 HUD 요소 두 개를 더했다.

| 요소 | 값을 얻는 명령 |
|---|---|
| `gitRepo` | `git remote get-url origin`의 마지막 경로에서 `.git`을 뗀 이름 |
| `gitBranch` | `git branch --show-current` |

원격 주소는 `https://github.com/user/repo.git`과 `git@github.com:user/repo.git` 두 모양이 있어서 둘 다 처리했다. git 저장소가 아니거나 명령이 실패하면 그 요소는 그리지 않는다. 경로, 저장소, 브랜치는 `[OMC]`로 시작하는 줄 위에 한 줄로 따로 모았다.

PR을 올리자 메인테이너가 이 요소들을 켜고 끌 수 있게 해 달라고 했다. 켜고 끄는 값을 어디에 둘지가 다음 문제였다. 원래 HUD 설정은 `~/.claude/.omc/hud-config.json`이라는 별도 파일에만 있었는데, 이슈 [#257](https://github.com/Yeachan-Heo/oh-my-claudecode/issues/257)에 적었듯 따로 찾아 열기가 번거로웠다. Claude Code 설정 파일 `~/.claude/settings.json`의 `omcHud` 키를 먼저 읽고, 없으면 예전 파일, 그것도 없으면 기본값을 쓰게 했다. 예전 파일을 쓰던 사람은 아무것도 바꾸지 않아도 된다.

```json
{
  "omcHud": {
    "elements": { "cwd": true, "gitRepo": true, "gitBranch": true }
  }
}
```

메인테이너는 실제로 돌려 봤는지도 물었다. 켰을 때와 껐을 때의 HUD를 그대로 복사해 댓글로 달았다. 맨 위의 두 줄이 그때 켠 화면이다(비용 항목은 뺐다). 테스트는 `git.test.ts` 18개, `state.test.ts` 8개를 새로 만들고 `defaults.test.ts`에 14개를 더했다. PR을 연 지 5시간 20분쯤 뒤에 머지됐다.

## 버전과 업데이트 알림은 어디서 오나

[#527](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/527)은 HUD 맨 앞의 `[OMC]`에 설치된 버전을 붙이고, 새 버전이 있으면 업데이트 명령까지 보여 준다.

```text
[OMC#4.1.10]
[OMC#4.1.10] -> 4.2.0 omc update
```

버전은 설치된 패키지에서 읽는다. 새 버전이 있는지는 HUD가 직접 묻지 않는다. OMC의 업데이트 확인 기능이 남겨 둔 `~/.omc/update-check.json`을 읽어서, 이 파일에 새 버전이 적혀 있고 그 버전이 설치된 버전과 다를 때만 알림을 붙인다. 파일이 없거나 깨져 있으면 버전만 그린다. 그래서 이 부분은 네트워크 요청 없이 파일 하나만 읽는다.

같은 PR에서 CI 설정도 하나 고쳤다. PR 검사 워크플로는 PR에 라벨과 댓글을 다는데, 포크에서 온 PR에는 그 쓰기 권한이 없어 검사가 실패했다. PR의 head 저장소가 원래 저장소와 다르면 쓰기 단계를 건너뛰게 했다.

## 별 질문은 어디에 둬야 하나

`/omc-setup`은 마지막에 GitHub 별을 눌러 줄지 묻는다. 이미 별을 누른 사람도 매번 이 질문을 받았다.

처음 낸 [#801](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/801)은 설치 때 실행되는 TypeScript 훅에서 `gh api`로 별 상태를 확인했다. 그런데 이 훅에는 사용자에게 묻는 단계가 없어서, 별을 누르지 않은 사람에게는 묻지 않고 바로 별을 눌렀다. 별은 사용자 계정에 공개로 남는다. 머지되고 38분 뒤 되돌리기 PR [#802](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/802)를 열었다. 그 뒤 질문을 살린 [#803](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/803)에 되돌리기를 함께 넣고 [#802](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/802)는 닫았다.

묻는 일은 이미 설치 스킬이 Claude Code의 질문 도구로 하고 있었다. 질문은 그대로 스킬에 두고, 그 앞에 확인 하나만 넣으면 됐다. [#803](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/803)은 스킬 문서의 그 단계에 이 명령을 더했다.

```bash
gh api user/starred/Yeachan-Heo/oh-my-claudecode &>/dev/null
# 종료 코드 0: 이미 눌렀다. 질문 없이 다음 단계로
# 0이 아니면: 원래 질문을 띄운다
```

![머지된 oh-my-claudecode PR #803](/assets/img/posts/oh-my-claudecode-prs/pr803.webp)

[#803](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/803)은 문서에 24줄을 더하고, [#801](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/801)이 더한 1,067줄(훅, 테스트, package-lock)을 되돌렸다. 지금 OMC 설치 스킬의 마지막 단계에도 이 확인이 그대로 있다.

## 참고 자료

- [oh-my-claudecode 저장소](https://github.com/Yeachan-Heo/oh-my-claudecode)
- [#258 HUD 저장소·브랜치 표시](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/258), [#527 버전·업데이트 알림](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/527)
- [#801 자동 별](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/801), [#802 되돌리기](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/802), [#803 별 상태 먼저 확인](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/803)
- [Claude Code 상태 줄 설정](https://docs.anthropic.com/en/docs/claude-code/statusline)

## English summary

Four of my pull requests to oh-my-claudecode, a plugin for Claude Code, were merged. Two add things to its status line: the git repository name and branch, and the installed version with an update notice. The update notice reads a cache file, so this part makes no network call. The other two are about the GitHub star question at the end of the `/omc-setup` skill. People who had already starred the repository were asked again. My first fix was a hook that starred the repository without asking, so I reverted it. The final change keeps the question in the skill and only checks the star status before asking, because starring leaves a public record on the user's account.
