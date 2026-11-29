---
title: "혼자 운영하는 데이터 플랫폼의 개발 자동화"
date: 2026-11-29 08:30:00 +0900
categories: [AI & Tooling, Automation]
tags: [github-actions, claude-code, ci, code-review, slack, notion, monorepo, automation]
description: "요청이 Slack으로 들어와 티켓이 되고, Claude Code 커맨드와 SQL 예시로 코드가 되고, PR마다 테스트와 AI 리뷰를 거쳐 릴리스되고, 매주 점검받기까지. 일이 흘러가는 순서대로 자동화한 단계를 정리했다."
mermaid: true
image:
  path: /assets/img/posts/solo-data-team-automation/thumb.webp
  alt: GitHub Actions, Claude Code, Slack 요청 봇, core 라이브러리를 강조한 플랫폼 지도
---

데이터 플랫폼 저장소에는 일주일에 PR이 수십 개 머지되고, GitHub Actions 워크플로는 수천 번 돈다. 숫자는 실제 값이 아니라 규모를 짐작할 수 있게 바꾼 예시다. 플랫폼은 혼자 운영한다. 이 글은 요청 하나가 들어와 배포되기까지 거치는 단계를 순서대로 따라가며, 각 단계에서 사람 손을 어떻게 덜었는지 적었다.

![GitHub Actions, Claude Code, Slack 요청 봇, core 라이브러리를 강조한 플랫폼 지도](/assets/img/posts/solo-data-team-automation/map.webp){: width="1600" height="390" }
_[플랫폼 지도](/posts/data-platform-map/)에서 개발·운영 도구를 모은 띠다._

```mermaid
flowchart LR
    SL["Slack 요청"] --> BOT["Slack 요청 봇 봇"] --> T["Notion 티켓"]
    T --> CC["Claude Code 커맨드"]
    KB["검증한 SQL 예시"] -.-> CC
    CC --> PR["PR"]
    PR --> CI["테스트 · AI 리뷰"]
    CI --> M["머지"] --> REL["릴리스 브랜치 승격"]
```

## 요청은 어디로 들어오나

데이터 요청은 대부분 Slack으로 온다. 대화 중에 던진 요청은 스크롤이 올라가면 묻힌다. Node.js와 Slack Bolt로 만든 봇이 요청 메시지를 Notion Backlog 티켓으로 만든다. 요청자는 Slack에서 하던 대로 말하고, 나는 Notion 티켓 목록만 본다.

## 티켓은 어떻게 코드가 되나

저장소에는 Claude Code 커맨드가 여러 개 있다. 티켓을 읽고 브랜치와 PR을 만드는 일, 요청받은 데이터를 SQL로 뽑는 일, 장애가 났을 때 로그와 지표를 모아 원인을 좁히는 일을 커맨드로 정해 두었다. 같은 종류의 일을 매번 같은 순서로 하게 된다.

SQL을 뽑을 때는 지식베이스를 같이 준다. 테이블 이름만 주면 모델은 조인 키나 상태 코드의 뜻을 추측한다. 그래서 실제로 맞았던 SQL 수십 개를 예시로 모아 두고, 모델이 같은 테이블을 같은 방식으로 읽게 한다. 새 요청을 처리하고 결과가 맞으면 그 SQL을 예시에 더한다.

## 코드는 어디에 두나

수집 서버, 통계 API, Flink와 Spark 잡, Airflow DAG, Terraform, Slack 봇, Claude Code 커맨드가 모두 한 저장소에 디렉터리로 나뉘어 있다. 로그 이벤트에 필드 하나를 더하면 수집 서버, Flink 잡, Spark 마트가 같이 바뀐다. 저장소가 따로면 PR 세 개를 순서 맞춰 머지해야 하지만, 한 저장소면 PR 하나에서 같이 바뀌고 CI도 한 번에 돈다. 변경 하나가 여러 구성요소에 걸치는 일이 많아서 저장소를 나누지 않았다.

Kotlin 서비스들은 Gradle 멀티모듈로 묶여 공용 core 모듈의 이벤트 모델과 직렬화 코드를 같이 쓴다. 이벤트 정의가 한 곳에만 있으니 필드를 바꿀 때 고칠 곳도 하나다.

## PR은 누가 보나

워크플로 여러 개가 도는데, PR이 열리면 바뀐 디렉터리에 맞는 테스트와 AI 코드 리뷰가 돈다. 내가 빠뜨린 null 처리나 잘못 쓴 컬럼 이름은 AI 리뷰가 머지 전에 먼저 짚는다.

## 머지한 다음은

머지된 변경은 릴리스 브랜치로 승격하는 워크플로가 배포 쪽으로 넘긴다. 배포 결과는 알림 API를 거쳐 Slack으로 온다. 워크플로 실패는 드물고, 실패 알림이 오면 바로 열어 본다.

## 업그레이드는 누가 챙기나

주간 점검 워크플로가 구성요소마다 쓰는 라이브러리와 런타임의 버전과 보안 현황을 모은다. 업그레이드는 급한 일에 밀리기 쉬워서, 같은 형식으로 주기적으로 받아 본다. [플랫폼 지도](/posts/data-platform-map/)도 주기적으로 다시 그린다.

## English summary

I run the data platform alone, and dozens of pull requests a week are merged into its repository. A Slack bot turns requests into Notion tickets. Claude Code commands turn tickets into branches, pull requests and SQL, and dozens of verified SQL examples keep the model reading tables the right way. Every component lives in one repository, because a single change often touches the collection server, the Flink job and the Spark marts together. GitHub Actions runs tests and an AI review on every pull request, so every change is checked before merge.
