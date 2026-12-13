---
title: "배우는 중인 것"
date: 2026-12-30 09:00:00 +0900
categories: [Career, Essay]
tags: [essay]
hidden: true
description: "올해 끝자락에 처음 들어가 본 프로젝트들이 있다. Flink에서는 PR을 열면서 메일링 리스트에 논의 글을 보냈고, Paimon에서는 테스트 하나를 고쳤다. 아직 배우는 중인 것들을 적었다."
---

```text
JAR file does not exist: s3:/my-bucket/jobs/job.jar
```

`flink run`에 S3 경로를 주면 이렇게 끝난다. 슬래시 하나가 빠져 있다. 11월에 이 메시지를 따라가 Flink의 CLI 코드를 읽었다.

## 아홉 해 된 이슈

같은 요청이 2017년 4월에 이슈로 올라와 있었다. 2021년에 봇이 오래된 이슈로 표시한 뒤로는 움직임이 없었다.

고치려면 먼저 Flink가 잡을 내는 두 방식을 알아야 했다. Application Mode는 잡마다 클러스터를 새로 띄우고, 세션 클러스터는 떠 있는 클러스터 하나에 여러 잡을 낸다. 앞쪽은 Flink 1.19부터 원격 JAR를 받을 수 있었다. 뒤쪽의 `flink run`은 그대로였다.

그래서 CLI가 Application Mode와 같은 클래스로 JAR를 받게 하는 PR을 만들었다.

## 코드보다 먼저 보낸 글

Flink는 큰 변경을 FLIP이라는 설계 제안으로 먼저 논의한다. CLI 동작이 바뀌는 일이라 FLIP이 필요한지부터 정해야 했다.

그래서 11월 26일에 PR을 draft로 열고, 개발자 메일링 리스트에 [DISCUSS] 글을 보냈다. 이슈 담당도 요청했다. 이틀 뒤 draft를 풀었다. 비슷한 제안인 FLIP-613과는 받는 쪽이 서버와 CLI로 달라서 부딪히지 않는다고 PR 설명에 적었다.

Flink에서는 코드 리뷰보다 메일링 리스트 논의가 먼저였다.

## 테스트 하나

12월 12일에는 Paimon에 처음 PR을 보냈다. Python 클라이언트의 동시성 테스트가 sleep으로 타이밍을 맞추고 있었다. 이걸 barrier로 바꿔 매번 같은 순서로 돌게 했다. 그날 머지됐다.

Iceberg에서는 Kafka Connect 저장소가 이관되면서 닫힌 PR을 이어받아, 11월 20일에 Iceberg 본 저장소에 새 PR을 열었다. 이 PR은 아직 열려 있다.

## 배우는 방법은 같다

[배우는 법을 배운다](/posts/learning-how-to-learn/)에 적은 방법을 여기서도 쓴다. 새 도구는 혼자 익히고, 막히면 코드를 따라 들어간다. 익힌 것은 블로그에 적는다. Flink에서 배운 것도 [글](/posts/flink-cli-remote-jar/)로 남겼다.

Flink PR도 아직 열려 있다.
