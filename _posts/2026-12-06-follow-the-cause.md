---
title: "원인을 끝까지 따라가면"
date: 2026-12-06 10:45:00 +0900
categories: [Career, Essay]
tags: [essay]
hidden: true
description: "막힌 문제의 원인이 오픈소스 코드에 있을 때, 내 쪽에서 우회하지 않고 그 자리에서 고친 기록."
---

Superset 차트에서 MAP 컬럼 값 일부가 NULL로 나왔다. 같은 테이블인데 어떤 행은 값이 보이고 어떤 행은 비어 있었다.

데이터가 파이프라인 어딘가에서 빠졌다고 생각했다. 그래서 Kafka, Flink, Iceberg 순서로 데이터를 따라갔다. 한참을 디버깅했는데 데이터는 전부 멀쩡했다. Athena도 값을 제대로 돌려주고 있었다.

값을 버리고 있던 건 Superset이 Athena에 붙을 때 쓰는 드라이버 [PyAthena](/posts/pyathena-complex-types/)였다. 파싱하기 어려운 값을 만나면 `None`을 돌려줬고, 화면에서는 그게 NULL로 보였다.

## 내 코드 밖에서 끝나는 길

혼자 데이터 팀을 하다 보면 원인을 따라간 길이 내 코드 밖에서 끝날 때가 있다. 내가 짠 잡과 설정을 다 뒤져도 이상한 데가 없고, 마지막에 남는 건 남이 만든 라이브러리다.

그 자리에서 고를 수 있는 건 둘이다. 내 쪽에 우회로를 만들거나, 그 코드를 고치거나. 나는 고치는 편이다. 원인이 거기 있으니 고칠 곳도 거기다.

PyAthena에는 파싱을 포기하는 경로에서 `None` 대신 원래 문자열을 돌려주게 하는 PR([#763](https://github.com/pyathena-dev/PyAthena/pull/763))을 올렸다. 코드에는 "문자열로 두겠다"는 주석이 이미 달려 있었는데, 코드는 그렇게 하지 않고 있었다.

## 우회로가 있던 자리

Superset에서 [마이크로초 정수 컬럼](/posts/superset-epoch-us/)으로 시계열 차트를 만들었을 때도 비슷했다. Datetime format에서 고를 수 있는 값이 초와 밀리초뿐이라 시간 필터가 깨졌다.

이때는 우회로가 두 개 있었다. 하나는 Datetime format을 비워 두는 방법인데, 쿼리가 타입 불일치로 바로 실패했다. 다른 하나는 계산 컬럼이었다. 차트는 나왔지만 WHERE 절의 원본 컬럼에 함수가 씌워졌다. Athena는 스캔한 만큼 비용이 나간다. 읽지 않아도 될 파일까지 읽는 우회를 그냥 둘 수는 없었다.

그래서 `epoch_us`를 추가하는 PR([#44500](https://github.com/apache/superset/pull/44500))을 올렸다. `epoch_ms`를 처리하는 곳을 전부 찾아 같은 방식으로 넣었다. 그러다 보니 같은 튜플이 여러 파일에 따로 적혀 있어서 상수 하나로 모았다. 올린 지 여드레 만인 2026년 9월 29일에 머지됐다.

## 리뷰에서 배운 구멍

원인을 찾았다고 내가 다 본 건 아니었다. PyAthena PR에서 메인테이너가 같은 종류의 구멍을 네 개 더 찾아 줬다.

그중 하나가 가장 무거웠다. 일부 키만 검사에 걸리면 그 키만 조용히 빠진 dict가 나왔다. `None`은 뭔가 이상하다는 티라도 나지만, 일부만 남은 dict는 멀쩡해 보인다. 나는 그 경우를 생각하지 못했다.

지적 네 개는 다음 날 커밋 하나로 반영했다. 결과가 완전히 파싱된 값이거나 손대지 않은 원래 문자열, 둘 중 하나만 되도록 규칙을 바꿨다. PR은 올린 지 하루 만인 2026년 9월 2일에 머지됐다. 시간으로는 앞의 Superset PR보다 먼저다.

내 문제를 고치러 갔다가 나보다 그 코드를 오래 본 사람에게 내가 놓친 걸 배웠다. 회사에는 같은 일을 하는 사람이 없으니, 이런 지적은 코드가 사는 곳에 가야 받을 수 있다.

## 닫힌 PR 다음

[Iceberg Kafka Connect](/posts/iceberg-kafka-connect-mixed-case/) 싱크 태스크가 `NullPointerException` 한 줄을 남기고 죽은 적이 있다. 어느 테이블, 어느 컬럼인지는 로그에 없었다. 파고들어 보니 대문자가 섞인 이름이 원인이었다.

databricks 저장소에 고친 PR([#349](https://github.com/databricks/iceberg-kafka-connect/pull/349))을 올렸다가 그날 닫았다. 저장소는 더 이상 관리되지 않았고, 코드는 Apache Iceberg 프로젝트로 옮겨 가 있었다.

거기서 멈출 수도 있었다. 대신 `apache/iceberg` main을 열어 봤더니 반만 고쳐져 있었다. NPE는 사라졌지만 식별자 컬럼 조회는 여전히 대소문자 옵션을 타지 않았다. 그 부분을 새 저장소에 다시 올렸다. 이번에는 새 옵션을 만들지 않고, 이미 있는 옵션이 식별자 컬럼에도 적용되게 했다.

## 고친 자리에 남는 것

내 쪽에서 우회하면 그 우회는 내 저장소에만 남는다. 다음에 같은 문제를 만난 사람은 처음부터 다시 따라가야 한다.

원래 프로젝트에서 고치면 다른 사람이 그 자리를 지나간다. Airflow 스케줄러가 [queued run에서 멈추던 문제](/posts/airflow-max-active-runs-deadlock/)로 올린 PR([#77604](https://github.com/apache/airflow/pull/77604))에는 일주일 뒤 다른 사용자가 다른 버전에서 비슷한 현상을 봤다는 댓글을 남겼다. Spark에 [`config(map)`](/posts/spark-session-config-map/)이 들어가고([#37478](https://github.com/apache/spark/pull/37478)) 나흘 뒤에는 PySpark에도 같은 기능이 들어갔다([SPARK-40202](https://issues.apache.org/jira/browse/SPARK-40202)).

[말할 자격](/posts/right-to-speak/)에 모자라면 배운다고 적었다. 내가 배우는 길은 대개 이렇게 원인을 따라가는 쪽이다.

Iceberg에 다시 올린 [#19042](https://github.com/apache/iceberg/pull/19042)는 11월 20일에 올렸고, 아직 리뷰를 기다리고 있다.
