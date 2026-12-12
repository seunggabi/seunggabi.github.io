---
title: "고마운 리뷰어들"
date: 2026-12-25 09:00:00 +0900
categories: [Career, Essay]
tags: [essay]
hidden: true
description: "내 이름으로 머지된 PR에는 다른 사람들의 손이 들어 있다. 구멍을 더 찾아 준 메인테이너, PR을 닫으면서 할 일을 적어 준 커미터, 같은 버그를 겪고 테스트해 준 기여자들을 적었다."
---

Madhu94는 자기 PR을 닫았다.

Superset 대시보드를 편집 모드에서 저장하면 viewer 지정이 사라지는 버그였다. Madhu94는 같은 증상을 이슈로 올리고 고치는 PR도 열어 두었다가, 이 문제에 PR이 이미 있다는 댓글을 남기고 둘 다 닫았다.

그리고 내 [변경](/posts/superset-dashboard-viewers-on-save/)을 직접 테스트해 보고 맞다는 댓글을 남겼다. rusackas가 승인했고, sadpandajoe가 master에 머지했다.

## 구멍을 더 찾아 준 사람

PyAthena 메인테이너 laughingman7743은 내가 고친 경로 말고도 같은 종류의 구멍을 더 짚었다. `{a={b=1}}`처럼 중괄호만 겹친 MAP은 내 수정을 비껴가서 여전히 `None`이 됐다. 그는 같은 모양을 한 다른 값들까지 봤다. 그 PR 이야기는 [원인을 끝까지 따라가면](/posts/follow-the-cause/)에 적었다.

Airflow에 처음 머지된 PR은 TableauOperator 변경이었다. 커미터 josh-fell이 4시간쯤 뒤에 승인하고 머지했다. 첫 머지를 축하하는 댓글이 봇과 josh-fell에게서 하나씩 달렸다.

## Superset에서 만난 이름들

[마이크로초 epoch](/posts/superset-epoch-us/) PR은 올리고 9시간쯤 지나 리뷰어 한 명이 승인했다. 흩어진 튜플을 상수 하나로 모은 부분을 콕 집어, 포맷 목록이 다시 어긋나지 않게 막아 준다고 적어 줬다.

[API 키 화면](/posts/superset-api-key-scopes/) PR은 커미터 리뷰를 한 달 넘게 기다리던 PR이었다. 그사이 같은 버그를 만난 다른 기여자가 리뷰를 달았다. 창을 열 때마다 나가는 SQL을 직접 세어 97개라고 적어 줬다. 다음 날 사용자 권한을 한 번만 읽도록 고쳤고, 11월 21일에 머지됐다.

[64비트 정수 회귀 테스트](/posts/superset-bigint-regression-tests/) PR에서는 rusackas가 승인하면서 이슈에 최신 빌드로 확인해 달라는 댓글을 남겼다. 보고자 squalou는 같은 날 7.0.0rc3에서 해결됐다고 답했고, 이슈는 PR이 머지된 날 닫혔다.

[모달 드롭다운](/posts/superset-select-modal-footer/) PR에서는 리뷰어가 Done 버튼이 화면을 많이 바꾼다는 점을 짚었다. 보고된 겹침은 방향 변경만으로 해결되니 Done은 나누자는 의견이었고, 그대로 따랐다. Done은 다른 PR로 옮겨 12월 12일에 머지됐다.

PR 제목 옆에는 내 이름 하나만 뜬다. 스레드를 내리면 이름이 늘어난다.

## 고맙다고 적은 자리

11월 29일, viewer PR에 villebro의 리뷰를 부탁하는 댓글을 달았다. #38831로 viewer를 넣은 사람이라서다. 같은 댓글에 Madhu94에게 테스트해 줘서 고맙다고 적었다.
