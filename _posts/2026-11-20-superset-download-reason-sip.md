---
title: "Superset에 다운로드 사유를 남기자는 SIP-230 제안"
date: 2026-11-20 03:10:00 +0900
categories: [BI & Serving, Superset]
tags: [open-source, superset, sip, privacy, audit-log]
description: "개인정보가 든 테이블을 Superset에서 CSV로 내려받아도 다운로드 사유가 어디에도 남지 않는 문제를 짚고, 이를 해결하려는 제안과 투표 통과까지를 정리한다."
image:
  path: /assets/img/posts/superset-download-reason-sip/sip.webp
  alt: apache/superset SIP-230 이슈 화면
---

개인정보가 들어 있는 테이블을 Superset으로 보고 있다면 매달 비슷한 일이 생긴다.

1. 분석가가 12일에 고객 세그먼트 차트를 CSV로 내려받는다.
2. 다음 달 1일, 보안 담당자가 Action Log(누가 언제 무엇을 했는지 Superset이 남기는 기록)를 점검하다 그 다운로드를 본다. 무엇 때문에 받았는지는 어디에도 없다.
3. 보안 담당자가 분석가에게 묻는다. "12일에 고객 테이블 3만 건 받으셨던데 어디에 쓰셨어요?" 분석가는 티켓을 뒤져서 이틀 뒤에 답한다.
4. 그 답은 로그 옆에 따로 둔 스프레드시트에 붙여 넣는다. 감사 때 보여 줘야 하니까.

개인정보의 안전성 확보조치 기준 제8조(개정안 시행 전 현행 기준)는 접속기록을 점검하다 개인정보 다운로드가 발견되면 그 사유를 확인하라고 한다. Superset의 Action Log에는 누가, 어떤 차트나 쿼리 결과를, 언제 내려받았는지는 남는다. 왜 받았는지만 없다.

그래서 다운로드할 때 사유를 입력하게 하고, 그 사유를 기존 Action Log에 같이 남기는 기능을 만들었다. PR([#44499](https://github.com/apache/superset/pull/44499))은 2026년 9월에 올렸다. Superset의 기능 제안 절차인 SIP 투표는 2026년 12월에 통과했고, PR은 아직 머지되지 않은 채 코드 리뷰를 기다리고 있다.

![apache/superset SIP-230 이슈 화면](/assets/img/posts/superset-download-reason-sip/sip.webp)
_[SIP-230](https://github.com/apache/superset/issues/44512)_

## 기능은 작게, 저장은 있던 곳에

설정 하나(`REQUIRE_DOWNLOAD_REASON`, 기본값 꺼짐)로 켜고 끈다. 켜면 CSV나 XLSX를 받을 때 사유를 묻는 창이 뜬다. 취소하면 다운로드도 안 된다. JSON 내보내기는 묻지 않는다.

새 테이블이나 마이그레이션은 만들지 않았다. Superset의 이벤트 로거는 요청이 올 때마다 Action Log에 한 줄을 쓴다. 이때 요청의 쿼리스트링과 폼 값도 `logs.json`(Action Log를 담는 `logs` 테이블의 JSON 컬럼)에 같이 저장한다.

그래서 다운로드 요청에 `download_reason` 파라미터만 붙이면 된다. 사유가 `월간 이탈 분석`이면 그 문자열이 기존 다운로드 기록의 JSON 안에 그대로 남는다. 관리자는 Security → Action Log에서 원래 보던 화면 그대로 확인하면 된다.

다운로드가 일어나는 경로는 여럿이라, 경로마다 처리를 정했다. 표의 400은 요청이 잘못됐다며 서버가 거절하는 응답이다.

| 경로 | 처리 |
|---|---|
| 차트 데이터 API (csv, xlsx) | 설정이 켜져 있는데 사유가 없으면 400 |
| SQL Lab CSV, 스트리밍 CSV | 같음 |
| 대시보드 전체 Excel 내보내기 | 같음 |
| 예약 리포트(Alerts & Reports) | 실행기가 `Scheduled report: <이름> (id=<id>)`를 자동으로 붙임 |
| Explore의 화면 기준 CSV | 브라우저에서 바로 만들어 서버를 거치지 않으므로, 프런트엔드 로그 이벤트에 사유를 남김 |

예약 리포트도 같은 내보내기 API를 부른다. 자동 사유가 없으면 설정을 켜는 순간 예약 리포트가 전부 400으로 막히고, 막히지 않더라도 사람이 받은 것과 기계가 받은 것을 구분할 수 없다.

사유는 GET 요청 URL에도 실리기 때문에 255자로 제한했다.

## 리뷰어가 먼저 물은 건 코드가 아니었다

PR을 올린 날 리뷰어 한 명이 SIP를 열어 달라고 했다. 사용 사례를 더 알고 싶고, 왜 설정값이 아니라 새 기능 플래그로 만들었는지도 궁금하다며, PR에 `hold:sip!` 라벨을 붙였다. SIP가 끝날 때까지 머지를 멈춘다는 표시다. 처음 버전은 기능 플래그였다.

Superset에서 기능을 켜고 끄는 방법은 두 가지다. 기능 플래그는 `FEATURE_FLAGS`에 모아 둔 스위치로, 새 기능을 조금씩 켜 보다가 안정되면 없애는 용도다. 설정값은 운영자가 자기 환경에 맞게 계속 정해 두는 일반 설정 키다.

SIP(Superset Improvement Proposal)는 Superset에 새 기능이나 큰 변경을 넣기 전에 공개적으로 논의하는 문서다. 순서는 이렇다.

1. GitHub 이슈로 제안서를 올린다.
2. `dev@` 메일링 리스트에 제목이 [DISCUSS]로 시작하는 스레드를 열어 의견을 모은다.
3. 논의가 정리되면 [VOTE] 스레드를 열어 찬반 투표를 한다.

다음 날 [SIP-230](https://github.com/apache/superset/issues/44512)을 올렸다. 위에 적은 월말 점검 시나리오를 넣었다. 사유가 있으면 점검표가 어떻게 바뀌는지는 표로, 사고가 났을 때 90일치 다운로드 40건을 추려 내는 과정은 예시로 적었다.

메일링 리스트를 구독하고 [DISCUSS] 스레드를 열었다. 가장 큰 쟁점은 기능 플래그냐 설정값이냐였다. 사유를 묻고 확인하는 부분을 한곳에 모아 나중에 다른 기능도 쓸 수 있게 해 달라는 요청도 있었다.

스레드에서는 이건 언젠가 없앨 기능이 아니라 배포 정책이니 설정값이 맞다는 의견이 나왔다. 동의하고 `FEATURE_FLAGS`에서 빼서 일반 설정 키로 옮겼다. 설정을 읽는 곳도 백엔드 함수 하나(`is_download_reason_required()`)로 모았다.

## 투표는 두 번 연장한 끝에 통과했다

[VOTE] 스레드는 2026년 11월 7일에 열었다. 72시간이 지나도 binding +1(committer처럼 표가 결과에 반영되는 사람의 찬성표)은 하나였다. 반대는 없었지만 표가 모자랐다.

마감을 11월 20일로 미뤘고, 다시 12월 1일로 미뤘다. SIP 절차를 정한 SIP-0은 committer의 +1 세 표를 요구한다. 두 번째 연장 메일에는 지금 몇 표이고 몇 표가 더 필요한지를 그대로 적었다.

12월 1일(UTC)에 마감한 결과는 binding +1 네 표, non-binding +1 한 표였고 0과 -1은 없었다([결과 메일](https://lists.apache.org/thread/o4rlo37ypsq87j6ynnmhp6nyfwknlq6y)). 이 글을 고치는 시점에 PR에는 `hold:sip!` 라벨이 아직 남아 있고, 코드 리뷰도 받아야 한다.

## PR을 올린 직후에는 master CI를 고쳤다

PR의 CI가 빨갛게 나왔는데, 원인은 master에 있었다. 9월 22일(UTC) 새벽에 머지된 다른 PR이 `getClientErrorObject`를 쓰면서 import를 빠뜨렸고, 번역 템플릿(`messages.pot`)도 갱신이 안 돼 있었다.

두 개를 고치는 작은 PR([#44513](https://github.com/apache/superset/pull/44513))을 따로 올렸고, 같은 날 머지됐다. 그 뒤 원래 PR 브랜치에 master를 머지해 반영했다.

## English summary

I proposed an optional download reason for CSV and XLSX exports in Apache Superset. When the `REQUIRE_DOWNLOAD_REASON` setting is on, users must give a reason before downloading, and the reason is stored in the existing Action Log with no new table. Scheduled reports send an automatic reason so they keep working. Maintainers asked for a SIP first, so I wrote SIP-230, ran the discussion on the dev@ mailing list, and changed the feature flag to a config setting as agreed. After two deadline extensions, the SIP passed in December 2026 with four binding +1 votes, one non-binding +1 and no vetoes. The implementation PR still needs code review. Along the way I also fixed a broken master build in a separate PR.
