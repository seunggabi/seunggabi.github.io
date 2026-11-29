---
title: "데이터 플랫폼 알람이 Slack까지 가는 길"
date: 2026-11-29 08:00:00 +0900
categories: [Data Quality, Observability]
tags: [cloudwatch, sns, lambda, slack, terraform, kafka, msk, kafka-connect, monitoring]
description: "무엇을 알람으로 볼지부터, lag와 디스크와 source 정지를 각각 어떻게 거는지, 알람이 Slack까지 어떤 길로 오는지, 기준값을 어디에 두는지까지 차례로 정리했다."
mermaid: true
image:
  path: /assets/img/posts/data-platform-alarms/thumb.webp
  alt: 알람이 지켜보는 커넥터, Kafka, Flink와 CloudWatch, Slack을 강조한 플랫폼 지도
---

플랫폼을 혼자 운영하니 알람이 울리면 매번 내가 열어 봐야 한다. 그래서 알람은 적을수록 좋고, 울린 알람은 다 의미가 있어야 한다. 그래서 CloudWatch 알람은 꼭 필요한 것만 둔다.

![알람이 지켜보는 커넥터, Kafka, Flink와 CloudWatch, Slack을 강조한 플랫폼 지도](/assets/img/posts/data-platform-alarms/map.webp){: width="1600" height="830" }
_[플랫폼 지도](/posts/data-platform-map/)에서 알람이 지켜보는 상자와 알람이 도착하는 곳을 밝혔다._

## 무엇을 알람으로 보나

데이터 플랫폼에서 사람이 바로 움직여야 하는 순간은 데이터가 늦거나 쌓이기 시작할 때다. 그래서 알람은 데이터가 늦어지는 신호를 중심으로 둔다. 자원 사용률이 높아도 데이터가 제때 흐르면 할 일이 없고, 데이터가 밀리면 다음에 볼 lag가 먼저 알려 준다. 대표적인 것은 아래와 같다.

| 알람 | 대상 |
|---|---|
| 브로커 디스크 | MSK 브로커 각각 |
| Iceberg sink lag | CDC 토픽을 Iceberg로 내리는 커넥터 |
| S3 sink lag | 로그 토픽을 S3로 내리는 커넥터 |
| Flink lag | Flink 잡 |
| source 정지 | MySQL CDC source 커넥터 |

## lag는 무엇이고 어떻게 거나

lag는 토픽에 들어온 레코드 중 컨슈머가 아직 읽지 못한 수다. 커넥터와 Flink 잡이 둘 다 Kafka 컨슈머라서 같은 지표로 볼 수 있다. 컨슈머 그룹 전체 lag는 모든 토픽의 파티션을 더한 값이라 평소에도 크게 출렁이므로, 커넥터마다 대표 토픽 하나에 건다.

기준값은 운영이 개발보다 높다. 같은 숫자를 쓰면 트래픽이 적은 개발에서는 영영 울리지 않거나, 트래픽이 많은 운영에서는 순간적인 밀림에도 계속 울린다. 평소 lag가 오르내리는 폭을 보고 정했고, 너무 자주 울리면 올린다.

CDC 토픽은 로그 토픽보다 기준이 낮다. 로그는 몇 분 늦어도 되지만, CDC 테이블은 서비스 데이터를 따라가야 해서 더 빨리 알아야 한다.

## 디스크는 왜 70%에서 보나

MSK 브로커 디스크는 늘릴 수만 있고 줄일 수 없으며, 늘리는 작업도 바로 끝나지 않는다. 디스크가 차면 브로커가 쓰기를 못 해 수집 전체가 멈춘다. 70%에서 알람을 받으면 디스크를 늘릴 시간이 남는다. 파티션이 고르게 퍼지지 않으면 한 대만 먼저 차므로 알람은 브로커마다 건다.

## lag로 못 잡는 멈춤도 있나

있다. CDC source 커넥터는 상태가 RUNNING이면서도 binlog를 더 읽지 않는 경우가 있다. source가 토픽에 아무것도 올리지 않으니, 뒤의 sink는 들어온 것을 다 처리해 lag가 0이다. lag 알람은 조용하고 데이터만 멈춘다.

그래서 source 쪽에는 일정 시간 레코드를 내지 않으면 울리는 정지 알람을 따로 둔다. 변경이 없는 새벽에도 헛알람이 나지 않게 기준 시간을 넉넉히 잡았다.

## 알람은 어떤 길로 Slack에 오나

```mermaid
flowchart LR
    CW["CloudWatch 알람"] --> SNS["SNS 토픽"]
    SNS --> L["Lambda"]
    L --> SL["Slack 채널"]
    SCH["주기 실행"] --> E["EMR 알람 Lambda"]
    E --> SL
```

CloudWatch 알람은 SNS 토픽으로 가고, 구독한 Lambda가 Slack에 보낸다. SNS가 넘기는 것은 원본 알람 JSON이라 Slack 웹훅이 받는 형식과 맞지 않는다. 게다가 거기에는 지표 이름과 기준값만 있고, 어느 커넥터인지, 어디를 봐야 하는지는 없다. 중간의 Lambda가 이것을 사람이 읽을 메시지로 바꾼다. MSK 알람 Lambda는 어느 브로커인지를, 공용 Slack 전송 Lambda는 환경과 알람 이름을 붙여 보낸다.

EMR은 지표 알람이 아니라 주기적으로 도는 Lambda로 본다. 이 구조는 [EMR 글](/posts/transient-emr-from-airflow/)에 따로 적었다.

## 기준값은 어디에 두나

알람, SNS 토픽, Lambda, IAM 권한은 Terraform 모듈로 관리한다. 알람 종류마다 모듈이 있고 환경별 기준값만 변수로 넘긴다. 콘솔에서 하나씩 만들면 개발과 운영 기준이 언제 어긋났는지 알 수 없다. 코드로 두면 기준을 바꿀 때 PR로 남고, 커넥터를 새로 만들 때 모듈 호출 몇 줄로 같은 알람이 붙는다.

## English summary

The platform keeps only a small number of CloudWatch alarms. They watch only places where data starts to lag or pile up: MSK broker disk, consumer lag of the sink connectors and the Flink job, and a stalled CDC source. Lag thresholds are set in records on one representative topic and are higher in production, because traffic differs. A stalled source needs its own alarm, since the connector can look RUNNING while sink lag stays at zero. I send alarms through SNS and a Lambda to Slack, because raw alarm JSON does not say which connector is behind, and I keep thresholds in Terraform so they stay in sync across environments.
