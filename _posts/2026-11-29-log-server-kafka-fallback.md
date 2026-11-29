---
title: "Kafka가 멈춰도 앱 로그를 받는 수집 서버"
date: 2026-11-29 07:40:00 +0900
categories: [Streaming, Kafka]
tags: [kafka, avro, schema-registry, spring-boot, kotlin, log-pipeline, alb]
description: "앱 로그를 왜 서버가 대신 받는지부터, 몇 대로 얼마나 받는지, Kafka에 어떤 모양으로 넣는지, Kafka가 멈추면 로그를 어떻게 지키는지까지 차례로 정리했다."
mermaid: true
image:
  path: /assets/img/posts/log-server-kafka-fallback/thumb.webp
  alt: 수집 서버와 Kafka, Schema Registry, S3 원본을 강조한 플랫폼 지도
---

앱에서 버튼을 누르거나 화면을 열 때마다 이벤트 로그가 생긴다. 이 로그는 하루 수백만 건이고, Kafka를 거쳐 레이크에 쌓인다. 숫자는 실제 값이 아니라 규모를 짐작할 수 있게 바꾼 예시다. 그 앞에서 로그를 받아 Kafka에 넣는 것이 수집 서버다. 여기서 잃은 로그는 뒤에서 되살릴 방법이 없다.

![수집 서버와 Kafka, Schema Registry, S3 원본을 강조한 플랫폼 지도](/assets/img/posts/log-server-kafka-fallback/map.webp){: width="1600" height="420" }
_[플랫폼 지도](/posts/data-platform-map/)의 맨 윗줄 수집 칸과 그 뒤로 이어지는 상자들이다._

## 앱은 왜 Kafka에 바로 쓰지 않나

Kafka 클라이언트를 앱에 넣으면 브로커 주소와 인증 정보를 사용자 기기에 심어야 하고, 브로커를 인터넷에 열어야 한다. 앱 버전이 여러 개 깔려 있으면 Kafka 설정을 바꾸기도 어렵다. 그래서 앱은 평범한 HTTP로 로그를 보내고, 인터넷용 ALB 뒤의 수집 서버가 받아 Kafka에 넣는다. Kafka는 내부망에만 있다.

## 몇 대로, 얼마나 받나

| 항목 | 값 |
|---|---|
| 서버 | Spring Boot·Kotlin, 여러 가용 영역에 나눠 둔 서버 |
| 요청 | 시간당 수만 건 |
| 적재 | 하루 수백만 건 |
| CPU | 평소에는 거의 놀고, 몰릴 때만 튄다 |

요청 수보다 적재 건수가 몇 배 많다. 앱이 이벤트를 모아 한 번에 보내서 요청 하나에 여러 건이 들어 있다. 이벤트마다 요청을 보내면 모바일은 배터리와 네트워크를 더 쓰고, 서버는 요청 수만큼 연결을 받아야 한다.

평소 CPU는 거의 놀다가 트래픽이 몰리는 순간에만 튄다. 서버 크기는 평균이 아니라 몰릴 때를 기준으로 잡았다.

## 수집 서버는 왜 이중화했나

수집 서버가 멈추면 그동안 앱이 보낸 로그는 받을 곳이 없어 그대로 사라진다. 뒤쪽 구성요소는 멈춰도 Kafka와 S3에 원본이 남아 따라잡을 수 있지만, 수집 서버는 그렇지 않다. 그래서 수집 서버는 서로 다른 가용 영역에 나눠 두고, 한쪽이 죽어도 ALB가 남은 쪽으로 보낸다.

## Kafka에는 어떤 모양으로 넣나

서버는 받은 이벤트를 Avro로 직렬화해 Kafka 토픽에 넣는다. Avro는 스키마를 레코드마다 싣지 않고 Schema Registry에 한 번 등록한 뒤 ID만 붙인다. 직렬화기는 처음 쓰는 스키마의 ID를 받아 오면 프로세스 안에 캐시해서, 이미 떠 있는 서버는 Registry가 잠깐 멈춰도 계속 쓴다.

## Kafka에 안전하게 쓰려면

프로듀서는 `acks=all`, 멱등 프로듀서, lz4 압축으로 둔다. `acks=all`은 리더가 자신을 따라오고 있는 복제본(ISR) 전부에 쓴 뒤에 성공을 돌려준다. 최소 복제본 수(`min.insync.replicas`)를 2로 두면 브로커 하나가 죽어도 이미 성공한 로그는 남는다. 멱등 프로듀서는 재시도 때문에 같은 레코드가 두 번 쓰이는 것을 브로커에서 막는다. 로그 한 건은 작고 비슷한 필드가 반복돼서, 배치로 묶어 압축하면 브로커로 보내는 양이 크게 준다.

## Kafka가 응답하지 않으면

여기까지는 Kafka가 살아 있을 때 이야기다. Kafka가 응답하지 않으면 프로듀서는 버퍼에 레코드를 쌓아 두고 재시도한다. 버퍼가 차면 `send()`가 `max.block.ms`만큼 요청 스레드를 묶고, 재시도가 `delivery.timeout.ms`를 넘기면 콜백에 실패가 오면서 그 레코드는 버려진다. 앱 요청이 느려지거나 로그가 사라지는 둘 중 하나다.

그래서 `max.block.ms`와 `delivery.timeout.ms`를 몇 초로 줄여, Kafka가 응답하지 않으면 요청이 오래 묶이지 않고 바로 실패가 오게 했다. 실패한 레코드는 서버 로컬 디스크의 파일에 적고, 앱에는 Kafka나 파일 중 한 곳에 쓴 뒤 성공을 돌려준다. Kafka가 돌아오면 파일을 읽어 다시 보낸 뒤 지운다. 실패한 레코드를 메모리에 쥐고 더 기다리면 서버가 재시작될 때 같이 사라지므로 디스크로 옮긴다.

```mermaid
flowchart LR
    APP["앱 · 웹"] --> ALB --> S["수집 서버"]
    S -->|"평소"| K["Kafka"]
    S -->|"전송 실패"| F["로컬 파일"]
    F -->|"Kafka 복구 후 재전송"| K
    K --> SINK["S3 sink · Flink"]
```

## 다시 보내면 중복은 없나

생길 수 있다. 실패 콜백을 받은 레코드가 실제로는 브로커에 쓰여 있었다면, 다시 보낼 때 같은 이벤트가 두 번 들어간다. 멱등 프로듀서는 같은 프로듀서의 재시도만 알아보고, 파일에서 꺼내 다시 보내는 것은 새 레코드로 본다. 이 중복은 수집 단계에서 막지 않는다. 수집 서버는 빨리 받고 잃지 않는 데만 집중하고, 중복은 뒤의 배치에서 처리한다.

## 뒤가 밀리는 건 어떻게 아나

수집 서버 뒤에서 로그 토픽을 S3로 내리는 sink 커넥터와 Flink 잡은 컨슈머 lag 알람이 지켜본다. 기준값은 [알람 글](/posts/data-platform-alarms/)에 적었다. 수집 서버 자체는 OpenTelemetry Java agent로 트레이스를 남겨서, 응답이 늦거나 오류가 나면 어느 요청에서 늦었는지 바로 찾는다.

## English summary

Apps send event logs over HTTP to servers behind an ALB, so Kafka never has to be open to the internet. They receive millions of events a day, several per request. The servers write Avro to Kafka with acks=all, an idempotent producer and lz4. I made this component redundant first, because logs sent while it is down are lost for good. If a send to Kafka fails, the server writes the record to a local file and sends it again later. I used disk, not memory, because a restart would lose anything held in memory.
