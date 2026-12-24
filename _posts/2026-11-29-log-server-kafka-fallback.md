---
title: "Kafka가 멈춰도 앱 로그를 받는 수집 서버"
date: 2026-11-29 07:40:00 +0900
categories: [Streaming, Kafka]
tags: [kafka, schema-evolution, java, kotlin, aws]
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

Kafka 클라이언트를 앱에 넣으면 브로커 주소와 인증 정보를 사용자 기기에 심어야 한다. 브로커도 인터넷에 열어야 한다. 앱 버전이 여러 개 깔려 있으면 Kafka 설정을 바꾸기도 어렵다.

그래서 앱은 평범한 HTTP로 로그를 보낸다. 인터넷용 ALB(요청을 여러 서버에 나눠 주는 AWS 로드 밸런서) 뒤의 수집 서버가 받아 Kafka에 넣는다. Kafka는 내부망에만 있다.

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

수집 서버가 멈추면 그동안 앱이 보낸 로그는 받을 곳이 없어 그대로 사라진다. 뒤쪽 구성요소는 멈춰도 Kafka와 S3에 원본이 남아 따라잡을 수 있다. 수집 서버는 그렇지 않다.

그래서 수집 서버는 서로 다른 가용 영역(같은 리전 안에서 전원과 네트워크가 따로 떨어진 데이터센터 묶음)에 나눠 둔다. 한쪽이 죽어도 ALB가 남은 쪽으로 보낸다.

## Kafka에는 어떤 모양으로 넣나

서버는 받은 이벤트를 Avro(스키마를 따로 두고 값만 바이트로 담는 직렬화 형식)로 직렬화해 Kafka 토픽에 넣는다. 스키마는 레코드마다 싣지 않는다. Schema Registry(스키마를 버전별로 보관하는 서버)에 한 번 등록하고, 레코드에는 그 스키마 ID만 붙인다.

직렬화기(객체를 바이트로 바꾸는 라이브러리)는 처음 쓰는 스키마의 ID를 받아 오면 프로세스 안에 캐시하고, 그다음부터는 Registry에 묻지 않는다. 그래서 이미 떠 있는 서버는 Registry가 잠깐 멈춰도 계속 쓴다.

## Kafka에 안전하게 쓰려면

프로듀서는 `acks=all`, 멱등 프로듀서, lz4 압축으로 둔다. 차례로 성공한 로그를 잃지 않기, 같은 로그를 두 번 쓰지 않기, 보내는 양 줄이기를 맡는다.

Kafka 파티션마다 쓰기를 먼저 받는 리더 복제본이 있고, 나머지 복제본이 리더를 따라 복사한다. `acks=all`이면 리더는 ISR(리더를 제때 따라오고 있는 복제본 묶음) 전부가 레코드를 받은 뒤에야 성공을 돌려준다.

다만 ISR이 리더 하나로 줄면 리더 혼자 받고도 성공이 된다. 그래서 최소 복제본 수(`min.insync.replicas`)를 2로 둔다. ISR이 2보다 적으면 브로커가 `acks=all` 쓰기를 거절한다. 성공한 로그는 늘 두 복제본 이상에 있으니, 브로커 하나가 죽어도 남는다.

멱등 프로듀서(브로커가 프로듀서의 재시도를 알아보고 한 번만 쓰는 기능)는 재시도로 생기는 중복을 막는다. 프로듀서가 레코드에 순번을 붙여 보내고, 브로커는 이미 받은 순번이면 다시 쓰지 않는다. 브로커가 쓴 뒤 응답만 사라져 프로듀서가 다시 보낸 경우가 여기서 걸러진다.

로그 한 건은 작고 비슷한 필드가 반복된다. 그래서 배치로 묶어 압축하면 브로커로 보내는 양이 크게 준다.

## Kafka가 응답하지 않으면

여기까지는 Kafka가 살아 있을 때 이야기다. `send()`는 레코드를 바로 보내지 않고 프로듀서 메모리의 버퍼에 넣은 뒤 돌아온다. 전송은 백그라운드 스레드가 하고, 결과는 콜백으로 온다.

Kafka가 응답하지 않으면 버퍼에 레코드가 쌓이고 재시도가 이어진다. 그러면 두 가지 일이 생긴다.

- 버퍼가 차거나 메타데이터를 받지 못하면 `send()`가 기다리고, 그동안 요청 스레드가 묶인다. 이 기다림의 상한이 `max.block.ms`다.
- 재시도를 포함해 레코드 하나의 성공이나 실패가 정해지기까지의 상한이 `delivery.timeout.ms`다. 넘으면 콜백에 실패가 오고 그 레코드는 버려진다.

결국 앱 요청이 느려지거나 로그가 사라지는 둘 중 하나다.

그래서 `max.block.ms`와 `delivery.timeout.ms`를 몇 초로 줄였다. `delivery.timeout.ms`는 `linger.ms`와 `request.timeout.ms`의 합보다 작을 수 없어 `request.timeout.ms`도 함께 맞춰야 한다. Kafka가 응답하지 않으면 요청이 오래 묶이지 않고 바로 실패가 온다. 실패한 레코드는 서버 로컬 디스크의 파일에 적는다. 앱에는 Kafka나 파일 중 한 곳에 쓴 뒤 성공을 돌려준다. Kafka가 돌아오면 파일을 읽어 다시 보낸 뒤 지운다.

실패한 레코드를 메모리에 쥐고 더 기다리면 서버가 재시작될 때 같이 사라지므로 디스크로 옮긴다.

```mermaid
flowchart LR
    APP["앱 · 웹"] --> ALB --> S["수집 서버"]
    S -->|"평소"| K["Kafka"]
    S -->|"전송 실패"| F["로컬 파일"]
    F -->|"Kafka 복구 후 재전송"| K
    K --> SINK["S3 sink · Flink"]
```

## 다시 보내면 중복은 없나

생길 수 있다. 실패 콜백을 받은 레코드가 실제로는 브로커에 쓰여 있었다면, 다시 보낼 때 같은 이벤트가 두 번 들어간다.

멱등 프로듀서로는 이 중복을 못 막는다. 멱등 프로듀서는 같은 프로듀서가 버퍼 안의 레코드를 재시도한 것만 알아본다. 파일에서 꺼내 다시 보내는 것은 새 순번이 붙은 새 레코드로 본다.

이 중복은 수집 단계에서 막지 않는다. 수집 서버는 빨리 받고 잃지 않는 데만 집중하고, 중복은 뒤의 배치에서 처리한다.

## 뒤가 밀리는 건 어떻게 아나

수집 서버 뒤에서 로그 토픽을 S3로 내리는 sink 커넥터와 Flink 잡은 컨슈머 lag(컨슈머가 아직 읽지 못하고 밀린 레코드 수) 알람이 지켜본다. 기준값은 [알람 글](/posts/data-platform-alarms/)에 적었다.

수집 서버 자체는 OpenTelemetry Java agent(코드를 고치지 않고 JVM에 붙여 요청 흐름을 기록하는 도구)로 트레이스(요청 하나가 어느 단계에서 얼마나 걸렸는지 적은 기록)를 남긴다. 그래서 응답이 늦거나 오류가 나면 어느 요청에서 늦었는지 바로 찾는다.

## English summary

Apps send event logs over HTTP to servers behind an ALB, so Kafka never has to be open to the internet. They receive millions of events a day, several per request. The servers write Avro to Kafka with acks=all, an idempotent producer and lz4. I made this component redundant first, because logs sent while it is down are lost for good. If a send to Kafka fails, the server writes the record to a local file and sends it again later. I used disk, not memory, because a restart would lose anything held in memory.
