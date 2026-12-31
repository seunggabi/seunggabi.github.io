---
title: "Flink 실시간 로그와 POI 매칭"
date: 2026-11-29 08:20:00 +0900
categories: [Streaming, Flink]
tags: [flink, kafka, iceberg, kotlin, streaming, checkpoint]
description: "실시간 테이블이 왜 배치 옆에 따로 있는지부터, Flink가 Iceberg에 쓴 데이터가 언제 보이는지, 잡이 죽으면 어떻게 이어지는지, 가볍게 운영하는 이유까지 차례로 정리했다."
mermaid: true
image:
  path: /assets/img/posts/flink-realtime-log-and-poi/thumb.webp
  alt: Kafka, Flink, Iceberg를 강조한 플랫폼 지도
---

Flink가 Kafka의 앱 로그를 읽어 실시간 테이블에 쓰고, 이벤트 속 가맹점 정보를 POI와 맞춘다. 이 글은 이 두 잡 이야기다.

![Kafka, Flink, Iceberg를 강조한 플랫폼 지도](/assets/img/posts/flink-realtime-log-and-poi/map.webp){: width="1600" height="415" }
_[플랫폼 지도](/posts/data-platform-map/)의 처리 칸에서 Flink와 앞뒤 연결을 밝혔다._

## 배치가 있는데 실시간 테이블은 왜 따로 있나

앱 로그는 이미 배치로 정리된다. S3 sink가 Avro 원본을 쌓고, EMR이 하루 단위로 마트를 만든다. 문제는 하루를 기다려야 한다는 점이다. 오늘 오전 이벤트가 몇 건 들어왔는지, 방금 배포한 앱 버전에서 로그가 제대로 오는지는 몇 분 안에 봐야 한다.

그래서 Flink가 같은 로그 토픽을 따로 읽어 Iceberg 실시간 테이블에 쓴다. 배치 경로와 실시간 경로가 같은 토픽에서 갈라지고, 서로를 기다리지 않는다. 로그를 읽는 이벤트 모델과 직렬화 코드는 수집 서버, Spark 잡과 같은 공용 core 모듈을 쓴다.

```mermaid
flowchart LR
    K["Kafka 로그 토픽"] --> S3["S3 sink · Avro 원본"]
    S3 --> EMR["EMR 일 배치"] --> HIVE["Hive 마트"]
    K --> F1["Flink 로그 잡"] --> RT["Iceberg 실시간 테이블"]
    K --> F2["Flink POI 매칭 잡"] --> OUT["매칭 결과"]
    EMR -->|"오래된 행 정리"| RT
```

실시간 테이블에는 최근 데이터만 둔다. 오래된 행은 EMR 배치가 지우고, 긴 기간 분석은 배치 마트에서 한다. 몇 달치를 실시간 테이블에 쌓아 두면 파일과 스냅샷만 늘어난다.

## 실시간 테이블은 체크포인트만큼 늦다

체크포인트는 Flink가 잡의 상태와 읽은 위치를 주기적으로 저장해 두는 시점이다. Flink의 Iceberg sink는 데이터 파일을 계속 쓰지만, 커밋은 체크포인트가 끝날 때 한다. 커밋 전의 파일은 테이블에 보이지 않으니, 실시간 테이블은 체크포인트 주기만큼 늦다. 주기와 파일 수의 관계는 [Flink Iceberg sink 글](/posts/flink-iceberg-sink/)에 따로 적었다.

## 잡이 죽으면 어디서부터 다시 읽나

체크포인트에는 Kafka 오프셋도 같이 들어간다. 잡 안에서 장애가 나면 마지막 체크포인트의 오프셋부터 다시 읽고, 그 사이에 썼지만 커밋하지 않은 파일은 버려진다.

체크포인트 저장소는 따로 정하지 않아 JobManager 메모리에 있다. 서버를 재부팅하면 체크포인트도 사라진다. 그때 두 잡은 컨슈머 그룹에 커밋된 오프셋부터 이어 읽는다. Kafka source는 체크포인트가 끝날 때 이 오프셋을 커밋한다. 오프셋이 Kafka 보관 기간 안이면 거기서부터 이어진다. 다만 테이블 커밋과 오프셋 커밋이 한 번에 묶이지는 않아서, 그 사이에 서버가 죽으면 일부가 겹치거나 빠질 수 있다. 하루치 집계는 배치 마트에서 본다.

## POI 매칭은 무엇을 하나

결제나 방문 이벤트의 가맹점 정보를 지도나 추천에 쓰려면 위치 기준의 POI(Point of Interest, 지도 위 장소 정보)와 맞춰야 한다. 매칭 잡은 가맹점과 POI 목록을 잡 안에 들고 있다가 이벤트가 들어오면 바로 맞춘다. 목록은 자주 바뀌지 않아서 이벤트마다 DB를 조회할 필요가 없고, 바뀌면 다시 읽는다.

두 잡의 lag는 움직이는 폭이 다르다. 로그 잡의 lag가 매칭 잡보다 크게 출렁인다. 로그 토픽은 트래픽이 한꺼번에 몰리는 때가 있다. 매칭 잡은 결제·방문 이벤트만 걸러 처리해서, 로그가 몰려도 처리할 양은 크게 늘지 않는다.

## 가볍게 운영하는 이유

관리형 Flink나 큰 클러스터는 두지 않았다. 처리할 로그 규모가 크지 않아, 큰 클러스터를 꾸리면 대부분의 시간을 놀게 된다. 로그가 몰리는 순간에는 lag가 쌓였다가 내려가는데, 실시간 테이블이 몇 분 늦는 정도라 받아들였다.

실시간 테이블이 늦어지거나 멈춰도 로그는 Kafka에 남고 배치 경로는 따로 돈다.

## English summary

Flink runs as a lightweight deployment. One job writes app logs into an Iceberg real-time table next to the daily batch path, and one matches merchant data in events to POIs. The Iceberg sink commits on each checkpoint, so the table is one checkpoint behind, and a failure inside the job resumes from the last checkpoint. Checkpoints live in JobManager memory, so after a server reboot both jobs resume from the offsets committed to the consumer group. I kept the deployment small because the log volume is modest, and if the real-time table falls behind, the logs still wait in Kafka and the batch path runs on its own.
