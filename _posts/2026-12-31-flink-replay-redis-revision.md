---
title: "Flink는 되돌아가는데 Redis는 그대로다"
date: 2026-12-31 17:00:00 +0900
categories: [Streaming, Flink]
tags: [flink, redis, kafka, checkpoint, streaming]
description: "Flink가 복구하면 상태와 Kafka 오프셋은 함께 되돌아가지만 Redis에 쓴 조회수는 그대로 남는다. 누적값과 revision을 함께 써서 처음부터 다시 읽어도 두 번 세지 않게 한 방법과, 그 방법이 막지 못하는 경우를 적었다."
mermaid: true
---

상품 페이지 조회수를 실시간으로 세는 Flink 잡이 있다. Kafka에서 앱 로그를 읽어 상품 브랜드별로 오늘 조회수를 세고, 결과를 Redis에 쓴다. 화면은 Redis만 읽는다.

Flink 서버를 재부팅한 날 이런 질문이 나왔다. 저장해 둔 지점으로 돌아가면 오프셋도 돌아간다. 그런데 Redis에는 이미 숫자가 올라가 있다. 그 숫자는 누가 되돌리나?

아무도 되돌리지 않는다. 되돌리지 않아도 맞도록 쓰는 방법이 이 글의 내용이다. 체크포인트가 만들어지는 과정은 [Flink 잡은 재시작할 때 무엇을 들고 돌아오나](/posts/flink-state-and-checkpoints/)에 적어 두었다.

## 함께 되돌아가는 것과 남는 것

체크포인트에는 상태와 오프셋이 같은 순간의 값으로 들어간다. 오프셋 1000까지 읽었고 누적이 100건이라는 식이다. 복구하면 둘이 함께 돌아가므로 Flink 안의 계산은 어긋나지 않는다.

Redis는 체크포인트 밖에 있다. 체크포인트 뒤에 조회 3건을 더 세고 잡이 죽었다면, 복구 직후 Flink는 100건이고 Redis는 103건이다. Flink는 그 3건을 다시 읽는다.

이때 Redis에 `+1`을 보내는 방식이었다면 103건이 106건이 된다.

## 증가분 말고 누적값을 보낸다

그래서 `+1`이 아니라 지금까지의 누적값을 통째로 보낸다. 101, 102, 103을 다시 보내도 마지막 값은 103이다.

이것만으로는 조금 모자란다. 다시 읽는 동안 화면의 숫자가 103에서 101로 내려갔다가 올라온다. 하루치를 처음부터 다시 읽는다면 1부터 올라온다.

그래서 번호를 하나 붙였다. 날짜와 브랜드마다 누적값이 바뀔 때 1씩 커지는 번호이고, revision이라고 부른다. Redis는 저장된 번호보다 큰 번호가 올 때만 값을 바꾼다.

```lua
-- 구조만 보여 주는 스케치
-- KEYS[1]: 날짜별 해시, ARGV: 브랜드, 누적값, revision
local rev = '#' .. ARGV[1]
local old = tonumber(redis.call('HGET', KEYS[1], rev) or '0')
if old >= tonumber(ARGV[3]) then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2], rev, ARGV[3])
return 1
```

비교와 저장을 따로 하면 그 사이에 다른 쓰기가 끼어들 수 있다. Lua 스크립트 하나로 묶으면 Redis가 중간에 다른 명령을 실행하지 않는다.

| 순서 | Flink | Redis |
|---|---|---|
| 체크포인트 | 100건, revision 100 | 100건, revision 100 |
| 3건 더 세고 장애 | 103건, revision 103 | 103건, revision 103 |
| 복구 직후 | 100건, revision 100 | 103건, revision 103 |
| 같은 3건을 다시 읽음 | 101 → 102 → 103 | 그대로 |
| 새 조회 1건 | 104건, revision 104 | 104건, revision 104 |

화면에서는 숫자가 잠깐 멈췄다가 이어진다.

## 저장본이 없으면 처음부터 읽는다

체크포인트도 세이브포인트도 없이 잡을 새로 띄우는 때가 있다. 그러면 누적은 0이다. 어디서부터 읽어야 할까?

일반 Kafka 컨슈머라면 같은 컨슈머 그룹의 커밋된 위치부터 이어 읽는다. 이 잡에서 그렇게 하면 값이 틀린다. Redis에 103건이 있는데 Flink는 새로 들어온 조회만 0부터 센다. 한동안은 번호가 작아 Redis가 무시한다. 그러다 새 조회가 104건이 되는 순간 번호가 103을 넘고, 실제로는 207건인 값을 104건으로 덮는다.

그래서 이 잡은 시작 위치를 맨 처음으로 정했다.

```java
// 저장본이 있으면 이 설정은 쓰이지 않고, 저장된 오프셋부터 읽는다
.setStartingOffsets(OffsetsInitializer.earliest())
```

`earliest()`는 그룹에 커밋된 위치를 보지 않는다. 그날 로그를 첫 줄부터 다시 세므로 누적도 번호도 원래 있던 자리까지 다시 올라간다. Redis 값은 지우지 않는다.

```mermaid
flowchart TD
  A[잡 시작] --> B{저장본이 있나?}
  B -->|예| C[저장된 상태와<br/>오프셋에서 이어 감]
  B -->|아니요| D[Kafka 맨 처음부터<br/>0건에서 다시 셈]
  C --> E{번호가 Redis보다<br/>큰가?}
  D --> E
  E -->|아니요| F[기존 값 유지]
  E -->|예| G[누적값으로 교체]
```

누적이 없는 잡이라면 이야기가 다르다. 로그를 그대로 옮겨 적기만 하는 잡은 커밋된 위치부터 이어 읽는 편이 낫다. 시작 위치는 잡이 무엇을 기억하느냐에 따라 정한다.

## 번호가 똑같이 나오지 않아도 된다

다시 셀 때 번호가 처음과 같다는 보장은 없다. 이 잡은 같은 기기가 30분 안에 다시 본 것을 한 번으로 치고, 늦게 온 로그가 끼어들면 이미 센 방문을 `-1`로 취소한다. 같은 기기가 10:00, 10:20, 10:40에 봤다고 하자.

| 읽은 순서 | 변화 | 조회수 | revision |
|---|---|---|---|
| 10:00 → 10:20 → 10:40 | +1 | 1건 | 1 |
| 10:00 → 10:40 → 10:20 | +1, +1, -1 | 1건 | 3 |

조회수는 같은데 번호가 다르다. Redis에 3번이 있고 다시 센 결과가 1번이면, 번호가 3을 넘을 때까지 그 브랜드의 숫자는 멈춰 있다. 그 뒤에는 맞는 값으로 바뀐다. 번호는 어느 쪽이 최신인지만 정하고, 값은 그날 로그를 처음부터 센 결과이기 때문이다.

번호를 날짜마다 따로 매긴 것도 도움이 된다. 오늘 번호가 어긋나도 내일은 새 키에서 다시 시작한다.

## 이 방법이 막지 못하는 것

**틀린 값이 큰 번호로 들어간 경우.** 버그로 100건을 120건으로 셌고 번호도 120이라면, 고친 코드가 보내는 100번은 거부된다. 옛 값을 막으려고 만든 장치가 맞는 값도 막는다. 급하면 잡을 멈추고, 그 날짜의 키를 치우고, 저장본 없이 다시 띄워 처음부터 센다. 저장본으로 이어 띄우면 틀린 누적도 함께 돌아온다.

**로그가 Kafka에 남아 있지 않은 경우.** 처음부터 다시 셀 수 있는 것은 그날 첫 로그가 아직 있을 때뿐이다. 토픽 보관 기간이 하루보다 짧으면 이 설계는 성립하지 않는다.

**다시 읽는 시간.** 따라잡을 때까지 화면은 멈춰 있다. 이 시간을 줄이려면 체크포인트를 서버 밖에 두고, 잡을 다시 띄울 때 그 경로에서 복원하게 해야 한다.

마지막 안전장치는 배치다. 이틀 뒤 원본 로그로 하루치를 다시 세어 확정한다. 실시간 숫자는 그때까지만 맞으면 된다.

## 정리

Kafka에 로그가 남아 있어서 다시 셀 수 있고, revision이 있어서 다시 세도 Redis가 망가지지 않는다. 되돌릴 수 없는 저장소에 쓸 때는 되돌리는 방법을 찾기보다, 같은 것을 다시 써도 괜찮은 모양으로 쓰는 쪽이 쉬웠다.

## 참고 자료

- [Checkpointing (Flink)](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/checkpointing/)
- [Checkpoints vs. Savepoints (Flink)](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpoints_vs_savepoints/)
- [Kafka Connector: Starting Offset (Flink)](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/datastream/kafka/)
- [Scripting with Lua (Redis)](https://redis.io/docs/latest/develop/programmability/eval-intro/)

## English summary

When a Flink job recovers, its state and Kafka offsets go back together, but counts already written to Redis stay where they are. This job sends the full running total with a revision number, and Redis accepts a write only when the revision is higher, so replayed events never count twice. Without a checkpoint or savepoint the job reads Kafka from the earliest offset instead of the committed group offset, because resuming with empty state would eventually overwrite the total with a partial one. The guard also has a cost: a wrong value with a high revision blocks the corrected one, so that day's key has to be moved aside before recounting.
