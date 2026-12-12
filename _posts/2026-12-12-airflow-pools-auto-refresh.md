---
title: "Airflow Pools 페이지가 슬롯 숫자를 다시 읽게 하기"
date: 2026-12-12 07:00:00 +0900
categories: [Orchestration, Airflow]
tags: [open-source, airflow, react, tanstack-query, frontend]
description: "Airflow 3 Pools 페이지는 풀 목록을 한 번만 불러왔다. PR 78609 이후로는 auto_refresh_interval 주기마다 GET /api/v2/pools를 다시 부르고, 페이지의 풀이 모두 비어 있으면 10배 느리게 부른다."
image:
  path: /assets/img/posts/airflow-pools-auto-refresh/thumb.webp
  alt: apache/airflow PR 78609 UI Auto-refresh the Pools page 화면
---

Airflow 3 UI의 Pools 페이지는 풀 목록을 이 호출 하나로 가져왔다.

```tsx
const { data, error, isLoading } = usePoolServiceGetPools({
  limit: pagination.pageSize,
  offset: pagination.pageIndex * pagination.pageSize,
  orderBy,
  // 이름 검색 조건은 생략
});
```

이 훅은 세 번째 인자로 다시 불러오는 주기 같은 쿼리 옵션을 받는데, 이 호출은 그 인자를 넘기지 않는다. 페이지를 열 때 `GET /api/v2/pools`를 한 번 부르고 끝이다. task가 도는 동안 슬롯(풀이 허락하는 동시 실행 자리) 숫자는 몇 초마다 바뀌는데, 풀 크기를 조정하면서 풀이 차고 빠지는 걸 보려면 페이지를 다시 불러와야 했다. 같은 UI의 Triggers 페이지와 대시보드의 풀 요약 카드는 이미 설정된 주기로 다시 불러오고 있었다.

## 풀은 동시 실행 자리를 나눠 준다

풀(pool)은 task 묶음의 동시 실행 수를 제한한다. 풀마다 이름과 슬롯 수가 있고, task는 실행되는 동안 슬롯을 차지한다. 동시에 너무 많은 프로세스가 붙으면 버티지 못하는 시스템 앞에 두는 장치라, 슬롯 수가 곧 그 시스템에 걸리는 동시 부하의 상한이다.

| 항목 | 동작 |
|---|---|
| `pool` | task를 만들 때 넣을 풀 이름. 안 주면 `default_pool` |
| `pool_slots` | task 하나가 차지하는 슬롯 수. 기본 1 |
| 풀이 가득 찼을 때 | 실행할 수 있는 task도 `scheduled` 상태로 기다린다 |

## Pools 페이지의 숫자는 어떻게 나뉘나

풀 카드는 슬롯 상태를 막대로 그리고, 그 숫자는 `Pool` 모델이 task 상태별로 `pool_slots`를 더해 만든다. deferred는 외부 조건을 기다리는 일을 trigger에 맡기고 워커 자리를 비운 상태이고, 이걸 사용 중으로 셀지는 풀마다 `include_deferred`로 고른다.

| 필드 | 더하는 task 상태 |
|---|---|
| `occupied_slots` | `running`, `queued`. 풀의 `include_deferred`가 켜져 있으면 `deferred`도 |
| `scheduled_slots` | `scheduled` |
| `open_slots` | 전체 슬롯에서 `occupied_slots`를 뺀 값 |

task가 큐에 들어가고, 돌고, 끝날 때마다 이 숫자가 움직인다. 페이지가 한 번만 읽으면 화면은 열었던 순간에 멈춰 있다.

## 다시 읽는 주기는 어디서 오나

UI의 자동 새로고침 주기는 `[api] auto_refresh_interval` 설정이다. 단위는 초, 기본값은 3이다. UI 코드는 이 값을 `useAutoRefresh` 훅으로 읽는다. Pools 페이지처럼 DAG를 지정하지 않고 부르면, 훅은 설정값에 1000을 곱한 밀리초를 돌려준다. UI가 설정값을 아직 받지 못했거나 값이 없으면 `false`를 돌려준다.

TanStack Query(UI가 서버 데이터를 가져오고 캐시하는 라이브러리)의 `refetchInterval` 옵션은 숫자면 그 간격으로 다시 요청한다. 함수를 넘기면 쿼리 객체를 받아, 그 안의 최신 데이터(`query.state.data`)로 다음 간격을 계산한다. Pools 페이지에는 함수를 넘겼다.

```tsx
const refetchInterval = useAutoRefresh({});

const { data, error, isLoading } = usePoolServiceGetPools(
  { /* 페이지, 정렬, 검색 조건은 그대로 */ },
  undefined,
  { refetchInterval: (query) => getPoolsRefetchInterval(query.state.data?.pools, refetchInterval) },
);
```

`query.state.data`는 방금 받은 응답이다. 다음 간격을 정할 때 이미 받은 풀 목록을 보므로 요청이 따로 나가지 않는다. 브라우저 탭이 백그라운드에 있을 때는 주기와 상관없이 다시 부르지 않는다. TanStack Query의 `refetchIntervalInBackground` 기본값이 `false`이고, Airflow UI는 이 값을 바꾸지 않는다.

![apache/airflow PR 78609 화면](/assets/img/posts/airflow-pools-auto-refresh/pr.webp){: width="1100" height="605" }

## 슬롯을 아무도 안 쓰면 왜 느리게 부르나

풀이 전부 비어 있으면 다음 응답도 같을 가능성이 높다. 그때도 3초마다 API를 부를 이유는 없다. `getPoolsRefetchInterval`의 본문은 이렇다.

```ts
if (interval === false) {
  return false;
}

return pools?.some((pool) => pool.occupied_slots > 0 || pool.scheduled_slots > 0)
  ? interval
  : interval * 10;
```

| 상황 | 다음 요청까지 (기본 설정) |
|---|---|
| 설정값을 받지 못함 (`interval`이 `false`) | 다시 부르지 않음 |
| 페이지의 풀 중 하나라도 `occupied_slots` 또는 `scheduled_slots`가 0보다 큼 | 3초 |
| 모든 풀이 비어 있거나 목록을 아직 못 받음 | 30초 |

`scheduled` 상태 task는 `occupied_slots`에 들어가지 않는다. 그래서 사용 중 슬롯은 0인데 `scheduled_slots`만 0보다 큰 풀이 있을 수 있다. 이 풀이 있어도 3초 주기로 다시 부른다.

10배라는 비율은 새로 만든 값이 아니다. `useAutoRefresh`에 `checkPendingRuns`를 켜면 훅이 실행 중이거나 대기 중인 DAG run 개수를 묻는 요청을 따로 보낸다. 이 요청은 run이 있으면 설정 주기로, 없으면 10배 느리게 다시 나간다. 그 코드의 주석도 3초와 30초를 예로 든다. run이 없는 동안 훅은 `false`를 돌려주므로 화면의 데이터는 다시 부르지 않는다. 대시보드 풀 요약 카드가 이 방식을 쓴다. Pools 페이지는 요청을 하나 더 보내지 않고 풀 응답 자체로 판단한다.

테스트는 `getPoolsRefetchInterval.test.ts`에 넣었다. 세 개의 `it`에서 위 표의 세 줄을 확인한다. 사용 중 슬롯이 있을 때와 `scheduled_slots`만 있을 때는 3000, 빈 풀과 `undefined` 목록은 30000, `interval`이 `false`면 `false`다.

PR [#78609](https://github.com/apache/airflow/pull/78609)는 12월 11일(UTC) 머지됐고, 3.4 릴리스 브랜치(`v3-4-test`)로 가는 백포트 PR [#78728](https://github.com/apache/airflow/pull/78728)이 자동으로 열렸다.

## 판단 함수는 왜 따로 파일에 있나

컴포넌트 파일에서 함수를 export하면 oxlint의 Fast refresh 규칙에 걸려서, 함수를 `getPoolsRefetchInterval.ts`로 뺐다. CI의 Static checks 단계는 oxlint를 `--deny-warnings`로 돌린다.

```text
src/pages/Pools/Pools.tsx:53:14: Fast refresh only works when a file only exports components. Use a new file to share constants or functions between components.
```

## 30초 주기가 남기는 빈틈

### 다 비어 있던 풀에 task가 들어가면 언제 화면에 보이나

느린 주기 중이면 다음 요청까지 기다린다. 기본 설정에서 최대 30초다. 그 응답에 사용 중 슬롯이 보이면 그다음부터 3초로 돌아간다. 처음 차는 순간은 늦게 보일 수 있고, 차 있는 동안의 변화는 3초 단위로 보인다.

### 판단에서 빠지는 풀은 없나

판단에는 지금 페이지에 받은 풀 목록만 쓴다. 2페이지의 풀이 바빠도 1페이지 풀이 모두 비어 있으면 30초 주기다. `include_deferred`가 꺼진 풀은 deferred task만 있으면 `occupied_slots`가 0이라 역시 느린 주기에 들어간다.

## 참고 자료

- [apache/airflow#78609](https://github.com/apache/airflow/pull/78609), 백포트 [apache/airflow#78728](https://github.com/apache/airflow/pull/78728)
- Airflow 문서: [Pools](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html), [Deferrable Operators & Triggers](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html)
- [Airflow 설정 템플릿의 auto_refresh_interval](https://github.com/apache/airflow/blob/main/airflow-core/src/airflow/config_templates/config.yml), [`useAutoRefresh`](https://github.com/apache/airflow/blob/main/airflow-core/src/airflow/ui/src/utils/query.ts), [`Pool` 모델](https://github.com/apache/airflow/blob/main/airflow-core/src/airflow/models/pool.py)
- [TanStack Query: useQuery](https://tanstack.com/query/v5/docs/framework/react/reference/useQuery)

## English summary

The Pools page in the Airflow 3 UI loaded the pool list only once. Slot counts change every few seconds while tasks run, so you had to reload the page to see a pool fill up or drain. I made the page fetch `GET /api/v2/pools` again on the `[api] auto_refresh_interval` cycle. It does not poll while the UI has no value for that setting. When no pool on the page has occupied or scheduled slots, it waits 10 times longer. The page decides this from the pool list it has just received, so it does not need an extra request for DAG runs.
