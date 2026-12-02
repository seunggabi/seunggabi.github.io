---
title: "Airflow 그리드에서 긴 task 이름이 전부 똑같아 보일 때"
date: 2026-12-03 06:00:00 +0900
categories: [Orchestration, Airflow]
tags: [open-source, airflow, react, css, frontend]
description: "앞부분이 같은 긴 task id는 Airflow UI에서 끝이 잘려 모두 같은 글자로 보인다. CSS 말줄임으로 가운데를 줄여 끝 12자를 남긴 PR 77649와, 줄이는 방식을 고르게 하려다 닫은 PR 77650을 적었다."
image:
  path: /assets/img/posts/airflow-long-task-names/thumb.webp
  alt: task 이름 열 예시, 끝을 자르면 같은 글자로 보이고 가운데를 줄이면 끝부분이 보인다
---

task 이름 열에서 `init`과 `check_date`를 뺀 줄이 전부 `load___d___report___sample___...`로 보인다. 아래 그림의 왼쪽이 그렇다. Airflow의 그리드 화면은 왼쪽에 task 이름을 세로로 늘어놓고 오른쪽에 실행(run)별 상태 칸을 두는데, 이름이 이렇게 보이면 어느 줄이 어느 task인지 알 수 없다.

![끝을 자른 이름 열과 가운데를 줄인 이름 열](/assets/img/posts/airflow-long-task-names/before-after.webp){: width="586" height="437" }
_같은 CSS로 만든 예시 화면. 이름은 지어낸 것이다_

## 이름이 길면 왜 구분이 안 되나

task id는 DAG(Airflow에서 작업과 그 순서를 정의한 단위) 안에서 task를 가리키는 이름이다. 같은 일을 기간만 바꿔 여러 task로 만들면 이런 모양이 된다.

```text
load___d___report___sample___ord___d___0
load___d___report___sample___ord___d___1
load___d___report___sample___ord___m___0
```

앞부분은 같고, 다른 글자는 끝에 몰려 있다. 그런데 이름 열보다 긴 글자는 끝에서 잘리고 말줄임표(`...`)가 붙는다. 하필 구분에 필요한 부분이 사라진다. 마우스를 올려도 전체 이름이 뜨지 않아서 하나씩 열어 봐야 했다. 그래프 화면의 노드도 같은 컴포넌트를 써서 같은 문제가 있었다.

## 끝이 아니라 가운데를 줄일 수는 없나

CSS의 `text-overflow: ellipsis`는 넘친 줄의 끝을 말줄임표로 바꾼다. 가운데를 줄이는 값은 없다. 그래서 [#77649](https://github.com/apache/airflow/pull/77649)에서는 이름을 두 조각으로 나눴다.

```tsx
const TAIL_LENGTH = 12;

<>
  <EndTruncatedLabel label={label.slice(0, -TAIL_LENGTH)} />
  <chakra.span flexShrink={0} whiteSpace="pre">
    {label.slice(-TAIL_LENGTH)}
  </chakra.span>
</>
```

두 조각은 flex 컨테이너(자식을 한 줄에 놓고 남는 폭에 맞춰 늘이거나 줄이는 CSS 배치) 안에 나란히 놓인다. 앞 조각은 줄어들 수 있고, 넘치면 자기 끝에 말줄임표를 붙인다. 뒤 조각은 마지막 12자이고 `flexShrink={0}`이라 줄지 않는다. 그래서 말줄임표는 이름 전체로 보면 가운데에 생긴다.

앞 조각을 그리는 `EndTruncatedLabel`에는 `overflow="hidden"`이 있다. flex 자식의 기본 최소 폭은 보통 내용에 따라 정해지지만, `overflow: hidden`처럼 스크롤 컨테이너가 되는 자식은 0이다. 그래서 앞 조각은 글자 길이보다 좁게 줄고 말줄임표가 생긴다. 코드에는 `minWidth={0}`도 함께 적었다.

이름이 24자(끝 12자의 두 배) 이하면 나누지 않는다. 위 예처럼 긴 이름은 `load___d___report..._ord___d___0` 모양이 된다. 앞부분은 열 폭이 허락하는 만큼 남고, 끝 12자는 그대로다.

## 이름 뒤에 붙는 표시들은 어떻게 되나

task 이름 뒤에는 표시가 붙기도 한다. mapped task(실행할 때 입력 수만큼 인스턴스가 늘어나는 task)의 `[3]` 같은 개수, setup·teardown task(본 작업 앞뒤에서 자원을 만들고 치우는 task)의 화살표, 반복(loop) task group의 아이콘이다. task group은 여러 task를 접고 펼 수 있게 묶은 것이다.

이름 상자가 flex로 바뀌면 이 표시들도 flex 자식이 된다. 아이콘은 그대로 두면 좁은 열에서 눌릴 수 있다. 아이콘과 개수 표시에는 모두 `flexShrink: 0`을 줬다. `" [3]"`처럼 앞에 공백이 있는 글자는 flex 자식이 되면 그 공백이 접혀 사라진다. 그래서 `whiteSpace="pre"`로 공백을 남겼다. 줄어드는 것은 이름의 앞 조각 하나다.

전체 이름은 상자의 `title` 속성에 넣었다. 마우스를 올리면 브라우저 툴팁으로 보인다. 바뀐 컴포넌트는 `TaskName` 하나라 그리드의 task 줄, task group 줄, 그래프 노드에 같이 적용된다. 이름 열의 너비는 건드리지 않았다.

## 테스트는 무엇을 확인하나

UI 테스트는 happy-dom(Node에서 브라우저 DOM을 흉내 내는 라이브러리)에서 돈다. happy-dom은 레이아웃을 계산하지 않으므로 글자가 실제로 어디서 잘리는지는 볼 수 없다. `TaskName.test.tsx`의 네 테스트는 대신 구조를 본다.

| 입력 | 확인하는 것 |
|---|---|
| 긴 task 이름 | 끝 12자가 별도 요소이고, 전체 이름이 `title`에 있다 |
| 긴 group 이름 | 위와 같다 |
| 짧은 이름 `extract` | 한 조각으로 그려지고 `title`이 있다 |
| 개수가 있는 mapped task | 이름 뒤에 `[3]`이 남는다 |

네 개 모두 수정 전 코드에서는 실패한다. 실제로 잘리는 모양은 테스트로 볼 수 없어서 전후 화면을 PR 본문에 따로 붙였다.

## 공통 접두어를 아예 숨기면 더 낫지 않나

가운데를 줄여도 보이는 앞부분은 줄마다 같다. 후속 PR [#77650](https://github.com/apache/airflow/pull/77650)은 사용자 설정에 `Long task names` 항목을 만들어 끝 줄임(예전 방식), 가운데 줄임, 공통 접두어 숨기기 중에서 고르게 했다.

![세 가지 방식 비교](/assets/img/posts/airflow-long-task-names/compare.webp){: width="700" height="348" }
_세 방식을 같은 이름으로 그린 예시 화면_

공통 접두어는 이름을 정렬해서 찾았다. 이웃한 두 이름의 앞부분이 겹치는 만큼이 후보가 된다. 단어 중간에서 끊기지 않게 `_`, `.`, `-`까지만 남기고, 이름의 절반 이상(최소 두 개)이 공유할 때만 숨긴다. 전부가 아니라 절반인 이유는 `init`처럼 이름이 다른 준비 task가 섞여 있기 때문이다.

![사용자 설정의 Long task names 항목](/assets/img/posts/airflow-long-task-names/settings.webp){: width="601" height="217" }
_#77650의 설정 화면. 머지되지 않아 Airflow에는 없다_

[#77650](https://github.com/apache/airflow/pull/77650)은 [#77649](https://github.com/apache/airflow/pull/77649) 위에 쌓은 PR이었다. [#77649](https://github.com/apache/airflow/pull/77649)는 2026년 12월 2일(UTC)에 승인되어 머지됐다. 머지한 메인테이너는 [#77650](https://github.com/apache/airflow/pull/77650)에 일단 첫 PR로 가자며, 모든 것을 완벽하게 설정으로 만들 수는 없다고 적었다. [#77650](https://github.com/apache/airflow/pull/77650)은 닫았다.

| | [#77649](https://github.com/apache/airflow/pull/77649) | [#77650](https://github.com/apache/airflow/pull/77650) |
|---|---|---|
| 바꾸는 것 | 기본 표시 방식 | 사용자가 고르는 설정 |
| 파일과 줄 수 | 2개, +111 -13 | 11개, +379 -56 ([#77649](https://github.com/apache/airflow/pull/77649) 커밋 포함) |
| 결과 | 머지, Airflow 3.4.2 마일스톤 | 닫음 |

설정이 하나 늘면 설정 화면, 번역 키, 저장 값, 접두어 계산 코드와 그 테스트가 함께 따라온다. 줄마다 같은 글자로 보이던 문제는 설정 없이 [#77649](https://github.com/apache/airflow/pull/77649)의 두 파일로 풀렸다.

## 스스로 묻고 답하기

### 앞을 줄이고 끝만 보여 주면 안 되나

위 예에서는 통한다. 하지만 `load_..._daily`와 `check_..._daily`처럼 앞부분이 다르고 끝이 같은 긴 이름은 반대로 구분이 안 된다. 가운데를 줄이면 양쪽 끝이 남는다.

### 가운데만 다른 이름은 어떻게 되나

앞과 끝이 모두 같으면 이 방식으로도 같게 보일 수 있다. 그때는 툴팁의 전체 이름을 봐야 한다.

## 참고 자료

- [apache/airflow#77649](https://github.com/apache/airflow/pull/77649), [apache/airflow#77650](https://github.com/apache/airflow/pull/77650)
- [MDN: text-overflow](https://developer.mozilla.org/en-US/docs/Web/CSS/text-overflow)
- [MDN: min-width](https://developer.mozilla.org/en-US/docs/Web/CSS/min-width)

## English summary

In the Airflow UI, long task names often start the same way. The end was cut off, so many rows looked the same. I split a long name into two parts. The first part can get shorter and ends with "...". The last 12 characters always stay. The full name also shows when you move the mouse over it. I also made a setting that could hide the shared start of the names. A maintainer wanted only the first change, so I closed that pull request. The change is in one component, and both the grid and the graph use it.
