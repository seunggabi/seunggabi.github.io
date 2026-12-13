---
title: "고칠 버그가 이미 고쳐져 있을 때: Superset의 29자리 정수와 회귀 테스트"
date: 2026-12-12 05:00:00 +0900
categories: [BI & Serving, Superset]
tags: [open-source, superset, javascript, bigint, json, testing, sql-lab]
description: "Superset 이슈 #44079의 'Cannot convert ... to a BigInt' 오류를 고치려고 재현해 보니 master에서는 이미 고쳐져 있었다. 그래서 고치는 대신 빠져 있던 회귀 테스트를 넣었다. 테스트는 22자리 경계와 2^53 경계 양쪽에 값을 둔다."
image:
  path: /assets/img/posts/superset-bigint-regression-tests/thumb.webp
  alt: "apache/superset PR #47095 화면"
---

미해결 이슈를 훑다가 [#44079](https://github.com/apache/superset/issues/44079)를 찾았다. 보고된 오류는 이랬다.

```
Cannot convert 3.2198334098493770513452193445e+28 to a BigInt
```

그런데 master에서 재현해 보니 이 오류가 나지 않았다. 2026년 9월에 올라온 보고에 따르면 `numeric` 타입 `object_id` 컬럼에 `32198334098493770513452193445` 한 행만 넣고 SQL Lab에서 `select * from mytable limit 1;`을 돌리면 쿼리가 자세한 오류 없이 "fails to validate"로 끝나고, 차트에서는 위 문구가 나온다. 보고자는 3.1.3에서는 됐고 6.1.0 도커 이미지에서는 안 된다고 적었다.

![이슈 #44079 본문](/assets/img/posts/superset-bigint-regression-tests/issue.webp){: width="1100" height="550" }

## 숫자가 왜 BigInt를 거쳐야 하나

JSON에는 정수와 실수의 구분이 없고, 브라우저의 `JSON.parse`는 모든 숫자를 double로 읽는다. double이 정확하게 담는 정수의 끝은 `Number.MAX_SAFE_INTEGER`, 즉 2^53 - 1 = 9007199254740991이다. 그 위에서는 2^53과 2^53 + 1이 같은 값이 된다. 데이터베이스의 `BIGINT` id만 해도 이 범위를 쉽게 넘는다.

그래서 Superset은 SQL Lab 응답을 [json-bigint](https://github.com/sidorares/json-bigint)로 파싱한다. json-bigint 1.0.0은 숫자 문자열이 15자를 넘으면 큰 수를 정확히 다루는 라이브러리 bignumber.js의 `BigNumber` 객체로 만든다(`lib/parse.js`). Superset의 `parseResponse.ts`는 그 결과를 한 번 더 돌면서, 안전 범위를 벗어난 정수는 네이티브 `BigInt`로, 나머지는 `toNumber()`로 일반 number로 바꾼다.

## 29자리 값은 어디서 깨지나

깨지는 곳은 `parseResponse.ts`에서 `BigNumber`를 `BigInt`로 바꾸는 줄이다. 6.1.0에서는 `BigInt(value)`였다. `BigInt()`에 객체를 넘기면 문자열로 바꾼 뒤 정수 리터럴로 파싱한다. 정수 리터럴에는 `e+28` 같은 지수 표기가 없으므로 `SyntaxError`가 난다. 그런데 bignumber.js의 `toString()`은 자릿수가 많아지면 지수 표기를 쓴다. 기준은 `EXPONENTIAL_AT` 설정이고 기본값은 `[-7, 21]`이다. 지수가 21 이상, 정수로 치면 22자리부터 지수 표기가 된다. `toFixed()`는 인자 없이 부르면 항상 일반 표기를 돌려준다. 아래 표는 Superset lockfile에 고정된 bignumber.js 9.1.2에서 나온 값이다.

| 값 | 자릿수 | `toString()` | `toFixed()` |
|---|---|---|---|
| `999999999999999999999` | 21 | `999999999999999999999` | 같음 |
| `1000000000000000000000` | 22 | `1e+21` | `1000000000000000000000` |
| `32198334098493770513452193445` | 29 | `3.2198334098493770513452193445e+28` | `32198334098493770513452193445` |

이슈의 값은 29자리라서 이 경계를 한참 넘는다. [#39994](https://github.com/apache/superset/pull/39994)가 `toFixed()`를 거치도록 바꿨고, 2026년 5월 20일(UTC)에 머지됐다. 6.1.0은 그보다 일주일 앞선 5월 13일(UTC)에 나와서 고치기 전 코드(`BigInt(value)`)를 그대로 담고 있고, 7.0.0rc3에는 #39994 이후 코드가 들어 있다. 6.1.0의 코드에 이슈의 값을 넣으면 보고된 문구가 그대로 나오고, #39994 이후 코드는 같은 값을 `32198334098493770513452193445n`으로 돌려준다.

```ts
// 6.1.0
return BigInt(value);

// #39994 이후
// toFixed() avoids scientific notation, which BigInt() rejects.
return BigInt(value.toFixed());
```

## 고쳐져 있는데 무엇이 빠져 있었나

이미 고쳐진 버그라 운영 코드는 건드리지 않고, 같은 버그가 다시 들어오면 실패할 테스트만 넣었다([#47095](https://github.com/apache/superset/pull/47095)).

![PR #47095 화면](/assets/img/posts/superset-bigint-regression-tests/pr.webp){: width="1100" height="580" }

`parseResponse.test.ts`에서 일반 표기로 쓴 가장 긴 정수 리터럴은 21자리 `-483729382918228373892`였다. #39994가 넣은 테스트의 값 `4.799703045723905e+32`는 JSON에 처음부터 지수 표기로 적힌 숫자다. 22자리 이상인 정수를 일반 표기로 적은 테스트는 하나도 없었다. 그래서 파서 테스트 두 개를 넣었다. 첫 번째는 22자리 이상 정수의 모든 자릿수가 남는지 본다. 이슈의 값, 그 음수, 22자리 값, 행 안에 중첩된 39자리 값(2^128 - 1)을 쓴다.

```ts
expect(json.object_id).toBe(BigInt('32198334098493770513452193445'));
expect(json.negative).toBe(BigInt('-32198334098493770513452193445'));
expect(json.smallest_exponential).toBe(BigInt('1000000000000000000001'));
expect(json.rows[0].object_id).toBe(
  BigInt('340282366920938463463374607431768211455'),
);
```

두 번째는 경계다. `9007199254740991`은 16자라서 json-bigint가 `BigNumber`로 만들지만, 안전 범위 안이므로 결국 number로 돌아와야 한다. 바로 다음 값 `9007199254740992`부터는 `bigint`여야 한다. 음수 쪽도 같은 방식으로 본다.

## 결과 표는 BigInt를 받아도 괜찮나

지금은 괜찮다. 2026년 10월에 머지된 [#44739](https://github.com/apache/superset/pull/44739)부터 결과 표의 비교 함수 `sortResults`가 값을 `String()`으로 바꾼 뒤 부호, 자릿수, 숫자열 순으로 비교한다. 다만 이 경로에는 BigInt 테스트가 없었다. `JSON.stringify`는 BigInt를 만나면 `TypeError`를 던지고, BigInt와 number를 섞어 연산하면 "Cannot mix BigInt and other types"가 나는데, 결과 표(`FilterableTable`)의 클립보드 복사와 정렬이 그런 자리다. 셀 타입 선언도 `string | number | null`이라 BigInt가 빠져 있다.

새 파일 `bigIntegers.test.tsx`는 실제로 들어오는 BigInt 값을 표에 넣고, 셀이 모든 자릿수를 보여 주는지와 헤더를 눌렀을 때 오름차순·내림차순이 맞는지 본다. `3219833409849377051345`로 필터하면 그 행만 남는지, 셀 렌더링과 클립보드 복사가 정확한 자릿수를 내는지도 확인한다. `sortResults`에는 `test.each`로 14가지 짝(int64 최대·최소, 1.5, 소수 문자열, `'apple'`, `null` 등)을 넣었다. 이 중 2^53 근처의 짝은 `Number()`로 바꾸면 같은 값이 된다.

```ts
// 2^53 and 2^53 + 1 are the same double, so they must not compare as numbers
[BigInt('9007199254740992'), BigInt('9007199254740993'), -1],
```

## 테스트가 정말 회귀를 잡나

운영 코드를 일부러 바꿔서 새 테스트가 실제로 깨지는지 봤다.

| 운영 코드 변경 | 결과 |
|---|---|
| `toFixed()` 없이 `BigInt(value)` (#44079 회귀) | 테스트 2개 실패 |
| `BigInt(value.toNumber())` (자릿수 손실) | 테스트 3개 실패 |
| 결과 표 정렬이 `Number()`로 값을 바꿈 | 테스트 6개 실패 |

두 번째 줄의 손실은 숫자로 보면 분명하다. 이슈의 값을 `toNumber()`로 거치면 `32198334098493772710228787200n`이 된다. 앞의 16자리 정도만 맞고 나머지는 다른 숫자다. 오류가 나지 않으니 화면에서는 눈치채기 어렵다.

메인테이너 rusackas가 PR을 승인하면서 이슈에 master에서는 고쳐져 있으니 최신 빌드에서 확인해 달라는 댓글을 남겼다. 보고자 squalou는 같은 날 7.0.0rc3에서 이 문제가 해결됐다고 답했다. PR은 2026년 12월 8일(UTC)에 머지됐고 이슈도 그날 닫혔다. 파일 2개, 188줄 추가, 삭제 0줄이다.

## 테스트 밖에 남겨 둔 것

### 큰 정수를 문자열로 두자는 안은 어떻게 됐나

이슈 스레드에서도 나온 방향이다. 파서가 BigInt를 만들지 말고 10진 문자열로 두자는 제안에 메인테이너가 동의했고, 그 방향을 담은 PR([#44044](https://github.com/apache/superset/pull/44044))도 있었지만 머지되지 않고 닫혔다. master의 파서는 지금도 `BigInt`를 돌려주고, 새 테스트는 그 현재 동작을 고정한다. 문자열로 설계를 바꾸면 `toBe(BigInt(...))` 단언도 같이 바뀌어야 한다.

### 차트에서는 큰 수가 안전한가

차트 데이터 경로에서는 `Decimal`이 아직 `float()`로 직렬화된다. 그래서 아주 큰 값도 오류 없이 그려지지만 자릿수는 잃는다. 이번 PR은 SQL Lab 경로만 다루고, 차트 쪽은 설계를 따로 정해야 할 문제로 보여서 넣지 않았다.

## 참고 자료

- [apache/superset#47095](https://github.com/apache/superset/pull/47095)
- [apache/superset#44079](https://github.com/apache/superset/issues/44079)
- [apache/superset#39994](https://github.com/apache/superset/pull/39994)
- [apache/superset#44739](https://github.com/apache/superset/pull/44739)
- [apache/superset#44044](https://github.com/apache/superset/pull/44044) (닫힘)
- [bignumber.js API: EXPONENTIAL_AT, toFixed](https://mikemcl.github.io/bignumber.js/)
- [json-bigint](https://github.com/sidorares/json-bigint)
- [MDN: BigInt() constructor](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/BigInt/BigInt)
- [MDN: Number.MAX_SAFE_INTEGER](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Number/MAX_SAFE_INTEGER)

## English summary

I picked up Superset issue #44079, where a 29-digit integer made SQL Lab fail with "Cannot convert ... to a BigInt". While reproducing it, I found that master had already fixed it. The parser now calls `BigInt(value.toFixed())`, because bignumber.js prints integers of 22 or more digits in exponential notation and `BigInt()` rejects that form. No test used a plain integer literal of 22 or more digits, and the result grid had no test with BigInt values, so I added regression tests instead of a fix. They check that huge integers keep every digit, that the safe integer boundary maps to number and bigint, and that the result grid shows, sorts, filters and copies BigInt values exactly. I broke the production code on purpose to make sure the tests fail. The new values start at 22 digits, where bignumber.js starts printing exponents, and sit on both sides of 2^53, where doubles stop telling integers apart.
