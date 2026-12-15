---
title: "셔플 버퍼에서 한 행을 꺼냈는데 두 행이 사라졌다: pandas drop과 중복 인덱스"
date: 2026-12-16 06:15:00 +0900
categories: [Data Quality, Testing]
tags: [open-source, audb, pandas, python, streaming, shuffle]
description: "audb의 셔플 스트리밍은 인덱스에 같은 값이 두 번 있으면 아직 반환하지 않은 행까지 버퍼에서 지웠다. drop(index=...)를 위치 슬라이싱으로 바꿔 고쳤다."
image:
  path: /assets/img/posts/audb-shuffle-duplicate-index/thumb.webp
  alt: "audeering/audb PR #610 화면"
---

네 행짜리 버퍼에서 앞의 두 행을 꺼내 쓰고, 꺼낸 행을 지운다. 남는 건 두 행이어야 한다.

```python
import pandas as pd

buffer = pd.DataFrame(
    {"q": [0, 1, 2, 3]},
    index=pd.Index(["a.wav", "b.wav", "a.wav", "c.wav"], name="file"),
)
batch = buffer.iloc[:2, :]
print(buffer.drop(index=batch.index))
```

```text
       q
file
c.wav  3
```

한 행만 남았다. `a.wav, 2`는 배치에 들어간 적이 없는데 함께 지워졌다.

[audb](https://github.com/audeering/audb)는 audEERING이 공개한, 오디오와 비디오 데이터셋을 관리하는 라이브러리다. `audb.stream()`으로 테이블을 배치 단위로 읽을 수 있는데, `shuffle=True`일 때 바로 이 방식으로 버퍼를 비우고 있었다. 메인테이너가 [이슈 #608](https://github.com/audeering/audb/issues/608)에 원인과 수정안을 정리해 두었고, 나는 그 수정과 회귀 테스트를 [PR #610](https://github.com/audeering/audb/pull/610)으로 올렸다.

## 셔플 스트리밍은 버퍼를 어떻게 비우나

스트리밍은 테이블 전체를 메모리에 올리지 않는다. 섞으려면 어느 정도는 쥐고 있어야 하므로, `buffer_size`행(기본 100,000)을 읽어 섞은 뒤 `batch_size`행(기본 16)씩 내보낸다. 버퍼에 남은 행이 한 배치보다 적으면 그 행을 챙겨 두고 다음 분량을 읽는다.

`DatabaseIterator._get_batch()`에서 문제의 부분은 두 줄이었다.

```python
df2 = self._buffer.iloc[:buffer_read_length, :]
self._buffer = self._buffer.drop(index=df2.index)
```

꺼낼 때는 `iloc`, 즉 위치로 고른다. 지울 때는 `drop(index=...)`, 즉 인덱스 라벨로 고른다. 라벨이 모두 다르면 두 기준은 같은 행을 가리킨다. 라벨이 겹치면 `drop`은 그 라벨을 가진 행을 전부 지운다.

예외는 나지 않는다. 반복은 정상으로 끝나고 받은 행 수만 모자란다. `shuffle=False`는 이 코드를 지나지 않는다.

## 항상 잃어버리나

아니다. 같은 라벨의 두 행이 한 배치에 함께 들어가면 둘 다 반환된 뒤에 지워진다. 하나만 배치에 들어가고 다른 하나가 버퍼에 남을 때 사라진다.

위의 네 행을 가능한 24가지 순서로 늘어놓고, audb 없이 pandas만으로 버퍼가 빌 때까지 꺼내 봤다(pandas 2.3.3, Python 3.10).

| 배치 크기 | 행이 사라진 순서 (24가지 중) |
|---|---|
| 1 | 24 |
| 2 | 16 |
| 4 (버퍼 전체) | 0 |

배치 크기가 1이면 먼저 나온 `a.wav`가 나머지 하나를 반드시 지운다. 어떻게 섞이든 마찬가지다.

## 지울 때도 위치로

```diff
 df2 = self._buffer.iloc[:buffer_read_length, :]
-self._buffer = self._buffer.drop(index=df2.index)
+self._buffer = self._buffer.iloc[buffer_read_length:, :]
```

앞에서 n행을 위치로 꺼냈으니 남길 행도 n번째 위치부터다. 라벨은 관여하지 않는다. 같은 스크립트에서 이 방식은 배치 크기 1과 2 모두 네 행을 돌려줬다. 이슈에서 제안된 그대로다.

## 중복 인덱스 테이블은 애초에 올릴 수 없는데

`audb.publish()`는 [1.2.0](https://github.com/audeering/audb/blob/main/CHANGELOG.rst)부터 인덱스가 중복된 테이블을 거부한다. 그래서 이 버그는 그 검사를 거치지 않고 저장소에 들어간 테이블에서만 나타나는 것으로 보인다.

그래서 테스트에서는 검사 함수를 `monkeypatch`로 끄고 그런 테이블을 만들었다.

```python
monkeypatch.setattr(
    audb.core.publish, "_check_for_duplicates", lambda *args, **kwargs: None
)
```

컬럼 값도 `Column.set()` 대신 `Table.df`로 직접 넣었다. `Column.set()`은 중복 인덱스를 처리하지 못한다.

스트리밍 조건은 `batch_size=1`, `buffer_size=4`, `shuffle=True`다. 위 표의 첫 줄에 해당하는 조건이라 시드를 고정하지 않아도 수정 전 코드는 한 행을 잃는다. PR에 적은 결과는 수정 전 `main`에서 4행 중 3행, 수정 후 4행이다. 확인은 행 수가 아니라 값으로 한다.

```python
assert sorted(df["quality"]) == [0, 1, 2, 3]
```

셔플이라 순서는 매번 달라질 수 있어서 정렬해서 비교한다.

## 테스트 결과와 머지

Windows, Python 3.14, pandas 3.1.2에서 `tests/test_stream.py`는 166개가 통과하고 1개가 실패했다. 실패한 테스트는 `mediainfo`가 설치돼 있지 않아서였고, 수정 없이도 똑같이 실패했다. PR은 12월 14일에 머지됐다. 변경량은 +39/-1이고 그중 38줄이 테스트다.

![audeering/audb PR #610, merged](/assets/img/posts/audb-shuffle-duplicate-index/pr.webp)

## 인덱스를 새로 만들면 안 되나

**Q. `reset_index()`로 고유한 인덱스를 만들고 `drop`을 써도 되지 않나?**

된다. 다만 배치는 원래 파일 인덱스로 돌려줘야 해서, 인덱스를 복원하는 단계가 하나 더 생긴다. 지우려는 대상이 "앞의 n행"이면 위치로 자르는 편이 그 뜻을 그대로 드러낸다.

**Q. pandas에서 `drop(index=...)`를 쓸 때 무엇을 확인해야 하나?**

인덱스가 고유한지다. `df.index.is_unique`로 볼 수 있다. 고유하다는 보장이 없으면 `drop`은 "이 행"이 아니라 "이 라벨의 모든 행"을 지운다.

## 참고 자료

- [audeering/audb#610](https://github.com/audeering/audb/pull/610), [이슈 #608](https://github.com/audeering/audb/issues/608)
- [audb/core/stream.py](https://github.com/audeering/audb/blob/main/audb/core/stream.py), [CHANGELOG.rst](https://github.com/audeering/audb/blob/main/CHANGELOG.rst)
- [pandas: DataFrame.drop](https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.drop.html), [DataFrame.iloc](https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.iloc.html)

## English summary

I fixed a bug in audb where shuffled streaming could lose rows without any error. The batch was taken from the buffer by position but removed by index label, so a waiting row with the same label was removed too. I now slice the buffer by position, as the issue proposed, so selecting and removing follow the same rule.
