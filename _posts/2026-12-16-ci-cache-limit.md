---
title: "아무도 다시 읽지 않는 GitHub Actions 캐시가 10GB를 채운다"
date: 2026-12-16 06:00:00 +0900
categories: [Platform & Infra, GitHub Actions]
tags: [open-source, github-actions, cache, ci]
description: "pull_request 실행이 저장한 캐시는 그 PR만 읽을 수 있는데 저장소 용량은 같이 쓴다. 한 번도 적중하지 않는 키까지, 여러 오픈소스 저장소의 캐시 낭비를 고친 PR을 정리했다."
image:
  path: /assets/img/posts/ci-cache-limit/thumb.webp
  alt: "ast-grep/ast-grep PR #3185 화면"
---

2026년 12월 14일, `roboflow/supervision`의 Actions 캐시는 12.3GB였다. 기본 한도 10GB를 넘긴 상태였고, 6.58GB는 PR 5개가 저장한 것이었다. `develop`도 다른 PR도 읽을 수 없는 캐시다.

이런 낭비를 고치는 PR을 여러 저장소에 보냈다. `ast-grep`, `supervision`, `orca`, `xtable` 네 건은 머지됐다. `faiss`는 GitHub에서는 closed지만 Meta 내부 import를 거쳐 [커밋](https://github.com/facebookresearch/faiss/commit/3634d63b734440a1bc3895bae9e2293c69799fe2)으로 반영됐다. 나머지는 아직 열려 있다.

## PR이 저장한 캐시는 누가 읽나

Actions 캐시는 실행과 실행 사이에 의존성이나 빌드 결과를 넘기는 저장소다. 키가 정확히 같으면 적중(hit)이다. `restore-keys`를 적어 두면 앞부분만 같은 캐시도 복원한다.

아무 캐시나 읽을 수 있는 것은 아니다. 실행은 자기 ref와 기본 브랜치의 캐시를 복원하고, PR 실행은 base 브랜치의 캐시도 읽는다. `pull_request` 실행이 저장한 캐시는 `refs/pull/N/merge`에 묶여서 그 PR을 다시 돌릴 때만 쓸 수 있다.

용량은 저장소 전체가 같이 쓴다. 기본 한도는 10GB이고, 늘릴 수 있지만 넘는 만큼은 과금된다. 한도를 넘으면 마지막 접근이 오래된 것부터 지운다. 7일 넘게 아무도 안 읽은 캐시도 지워진다.

방금 만든 PR 캐시는 접근 시각이 최신이다. 하루에 한 번 읽는 기본 브랜치 캐시가 먼저 밀려날 수 있다.

## 실제로 밀려나는 게 보이나

`ast-grep`에서는 보였다. clippy 잡의 키가 `github.sha`라서 main push와 PR 실행마다 약 600MB가 새로 쌓였다. 12월 14일 기준 전체 9.72GB 중 약 5.3GB가 이 캐시 9개였다.

같은 날 스케줄로 도는 NAPI 빌드 로그에는 이런 줄이 남았다.

```text
Cache not found for input keys: x86_64-unknown-linux-gnu-cargo-registry
```

이 키는 고정 문자열이고 12일과 13일에는 복원됐다. 키가 바뀐 게 아니라 캐시가 지워진 것이다.

고친 [#3185](https://github.com/ast-grep/ast-grep/pull/3185)는 키를 `Cargo.lock` 해시로 바꾸고, 복원과 저장을 나눠 main push에서만 저장한다.

{% raw %}
```yaml
- uses: actions/cache/restore@v6
  id: cache
  with:
    path: target/   # registry, git 경로는 생략
    key: ${{ runner.os }}-cargo-${{ hashFiles('**/Cargo.lock') }}
    restore-keys: ${{ runner.os }}-cargo-
# ... fmt, clippy ...
- uses: actions/cache/save@v6
  if: github.event_name == 'push' && steps.cache.outputs.cache-hit != 'true'
  with:
    path: target/
    key: ${{ steps.cache.outputs.cache-primary-key }}
```
{% endraw %}

대가는 있다. `target/`이 `Cargo.lock`이 바뀔 때만 갱신돼서, 그 사이에는 워크스페이스 크레이트를 조금 오래된 상태에서 다시 빌드한다. PR을 올릴 때 확인하니 최근 7일 동안 `Cargo.lock`은 8번 바뀌었다.

![ast-grep PR #3185 화면](/assets/img/posts/ci-cache-limit/pr-3185.webp){: width="2200" height="1210" }
_#3185 본문. 캐시 목록 API로 잰 수치를 그대로 적었다_

## PR에서 저장만 끄면 느려지지 않나

대부분의 PR은 차이가 없다. `supervision`의 평범한 PR 실행은 `develop` 캐시에 적중해서 원래도 저장하지 않았다. PR 캐시는 lock 파일이나 키를 바꾼 PR에서만 생겼다. [#3286](https://github.com/roboflow/supervision/pull/3286)은 `setup-uv` 단계에 `save-cache`를 넣었다.

{% raw %}
```yaml
save-cache: ${{ github.event_name != 'pull_request' }}
```
{% endraw %}

손해를 보는 쪽은 lock 파일을 바꾼 PR이다. 다음 push부터 자기 캐시를 못 쓰고 의존성을 다시 받는다.

`faiss` [#6091](https://github.com/facebookresearch/faiss/pull/6091)에서 메인테이너가 물은 것도 이 지점이었다. 공간 부족 때문에 `main`이 캐시를 놓친 적을 봤느냐, PR을 반복해 고치면 자기 오브젝트를 재사용 못 하지 않느냐는 질문이었다. 첫 질문에는 재지 못했다고 답했다. 두 번째 우려는 맞다. 그런 트레이드오프가 있다. 다만 표본으로 본 재push 한 건은 원래도 `main` 캐시에서 복원하고 있어서 ccache 적중률이 앞뒤 모두 71.39%였다.

## 저장은 되는데 적중하지 않는 키

PR 범위와 상관없이 낭비되는 경우도 있다. `orca`의 모바일 웹 번들 캐시는 `mobile/**`, `src/shared/**`, lock 파일 등을 해시했다. 24시간 동안 `main`에는 `mobile/**`를 바꾼 커밋이 89개, `src/shared/**`를 바꾼 커밋이 171개 들어왔다. `main`의 캐시 9개는 모두 `last_accessed_at`이 `created_at`과 같았다. 한 번도 읽히지 않았다는 뜻이다.

그렇다고 해시 대상을 줄이면 오래된 번들이 쓰일 수 있고, 그대로 두면 두 디렉터리가 자주 바뀌어 적중하기 어렵다. [#67611](https://github.com/stablyai/orca/pull/67611)은 캐시 단계를 지웠다.

## 아직 열려 있는 20건

| 고친 방식 | PR |
|---|---|
| PR에서는 저장하지 않기 | [xtable#1074](https://github.com/apache/incubator-xtable/pull/1074), [elasticjob#2652](https://github.com/apache/shardingsphere-elasticjob/pull/2652), [logging-parent#539](https://github.com/apache/logging-parent/pull/539), [dolphinscheduler#18915](https://github.com/apache/dolphinscheduler/pull/18915), [starship#7978](https://github.com/starship/starship/pull/7978), [dspy#11105](https://github.com/stanfordnlp/dspy/pull/11105), [sglang#57744](https://github.com/sgl-project/sglang/pull/57744), [camel#4624](https://github.com/camel-ai/camel/pull/4624), [kyuubi#7908](https://github.com/apache/kyuubi/pull/7908), [hive#7037](https://github.com/apache/hive/pull/7037) |
| 재사용이 어렵거나 자리만 차지하는 캐시 빼기 | [doris#71914](https://github.com/apache/doris/pull/71914), [loki#27179](https://github.com/grafana/loki/pull/27179), [posthog#150429](https://github.com/PostHog/posthog/pull/150429), [langchainjs#12531](https://github.com/langchain-ai/langchainjs/pull/12531), [zenml#5547](https://github.com/zenml-io/zenml/pull/5547), [AutoGPT#18140](https://github.com/Significant-Gravitas/AutoGPT/pull/18140), [opendal#9808](https://github.com/apache/opendal/pull/9808) |
| 죽었거나 겹친 캐시 단계 지우기 | [mem0#8334](https://github.com/mem0ai/mem0/pull/8334), [rocketmq#11715](https://github.com/apache/rocketmq/pull/11715), [pinot#20545](https://github.com/apache/pinot/pull/20545) |

키가 문제인 예는 여기에도 있다. `zenml`은 키가 `run_id`로 끝나 정확히 맞는 일이 없었다. `rocketmq`는 checkout 전에 `hashFiles`를 불러 키가 늘 `Linux-maven-`이었고, 처음 저장한 캐시를 계속 복원했다.

`kyuubi` 리뷰에서는 release 브랜치가 다른 버전의 아카이브를 쓴다는 지적을 받아 `branch-*` push도 저장하게 했다. 저장 단계도 압축 해제 뒤로 옮겨, 깨진 아카이브가 캐시에 남지 않게 했다. `starship`에서는 `cache-mode` 키를 써 달라는 요청이 있었다. 거기서는 `github` 컨텍스트를 참조할 수 없어 브랜치 조건을 걸지 못했고, `save-if`를 유지한 채 승인받았다.

## 머지 뒤의 캐시 목록

12월 15일(UTC)에 다시 조회했다. `supervision`의 PR 범위 캐시는 6.58GB에서 0.39GB로 줄었고 `develop`은 5.76GB에서 7.82GB가 됐다. `release/latest`의 1.80GB까지 더하면 10.0GB로, 여전히 한도에 걸쳐 있다. 남은 문제는 브랜치 캐시의 크기와 개수다.

`ast-grep`에는 머지 이후 새로 생긴 PR 범위 `Linux-<sha>` 캐시가 없었고, `main`에 새 키로 저장된 캐시는 188MB였다.

## 키와 점검에 관한 두 가지

### restore-keys가 있는데 키를 왜 신경 쓰나

앞부분 일치로 복원해도 정확한 적중이 아니면 `actions/cache`는 잡이 성공한 뒤 새 캐시를 저장한다. 키에 sha나 `run_id`가 들어가면 매번 새 항목이 생긴다.

### 내 저장소에서는 무엇부터 보나

`gh api repos/OWNER/REPO/actions/caches --paginate`로 `ref`, `size_in_bytes`, `last_accessed_at`을 본다. `refs/pull/`의 합계를 보면 PR 캐시가 얼마나 차지하는지 알 수 있고, 만든 뒤 한 번도 안 읽힌 항목을 보면 적중하지 않는 키를 찾을 수 있다.

## 참고 자료

- [GitHub Docs: Dependency caching reference](https://docs.github.com/en/actions/reference/workflows-and-actions/dependency-caching)
- [ast-grep#3185](https://github.com/ast-grep/ast-grep/pull/3185), [supervision#3286](https://github.com/roboflow/supervision/pull/3286), [orca#67611](https://github.com/stablyai/orca/pull/67611), [faiss#6091](https://github.com/facebookresearch/faiss/pull/6091)
- [orca 이슈 #67606](https://github.com/stablyai/orca/issues/67606)

## English summary

I fixed GitHub Actions cache waste in several open source repositories. A cache saved by a pull request run can only be restored by that pull request, but it still uses the shared repository limit. Some keys also change so often that they never hit. Where a cache is never reused, I remove it. Where it is worth keeping, I restore on every run and save only from trusted branches, because the default branch cache is the one every pull request can read.
