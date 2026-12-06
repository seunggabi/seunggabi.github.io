---
title: "JetBrains IDE에서 .gitignore처럼 쓰는 인덱싱 제외 파일, Index Ignore"
date: 2026-12-06 07:30:00 +0900
categories: [AI & Tooling, JetBrains]
tags: [open-source, intellij, jetbrains, plugin, java, claude-code]
description: "에이전트 도구 폴더(.omc, .claude)와 빌드 결과물이 인덱스와 검색을 채우는 문제를 프로젝트 루트의 .indexignore 파일 하나로 푸는 JetBrains IDE 플러그인을 만들었다. .iml을 건드리지 않게 바꾼 과정, JetBrains가 만들고 있는 .analysisignore와의 관계, 플랫폼에 보낸 PR을 적었다."
---

Claude Code 같은 에이전트 도구를 쓰기 시작한 뒤로 저장소마다 `.omc/`, `.claude/` 같은 폴더가 생겼다. 계획, 로그, 소스 사본이 쌓이는 곳이다. IntelliJ는 이 폴더도 인덱싱한다. 그래서 Find in Files에서 같은 코드가 두세 번 나오고, Go to File에는 사본 파일이 섞이고, 인덱싱은 그만큼 오래 걸린다.

그래서 프로젝트 루트의 `.indexignore` 파일 하나로 인덱싱에서 뺄 폴더를 정하는 플러그인 [Index Ignore](https://github.com/seunggabi/jetbrains-index-ignore)를 만들었다. 문법은 `.gitignore`와 같다. [JetBrains Marketplace](https://plugins.jetbrains.com/plugin/37071-index-ignore)에 올려 두었고, 지금은 검토 중이다.

```gitignore
# .indexignore
.omc/
.claude/
/dist/
coverage/
**/__snapshots__/
!/coverage/keep/
```

## 이미 있는 제외 기능으로는 왜 안 되나

IntelliJ에도 폴더를 빼는 방법은 있다. 세 군데에 흩어져 있다.

| 방법 | 범위 | 아쉬운 점 |
|---|---|---|
| Settings → File Types → Ignored Files and Folders | 모든 프로젝트 | 이름으로만 고른다. `logs`를 넣으면 소스 안의 `logs` 패키지도 빠진다 |
| Project Structure → Modules → Exclude files | 모듈 하나 | 모듈마다 따로 적는다 |
| Mark Directory as → Excluded | 폴더 하나 | 한 번에 하나씩. 결과가 `.iml`에 저장된다 |

셋 다 저장소에 들어가서 팀이 같이 쓰는 파일이 아니다. 마지막 방법은 `.iml`(IntelliJ가 모듈 설정을 적는 XML 파일)을 바꾸므로, `.idea`를 커밋하는 팀이라면 쓸데없는 변경이 생긴다. `.gitignore`는 이미 모두가 읽을 줄 아는 형식이니, 같은 형식으로 쓰는 파일 하나가 있으면 됐다.

## 파일을 고치면 언제 적용되나

처음에는 저장할 때나 메뉴를 누를 때 적용했는데, 써 보니 언제 반영되는지 헷갈렸다. 그래서 버튼 없이 항상 자동으로 적용하게 바꿨다.

- 편집기에서 `.indexignore`를 고치고 타이핑을 멈춘 지 1초 뒤 (저장하지 않아도)
- 파일이 디스크에서 바뀔 때 (git checkout, pull, 다른 편집기)
- 프로젝트를 열 때
- 규칙에 맞는 폴더가 새로 생길 때 (빌드 뒤에 생긴 `dist/` 같은)

적용한 뒤에는 "Excluded 2 folders, indexing 1 again"처럼 무엇이 바뀌었는지 알림을 띄운다. 줄을 지우면 그 폴더는 다시 인덱싱된다. 손으로 Excluded 표시한 폴더는 파일에 없어도 그대로 둔다. 파일에 없는 폴더를 억지로 인덱스에 넣지는 않는다는 뜻이다.

## gitignore 문법은 어떻게 맞췄나

매처(matcher)는 IntelliJ 클래스를 쓰지 않는 Java 파일 하나(`IgnoreRules.java`)다. 한 줄을 정규식으로 바꾸고, 마지막으로 맞은 줄이 결과를 정한다.

| 패턴 | 뜻 |
|---|---|
| `name/` | 끝의 `/`: 폴더만 |
| `name` | 어느 깊이에 있든 이 이름 |
| `/name`, `a/b` | 앞이나 가운데에 `/`가 있으면 프로젝트 폴더 기준으로 고정 |
| `*` `?` `[a-z]` `[!a-z]` | 한 경로 조각 안에서 아무 글자 / 한 글자 / 글자 집합 |
| `**/x`, `a/**`, `a/**/b` | 폴더 여러 단계 |
| `!pattern` | 다시 포함 |
| `\#`, `\!`, `\ ` | 글자 그대로의 `#`, `!`, 끝 공백 |

Git과 같이, 제외된 폴더 안의 폴더는 `!`로 되살릴 수 없다. `/data/` 다음에 `!/data/keep/`을 쓰면 안 되고, `/data/*/` 다음에 `!/data/keep/`을 써야 한다. 테스트 44개가 빌드할 때마다 돈다.

## 기본 파일에는 무엇을 넣나

`.indexignore`가 없는 프로젝트를 열면 한 번만 기본 파일을 제안한다. 대화상자에는 체크박스 목록이 뜬다.

- 실제로 있는 도구 폴더: `.omc`, `.claude`, `dist`, `coverage`, `.next`, `.turbo`, `.pytest_cache`, `__pycache__`, `logs`, `tmp` 등
- 지금 손으로 제외해 둔 폴더
- `.gitignore`의 줄 중에서 실제 폴더에 맞는 것

반대로 `node_modules`, `build`, `out`, `target`, `.venv`는 `.gitignore`에 있어도 절대 제안하지 않는다. `node_modules`가 빠지면 JS/TS에서 패키지 코드로 이동과 자동완성이 깨진다. `.venv`에는 Python SDK가 있는 경우가 많다. `build`, `out`, `target`은 Gradle과 Maven이 이미 알아서 제외하고, 그 안에 생성된 소스가 있다. 편집기에서 이 이름을 적으면 약한 경고도 띄운다.

## .iml을 건드리지 않으려면

0.1.0은 `ContentEntry.addExcludeFolder`로 제외 폴더를 모듈에 넣었다. Mark Directory as → Excluded와 같은 방법이라 확실하게 동작했지만, 결과가 `.iml`에 남았다. 이 플러그인을 만든 이유 중 하나가 `.iml`에 흔적을 남기지 않는 것이었는데, 정작 플러그인이 `.iml`을 바꾸고 있었다.

0.2.0은 `DirectoryIndexExcludePolicy`(인덱스를 만들 때 플랫폼이 "이 URL들은 빼라"는 목록을 물어보는 확장점)를 구현한다. 플러그인은 지금 제외할 폴더 목록만 들고 있다가, 목록이 바뀌면 플랫폼에 다시 계산하라고 알린다.

```java
public final class ExcludePolicy implements DirectoryIndexExcludePolicy {
  @Override public String[] getExcludeUrlsForProject() {
    if (project.isDisposed()) return new String[0];
    return IndexIgnore.get(project).excluded().toArray(new String[0]);
  }
}
```

0.1.0이 `.iml`에 써 둔 항목은 자동으로 옮긴다. 이게 생각보다 까다로웠다. 프로젝트를 열자마자 지우면, IntelliJ가 시작하면서 `.iml`을 다시 읽어 지운 항목을 되살렸다. 그래서 5초 뒤에 지우고, 남은 게 없을 때까지 최대 6번 다시 확인한다. 손으로 만든 제외는 이 플러그인이 넣은 목록에 없으므로 건드리지 않는다.

## JetBrains도 같은 걸 만들고 있었다

관련 YouTrack 이슈를 찾다가 [IJPL-252267](https://youtrack.jetbrains.com/issue/IJPL-252267)을 발견했다. JetBrains가 `.analysisignore`라는 이름으로 같은 기능을 만들고 있었다. 이슈에 적힌 이유도 같았다. `.iml`이 바뀌고, 모듈이 바뀌면 제외가 가끔 사라지고, Bazel처럼 모듈 개념이 맞지 않는 빌드 도구에서는 쓸 수 없다는 것이다. intellij-community `master`에는 이미 코드가 들어가 있고, registry 키 `ide.analysisignore.file.enabled`로 켜고 끈다.

그래서 플러그인을 바꿨다. 0.2.0은 `.analysisignore`도 읽고 `.indexignore`와 합친다. 규칙을 `.analysisignore`에 적어 두면 기능이 정식으로 나왔을 때 플러그인만 지우면 된다.

다만 플랫폼의 매처는 아직 `!` 부정, `[a-z]` 같은 글자 집합, 이스케이프를 지원하지 않는다. 기본 제외 목록에는 `node_modules`, `.venv`, `/out/`, `/target/`이 들어 있고, AI 도구 폴더는 없다. 이 내용을 이슈에 [댓글](https://youtrack.jetbrains.com/issue/IJPL-252267#focus=Comments-27-14761713)로 남겼다.

## 플랫폼에 PR을 보내도 되나

intellij-community의 기여 안내에는 기능은 "사전 합의가 있을 때만" 받는다고 적혀 있다. 담당자가 정해진 이슈이기도 해서, 처음에는 댓글로 반응을 본 뒤에 PR을 보낼 생각이었다. 그래도 코드가 있으면 이야기가 구체적이 될 것 같아 먼저 보냈다. [JetBrains/intellij-community#3804](https://github.com/JetBrains/intellij-community/pull/3804)다. 본문에 합의 없이 보낸 PR이라 줄이거나 닫아도 된다고 적었다.

| 커밋 | 내용 |
|---|---|
| 1 | `.analysisignore`에 `!` 부정, `[a-z]`·`[!a-z]`, 이스케이프. `!` 줄이 없는 파일은 기존의 빠른 경로를 그대로 쓴다 |
| 2 | 기본 제외에 `.claude`, `.cursor`, `.omc` 추가. 거절되면 이 커밋만 빼도 되게 나눴다 |

IDE 전체를 빌드할 수 없어서 확인한 범위를 PR에 그대로 적었다. 바꾼 매처와 렉서 코드는 kotlinc로 따로 컴파일해 원래 테스트 클래스 두 개(63개)를 돌렸다. 또 임시 Git 저장소에서 패턴과 경로 68가지의 결과를 `git status --ignored`와 비교했다. IDE 픽스처 테스트와 일부 파일은 컴파일하지 못했고, JetBrains CI가 처음 돌리게 된다.

`!` 줄이 하나라도 있는 파일은 경로를 미리 등록할 수 없어서 조금 느려진다. 이 코드의 최근 커밋이 속도 개선이었으니 리뷰에서 수치를 물을 것 같다.

## 빌드는 어떻게 하나

Gradle을 쓰지 않는다. `build.sh`가 설치된 IntelliJ의 `lib/*.jar`를 classpath에 넣고 `javac`로 컴파일한 뒤, 테스트를 돌리고 jar를 만든다. 지원 버전은 2025.3 이상(since-build 253)이다. GitHub Actions도 IntelliJ 2025.3 tarball을 받아 같은 스크립트를 돈다. `plugin.xml`의 버전이 바뀌면 GitHub 릴리스를 만들고 JetBrains Marketplace에 올린다. Marketplace에는 [37071번](https://plugins.jetbrains.com/plugin/37071-index-ignore)으로 등록했고, 지금은 검토 중이다.

저장소 이름은 처음에 `intellij-index-ignore`였다가 `jetbrains-index-ignore`로 바꿨다. 플러그인이 `com.intellij.modules.platform` 하나에만 의존해서, WebStorm, PyCharm, GoLand 같은 모든 JetBrains IDE에서 동작하기 때문이다.

## 스스로 묻고 답하기

### 그냥 Ignored Files and Folders에 넣으면 되지 않나

이름이 겹치지 않는 폴더라면 그래도 된다. 하지만 설정이 IDE 전체에 걸리고, 경로가 아니라 이름으로만 고른다. `/logs/`처럼 루트의 폴더 하나만 빼거나 `**/__snapshots__/`처럼 패턴을 쓰려면 파일이 필요하다. 저장소에 들어가니 팀원도 같은 결과를 얻는다.

### 파일도 뺄 수 있나

폴더만 뺀다. `*.log`처럼 파일에만 맞는 줄은 아무 일도 하지 않는다. 파일은 Ignored Files and Folders를 쓴다.

### .analysisignore가 정식으로 나오면 플러그인은 필요 없나

`.analysisignore`만 쓴다면 필요 없어진다. 그때는 플러그인이 `.analysisignore`를 플랫폼에 맡기고, `.indexignore`와 기본 파일 제안만 남기는 버전을 낼 생각이다.

## 참고 자료

- [seunggabi/jetbrains-index-ignore](https://github.com/seunggabi/jetbrains-index-ignore), [JetBrains Marketplace: Index Ignore](https://plugins.jetbrains.com/plugin/37071-index-ignore)
- [IJPL-252267: Support .analysisignore files](https://youtrack.jetbrains.com/issue/IJPL-252267)
- [JetBrains/intellij-community#3804](https://github.com/JetBrains/intellij-community/pull/3804)
- [Git: gitignore 문서](https://git-scm.com/docs/gitignore)

## English summary

Agent tools such as Claude Code create folders like `.omc` and `.claude`, and IntelliJ indexes them, so search and Go to File fill up with copies. I wrote a plugin that reads a `.indexignore` file in `.gitignore` syntax and excludes the matching folders in every JetBrains IDE. It applies the file automatically, never touches exclusions made by hand, and since 0.2.0 it uses an exclude policy instead of writing to `.iml` files. JetBrains is building the same idea as `.analysisignore`, so the plugin reads that file too. I left feedback on the YouTrack issue and sent a pull request that adds negation, character classes, escapes and AI tool folders to the built-in matcher.
