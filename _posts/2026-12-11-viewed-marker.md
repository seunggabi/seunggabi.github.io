---
title: "GitHub PR과 이슈에 나만 보이는 Viewed 체크박스, Viewed Marker"
date: 2026-12-11 01:00:00 +0900
categories: [AI & Tooling, Browser Extension]
tags: [open-source, github, chrome-extension, whale, javascript, manifest-v3]
description: "GitHub에는 파일 단위 Viewed 체크박스는 있지만 PR과 이슈 단위는 없다. 목록과 상세 페이지 제목 앞에 나만 보이는 체크박스를 붙이는 브라우저 확장을 만들었다. 목록 행과 제목을 찾는 방법, 바뀐 항목을 표시하는 기준, 권한을 storage 하나로 줄인 이유, 번들러 없는 빌드와 두 스토어 등록을 적었다."
---

PR을 리뷰할 때 Files changed 탭에서 파일마다 Viewed 체크박스를 누를 수 있고, 그 뒤에 파일이 바뀌면 체크가 풀린다. 그런데 PR이나 이슈 자체에는 이런 표시가 없다. 여러 저장소의 열린 PR 수십 개를 다시 훑다 보면 어느 것을 이미 봤는지 기억에 의존하게 된다.

표시할 방법이 아예 없지는 않다. 라벨을 붙이거나, 리액션을 달거나, 댓글을 쓰면 된다. 하지만 셋 다 공개라서 다른 사람에게는 소음이 된다. 알림 inbox는 내가 알림을 받은 항목만 다루므로 아무 목록이나 검색 결과에는 쓸 수 없다.

그래서 PR·이슈 목록의 제목 앞과 상세 페이지의 제목 앞에 나만 보이는 체크박스를 붙이는 브라우저 확장 [Viewed Marker](https://github.com/seunggabi/chrome-viewed-marker)를 만들었다. [Chrome Web Store](https://chromewebstore.google.com/detail/viewed-marker/ibakfebicgfaibgmfjcdmmjbcignodjj)와 [Whale Store](https://store.whale.naver.com/detail/bpapdopeeonajpbkcmaadgfkhihijcol)에 올라가 있다.

![PR 목록에 붙은 Viewed 체크박스](/assets/img/posts/viewed-marker/screenshot.png){: width="1280" height="800" }
_체크한 행은 흐리게 보인다_

## 무엇을 하나

- PR·이슈 목록에서 모든 제목 앞에 체크박스를 붙인다. 체크한 행은 흐리게 보인다.
- PR·이슈 페이지에서도 제목 앞에 같은 체크박스를 붙인다.
- 체크한 뒤에 항목이 바뀌었으면 주황색 `!`로 "updated" 표시를 한다.
- 팝업에서 본 항목 숨기기, 내보내기(export), 가져오기(import), 전체 지우기를 할 수 있다.

GitHub에 기본 기능으로 넣어 달라는 제안도 [community discussion #215099](https://github.com/orgs/community/discussions/215099)로 올렸다. 행과 상세 페이지마다 나만 보이는 체크박스를 두고, 타임라인 이벤트나 알림은 만들지 않고, 새 커밋이나 댓글이 달리면 파일 단위 Viewed처럼 풀리거나 "updated since viewed"로 표시하고, `is:viewed` / `-is:viewed` 같은 검색 한정자(qualifier)를 지원해 달라는 내용이다. 제안을 올린 날 확장의 첫 커밋도 했다. 확장은 이 제안 중 검색 한정자를 뺀 나머지를 브라우저 안에서 흉내 낸 것이다.

## 목록 행은 어떻게 찾나

확장은 `github.com` 페이지에서만 도는 content script(웹 페이지 안에서 실행되는 확장 스크립트) `content.js` 하나다. 먼저 링크 주소에서 항목의 키를 만든다. 키는 `owner/repo#123` 꼴이고 소문자로 맞춘다.

```js
const ITEM_PATH = /^\/([^/]+)\/([^/]+)\/(?:pull|issues)\/(\d+)$/;
```

어려운 부분은 "어느 링크가 목록 행의 제목인가"였다. PR 주소를 가리키는 링크는 커밋 목록에도, 타임라인에도, 본문에도 있다. 그래서 제목 링크 셀렉터를 두 개로 좁혔다. 지금의 목록 UI와 예전 마크업이다.

```js
// Title links of list rows only: the current list UI, then the older markup.
// Anything looser also matches PR references in commit lists and timelines.
const TITLE_LINKS = [
  'a[data-testid$="listitem-title-link"]',
  '.js-issue-row a[id^="issue_"]',
];
const ROWS = 'li, [role="listitem"], .js-issue-row';
```

링크를 찾으면 `.markdown-body`(본문) 안에 있는 것은 건너뛰고, `closest(ROWS)`로 행을 찾는다. 체크박스는 제목 링크 바로 앞에 `button` 하나로 넣고, 행에는 `data-ghv-row` 속성으로 상태를 적는다. 흐리게 하거나(`opacity: 0.45`) 숨기는 일은 `content.css`가 이 속성을 보고 한다.

클릭 처리에서 한 번 걸렸다. GitHub는 행을 누르는 순간 다시 그리는데, 이때 버튼이 바뀌어 버리면 누르고 뗀 사이에 click 이벤트가 버튼에 닿지 않는다. 그래서 `pointerdown`에서 바로 토글하고, click은 키보드로 누른 경우(`e.detail === 0`)에만 쓴다. 세 이벤트 모두 캡처 단계에서 받아 `preventDefault`와 `stopPropagation`을 부른다. 그래야 체크박스를 눌렀을 때 행의 링크로 이동하지 않는다.

```js
if (e.type === 'pointerdown' ? e.button === 0 : e.detail === 0) {
  toggle(btn.dataset.ghvKey);
}
```

## 상세 페이지의 제목은 어떻게 찾나

0.1.0은 상세 페이지 오른쪽 아래에 떠 있는 버튼을 붙였다. 0.1.1에서 목록과 같이 제목 앞에 체크박스를 붙이고, 제목을 못 찾을 때만 떠 있는 버튼을 쓰게 했다. 주소에 붙는 `/files`, `/commits`, `/checks`, `/changes`는 떼고 키를 만들기 때문에, PR의 어느 탭에 있든 같은 항목으로 본다.

그런데 0.1.1의 셀렉터 두 개(`h1 [data-testid="issue-title"]`, `h1 .js-issue-title`)로는 어떤 PR·이슈 페이지에서 제목을 찾지 못했다. GitHub가 페이지마다 다른 레이아웃을 내주고 있었기 때문이다. 0.1.2에서 셀렉터를 넷으로 늘렸다.

```js
// The title on a PR / issue page. GitHub serves several page layouts.
const PAGE_TITLE = [
  'h1 [data-testid="issue-title"]',
  'h1 > [class*="markdownTitle"]',
  'h1 > .markdown-title',
  'h1 .js-issue-title',
].join(',');
```

## 페이지 전환은 어떻게 따라가나

GitHub는 링크를 눌러도 페이지를 다시 불러오지 않고 내용만 바꾼다. content script는 처음 한 번만 실행되므로, 내용이 바뀔 때마다 다시 붙여야 한다. 그래서 `document.body` 전체에 `MutationObserver`를 걸고, `turbo:load` 이벤트(Turbo로 페이지 전환이 끝났을 때 나는 이벤트)도 받는다. 둘 다 `scan()`을 바로 부르지 않고 `schedule()`을 거친다.

```js
// Throttled, not debounced: a page that keeps mutating still gets scanned.
function schedule() {
  if (timer) return;
  timer = setTimeout(() => {
    timer = null;
    scan();
  }, 150);
}
```

debounce(멈출 때까지 미루기)가 아니라 throttle(일정 간격으로 한 번)이다. debounce로 하면 계속 바뀌는 페이지에서는 영영 스캔하지 않는다. 대신 `scan()`은 여러 번 불려도 결과가 같게 짰다. 제목 앞에 이미 같은 키의 버튼이 있으면 다시 만들지 않고, 속성은 값이 다를 때만 바꾼다(`setAttr`).

## "updated"는 무엇으로 판단하나

체크할 때 저장하는 것은 체크한 시각 하나다. 항목이 그 뒤에 바뀌었는지는 페이지가 이미 들고 있는 데이터로 판단한다. GitHub는 페이지를 처음 불러올 때 목록 데이터를 JSON으로 페이지에 넣어 둔다. 확장은 그 `script`를 읽는다.

```js
const scripts = document.querySelectorAll(
  'script[type="application/json"][data-target$="embeddedData"]'
);
```

JSON을 끝까지 내려가면서 `updatedAt` 문자열과 정수 `number`를 함께 가진 객체를 찾는다. 키는 `permalink`, `url`, `resourcePath` 중 하나에서 만들고, 없으면 `repoNameWithOwner`나 `repository.nameWithOwner`와 `number`로 만든다. URL이 PR·이슈 주소가 아니면 마일스톤이나 워크플로 실행 같은 다른 번호 붙은 객체이므로 버린다. 그 다음은 비교 한 줄이다.

```js
return upd && Date.parse(upd) > entry.at ? 'stale' : 'viewed';
```

`stale` 상태에서 체크박스를 누르면 다시 `viewed`로 바뀌고 체크 시각이 지금으로 갱신된다. 확장이 직접 네트워크 요청을 하지 않으므로, 페이지에 넣어 둔 데이터가 없으면 "updated" 표시도 없다. 이게 아래 한계 중 하나가 된다.

## 저장은 어떻게 하나

`chrome.storage.local`에 키 두 개만 쓴다.

```js
let viewed = {}; // { "owner/repo#123": { at: <ms when marked> } }
let hideViewed = false;
```

`viewed`는 항목 키에서 체크 시각(밀리초)으로 가는 객체이고, `hideViewed`는 팝업의 "본 항목 숨기기" 설정이다. 팝업에서 값을 바꾸면 content script가 `chrome.storage.onChanged`로 받아 바로 다시 그린다. 같은 GitHub 탭을 여러 개 열어 두어도 한쪽에서 체크하면 다른 탭에도 반영된다.

내보내기는 `viewed`를 그대로 `github-viewed.json` 파일로 내려받는다. 가져오기는 파일을 그대로 믿지 않는다. 키가 `owner/repo#번호` 꼴이고 `at`이 숫자인 항목만 받고, 미래 시각은 지금으로 자른다. 미래 시각으로 찍힌 항목은 영원히 "updated"가 뜨지 않기 때문이다. 이미 있는 항목과 겹치면 더 늦은 시각을 남긴다.

## 권한을 storage 하나로 줄인 이유

`manifest.json`의 `permissions`에는 `storage` 하나만 있다. content script가 `https://github.com/*`에서만 돌도록 `matches`에 적었고, 스토어에는 이 범위를 host 권한 사유로 따로 적었다.

| 필요해 보이는 것 | 실제로 한 방법 |
|---|---|
| 바뀐 항목 확인 | GitHub API를 부르지 않고 페이지에 들어 있는 JSON을 읽는다 |
| 내보내기 파일 저장 | `downloads` 권한 없이 팝업에서 Blob URL과 `<a download>`로 내려받는다 |
| 페이지 전환 감지 | `tabs`나 background script 없이 content script 안에서 DOM 변화를 본다 |

이렇게 하면 확장은 어떤 네트워크 요청도 하지 않는다. 표시는 이 브라우저 밖으로 나가지 않고, 확장을 지우면 함께 지워진다. [개인정보 처리방침](https://github.com/seunggabi/chrome-viewed-marker/blob/main/PRIVACY.md)에도 같은 내용을 적었다.

## 한계

README에 적은 한계는 세 가지다.

- 표시는 한 컴퓨터에만 남는다. 다른 컴퓨터로 옮기려면 내보내기와 가져오기를 쓴다.
- "updated" 표시는 페이지를 새로 불러와야 나온다. 페이지를 다시 불러오지 않고 다음 페이지로 넘기거나 필터를 바꿔 불러온 행은, 새로고침할 때까지 바뀌었어도 그냥 "viewed"로 보인다.
- 검색 결과 페이지(`/search`)는 지원하지 않는다.

두 번째는 앞에서 본 구조 그대로다. 확장이 직접 묻지 않으니 페이지에 넣어 둔 JSON이 없으면 알 방법이 없다. 그리고 discussion에 적은 `is:viewed` 같은 검색은 GitHub 서버가 표시를 알아야 하므로 확장으로는 할 수 없다.

## 빌드, 릴리스, 스토어

번들러도 의존성도 없다. 저장소 폴더가 곧 확장이라 `chrome://extensions`에서 개발자 모드를 켜고 폴더를 그대로 불러오면 된다. Whale에서는 `whale://extensions`다.

`build.sh`는 세 가지만 확인하고 zip을 만든다. `manifest.json`이 JSON으로 읽히는지, manifest가 가리키는 스크립트, CSS, 팝업, 아이콘 파일이 모두 있는지, `content.js`와 `popup.js`가 `node --check`를 통과하는지다. 결과는 `dist/viewed-marker-<version>.zip`이다. `./build.sh release`는 여기에 더해 `v<version>` 태그와 GitHub 릴리스를 만들고, 릴리스 노트 맨 위에 두 스토어 링크를 넣는다.

GitHub Actions(`.github/workflows/release.yml`)는 PR과 `main` 푸시마다 `./build.sh`를 돌린다. `main` 푸시일 때 `manifest.json`의 버전에 해당하는 태그가 원격에 아직 없으면 `./build.sh release`까지 돌린다. 그래서 릴리스는 manifest의 버전을 올리는 것으로 끝난다.

Chrome Web Store와 Whale Store 두 곳에 올렸다. 패키지는 `build.sh`가 만든 zip이고, 등록에 쓴 설명, 카테고리, 권한 사유, 개인정보 처리방침 URL은 `docs/store-listing.md`에 모아 두었다. Chrome Web Store 카테고리는 Developer Tools, Whale Store는 생산성이다. Edge, Brave 같은 Chromium 브라우저는 Chrome Web Store에서 설치할 수 있다.

## 스스로 묻고 답하기

### GitHub 마크업이 바뀌면 깨지지 않나

깨질 수 있다. 목록은 지금 UI와 예전 마크업을, 상세 페이지는 네 가지 레이아웃을 따로 적어 두었고, 상세 페이지에서 제목을 못 찾으면 떠 있는 버튼으로 물러난다. 0.1.2도 이렇게 못 찾는 레이아웃을 하나 더한 수정이었다.

### GitHub가 이 기능을 넣으면 확장은 필요 없나

확장 없이 쓰고 싶다면 그쪽이 낫다. 서버에 표시가 있으면 기기 사이에 따라오고, 검색도 된다. 그래서 README에도 discussion 링크를 걸고 공감을 눌러 달라고 적었다.

## 참고 자료

- [seunggabi/chrome-viewed-marker](https://github.com/seunggabi/chrome-viewed-marker)
- [Chrome Web Store: Viewed Marker](https://chromewebstore.google.com/detail/viewed-marker/ibakfebicgfaibgmfjcdmmjbcignodjj), [Whale Store: Viewed Marker](https://store.whale.naver.com/detail/bpapdopeeonajpbkcmaadgfkhihijcol)
- [GitHub community discussion #215099: Private "Viewed" marker for pull requests and issues in list views](https://github.com/orgs/community/discussions/215099)
- [Chrome 확장: chrome.storage API](https://developer.chrome.com/docs/extensions/reference/api/storage)

## English summary

GitHub has a "Viewed" checkbox for files in a pull request, but nothing for pull requests and issues themselves, and labels, reactions and comments are public. I wrote Viewed Marker, a browser extension that puts a private checkbox in front of every title in pull request and issue lists and on each item page. It finds list rows through two narrow title-link selectors, keeps up with GitHub's in-place page changes through a throttled MutationObserver and `turbo:load`, and flags an item as updated when the `updatedAt` in the JSON GitHub embeds on a full page load is later than the time it was marked. Marks live in `chrome.storage.local`, the only permission is `storage`, and the extension makes no network requests. There is no bundler: the repository folder is the extension, and CI creates a release whenever the manifest version is new. It is on the Chrome Web Store and the Whale Store, and I proposed the feature to GitHub in a community discussion.
