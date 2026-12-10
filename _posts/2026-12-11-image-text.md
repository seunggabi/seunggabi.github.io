---
title: "웹 이미지 속 글자를 Live Text처럼 드래그해 복사하는 확장, Image Text"
date: 2026-12-11 01:10:00 +0900
categories: [AI & Tooling, Browser Extension]
tags: [open-source, chrome-extension, native-messaging, ocr, macos, windows, powershell, swift]
description: "웹 페이지 이미지 속 글자를 드래그해 선택하고 복사하는 Chromium 확장 Image Text를 만들었다. OCR을 기기 안에서 돌리려고 native messaging host를 둔 이유, 인식한 글자를 페이지가 읽지 못하게 확장 출처 프레임에 올린 방법, Windows host에서 만난 두 문제를 정리했다."
---

macOS에서는 사진 속 글자를 드래그해 복사할 수 있다. Live Text라는 기능이다. 그런데 브라우저에 떠 있는 웹 페이지의 이미지에서는 이게 되지 않는다. 배너, 캡처 화면, 프로필 배경 사진 속 글자를 옮기려면 손으로 다시 쳐야 한다.

그래서 웹 페이지 이미지 속 글자를 마우스로 드래그해 선택하고 복사하게 하는 Chromium 확장(Manifest V3) [Image Text](https://github.com/seunggabi/chrome-image-text)를 만들었다. 글자 인식(OCR)은 이 컴퓨터 안에서만 하고, 이미지를 외부 서버로 보내지 않는다. Chrome 웹 스토어와 Whale 스토어에 1.0.2를 올려 두었는데 아직 심사 중이고 공개 게시는 확인하지 못했다. 그래서 지금은 저장소에서 직접 설치한다. 방법은 [README의 설치 절](https://github.com/seunggabi/chrome-image-text#설치-macos)에 있다.

![이미지 위에 마우스를 올리고 글자를 드래그해 복사한 뒤 붙여넣는 화면](/assets/img/posts/image-text/demo.gif)

쓰는 법은 단순하다. 이미지 위에 마우스를 올리고 약 0.3초(`HOVER_DELAY_MS = 300`) 기다리면 그 이미지 하나만 인식한다. 글자 위에서는 커서가 I-beam으로 바뀌고, 드래그한 뒤 `Cmd+C`(Windows는 `Ctrl+C`)로 복사한다. 여러 줄을 고르면 줄바꿈도 그대로 들어간다. 글자가 없는 곳을 누르면 원래대로 이미지나 링크가 눌린다.

## 왜 확장만으로는 안 되나

확장의 JavaScript는 macOS의 Apple Vision이나 Windows의 `Windows.Media.Ocr` 같은 OS의 OCR 기능을 직접 부를 수 없다. 이 기능을 쓰려면 OS에서 도는 프로그램이 하나 있어야 한다.

브라우저에는 이럴 때 쓰는 통로가 있다. native messaging(확장이 로컬 프로그램을 띄워 stdin/stdout으로 메시지를 주고받는 방식)이다. 메시지 하나는 4바이트 길이 뒤에 JSON 본문이 붙은 프레임이다. 브라우저가 띄우는 이 로컬 프로그램을 host라고 부른다. [Chrome 문서](https://developer.chrome.com/docs/extensions/develop/concepts/native-messaging)에 따르면 host에서 브라우저로 가는 메시지는 최대 1 MB, 반대 방향은 최대 64 MiB다. 그래서 확장은 이미지의 긴 변을 4096px 이하로 줄여 보내고, host는 응답이 1,000,000바이트를 넘으면 단어별 상자를 뺀다.

흐름은 이렇다. 콘텐츠 스크립트(`content.js`)가 사용자가 실제로 마우스를 올린 이미지만 서비스 워커에 요청한다. 서비스 워커(`background.js`)는 쿠키 없이(`credentials: 'omit'`) 이미지를 가져오고, `blob:` 이미지나 CSS 배경처럼 가져올 수 없는 것은 `captureVisibleTab`으로 화면의 그 부분을 잘라 쓴다. 그리고 흰 배경에 합성한 PNG로 다시 만들어 `connectNative` 포트로 host에 보낸다. 포트는 열어 두었다가 5분(`HOST_IDLE_MS`) 동안 쓰지 않으면 끊는다. 메시지 형식은 `PROTOCOL.md`에 적어 두고 macOS와 Windows host가 같이 따른다.

## 인식한 글자를 페이지에 넣지 않는다

가장 쉬운 방법은 이미지 위에 투명한 `<span>`을 깔고 글자를 넣는 것이다. 하지만 그러면 글자가 페이지 문서 안에 들어가고, 페이지 스크립트가 DOM이나 `getSelection()`으로 읽을 수 있다. 사용자는 글자를 복사하려 했을 뿐인데, 확장이 인식 결과를 페이지에 넘겨주는 셈이다.

그래서 글자는 확장 출처의 프레임(`layer.html`, 이하 글자층) 안에만 둔다. 출처가 다르니 페이지 스크립트는 그 안의 DOM이나 선택을 읽지 못한다. 콘텐츠 스크립트도 글자를 받지 않고, 줄 상자 위치와 일회용 토큰만 받는다.

글자를 글자층에 전달하는 길은 이렇다.

| 단계 | 하는 일 |
|---|---|
| 1 | 콘텐츠 스크립트가 이미지 위에 `layer.html` 프레임을 띄운다. 주소에는 비밀을 넣지 않는다 |
| 2 | 글자층이 임의의 nonce로 서비스 워커에 인사(`layer-hello`)하고, 같은 nonce를 부모에게 알린다(`itx-hello`) |
| 3 | 콘텐츠 스크립트는 자기가 만든 프레임에서 온 nonce만 자기 토큰과 함께 서비스 워커에 넘긴다 |
| 4 | 서비스 워커는 같은 탭이고 토큰이 그 탭 것이면, 인사를 보낸 바로 그 프레임에만 글자로 답한다 |

그래서 페이지가 `layer.html`을 자기 프레임으로 띄워도 글자를 받지 못한다. 글자층은 부모 페이지의 `postMessage`를 받지 않고, 부모에게는 인사, 준비됨, 누름·뗌 같은 비밀이 아닌 신호만 보낸다. 받은 글자는 PDF.js 텍스트 레이어처럼 줄 상자 높이로 글자 크기를 정하고 `scaleX`로 너비를 맞춰 투명하게 그린다. 선택과 복사가 이 프레임 안에서 일어나므로 페이지가 `user-select: none`을 걸어도 상관없다.

프레임이 이미지 전체를 덮으면 링크로 감싼 이미지에서 링크가 눌리지 않는다. 그래서 프레임에 줄 상자 근처(`BOX_PAD = 12`px 여유)만 남기는 `clip-path`를 건다. 1.0.1([#7](https://github.com/seunggabi/chrome-image-text/pull/7))에서는 글자 위에 도착하자마자 눌러 끌면 링크 끌기가 시작되던 문제를 고쳤다. 준비된 프레임은 `clip-path` 영역에서 늘 마우스를 받고, 누르고 있는 동안에만 `clip-path`를 풀어 줄 끝 너머로 끌어도 선택이 이어지게 했다.

### 어두운 테마에서 이미지가 하얗게 가려지던 문제

GitHub PR 페이지처럼 어두운 테마인 페이지에서 글자층 프레임이 흰 배경으로 이미지를 덮었다. 투명해야 할 프레임이 하얗게 칠해진 것이다. 프레임 요소와 글자층 문서의 color-scheme을 둘 다 `only light`로 맞춰 투명 배경을 유지하게 고쳤다([#2](https://github.com/seunggabi/chrome-image-text/pull/2)). 이때는 실제 GitHub 페이지에서 손으로만 확인했고, #7에서 어두운 테마 페이지의 스크린샷 픽셀을 비교하는 회귀 시험을 넣었다.

## 프레임이 돌지 않는 문서: 상자 방식

raw.githubusercontent.com에서 이미지를 직접 연 탭처럼 CSP `sandbox`가 붙은 문서가 있다. 이런 문서는 출처가 opaque(`"null"`)이고, 하위 프레임도 sandbox를 물려받아 글자층 프레임의 스크립트가 돌지 않는다.

이런 문서에서는 글자 없는 상자만으로 선택을 그리는 상자 방식을 쓴다([#2](https://github.com/seunggabi/chrome-image-text/pull/2)). 콘텐츠 스크립트는 글자 없이 줄·단어 상자만 갖는다. `Cmd+C`를 누르면 선택 범위(줄·단어 번호)만 서비스 워커에 보내고, 서비스 워커가 offscreen 문서로 클립보드에 쓴다. 그래서 이때 `offscreen`, `clipboardWrite` 권한이 늘었다. 글자는 이때도 페이지 문서에 들어가지 않는다.

대신 선택은 단어 단위이고, 오른쪽 클릭 메뉴의 "복사"는 안 된다. 상자와 하이라이트는 닫힌 shadow root 안에 두지만 이건 노출을 줄이는 정도이고 기밀 경계는 아니다. 드래그가 페이지 문서 안에서 일어나므로 페이지는 누른 곳과 뗀 곳의 좌표로 어느 줄의 어디쯤을 골랐는지 추정할 수 있다. 무엇이 복사됐는지는 모른다.

상자 방식은 출처가 opaque인 문서에서만 쓴다. 출처가 있는 문서에서 글자층 프레임이 1.5초(`LAYER_HELLO_TIMEOUT_MS`) 안에 인사하지 않으면 상자 방식으로 낮추지 않고 글자층을 닫는다. 페이지가 일부러 프레임을 방해해 노출이 더 많은 상자 방식을 쓰게 만들 수 없게 하려는 것이다.

## macOS host: Apple Vision

macOS host는 Swift 파일 하나(`host/main.swift`)다. `install.sh`가 `swiftc`로 컴파일해 `~/Library/Application Support/chrome-image-text/`에 두고, 설치된 Chromium 계열 브라우저마다 `NativeMessagingHosts/com.seunggabi.image_text.json`을 등록한다. 인식은 `VNRecognizeTextRequest`로 한다.

```swift
func makeRequest() -> VNRecognizeTextRequest {
    let req = VNRecognizeTextRequest()
    req.recognitionLevel = .accurate
    req.recognitionLanguages = ["ko-KR", "en-US"]
    req.usesLanguageCorrection = true
    return req
}
```

처음 실행될 때는 인식 모델을 불러오느라 수십 초 걸릴 수 있고, 그다음부터는 1초 안팎이다. Whale은 macOS에서 Naver Whale 5.41(Chromium 156)을 headless로 띄워 host 연결과 드래그·복사를 확인했다. 창이 뜨는 일반 모드와 시스템 클립보드 복사는 자동 시험으로 확인하지 않았다.

## Windows host: PowerShell 5.1과 WinRT

Windows에는 `Windows.Media.Ocr.OcrEngine`(WinRT)이 들어 있다. 이걸 부르는 방법으로 Windows PowerShell 5.1 스크립트(`windows/host.ps1`)를 골랐다. Windows 10/11에는 PowerShell 5.1(.NET Framework 4.x)이 항상 있으니 컴파일러나 별도 런타임을 설치하지 않아도 된다. 반대로 PowerShell 7(`pwsh`)은 .NET 5부터 WinRT 기본 지원이 빠져 이 방식으로 부를 수 없다. 그래서 브라우저가 실행하는 `host.bat`은 5.1의 경로를 직접 적는다.

```bat
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -File "%~dp0host.ps1" %*
```

Chrome은 `.exe`가 아닌 host를 `cmd.exe`로 띄우므로 `.bat` 래퍼가 그대로 동작한다. `install.ps1`은 host를 `%LOCALAPPDATA%\chrome-image-text\`에 복사하고 HKCU 레지스트리에 manifest 경로를 적는다. Chrome과 Edge의 키는 공식 문서를 따랐다. Whale의 키(`Software\Naver\Naver Whale\NativeMessagingHosts`)는 문서를 찾지 못해, Whale의 정책 키와 설치 폴더 이름이 Chrome처럼 같은 규칙을 따른다고 보고 고른 추정이다. 아직 확인하지 않았다. Chrome 키도 늘 등록하므로, Whale이 Chromium 원본처럼 Chrome 키를 읽는다면 그것으로 된다.

Windows OCR 엔진에는 macOS와 다른 성질이 둘 있었다. 하나는 한국어 엔진이 결과를 글자 하나씩 단어로 줄 때가 있다는 것이다. 그래서 앞 조각의 끝 글자와 뒤 조각의 첫 글자가 둘 다 한글·한자·가나이고, 둘 사이 간격이 줄 높이의 일정 비율(`$CjkMergeGapRatio`)보다 좁으면 한 단어로 붙인다. 다른 하나는 `OcrLine`에 상자가 없다는 것이다. 줄 상자는 단어 상자의 합집합으로 만든다.

## Windows에서 만난 문제 1: 한국어 엔진이 영어를 못 읽는다

한국어·영어 OCR 언어가 설치된 Windows 11 PC에서 `windows\test.ps1 -Installed`를 돌리자 25개 항목 중 3개가 실패했다([#8](https://github.com/seunggabi/chrome-image-text/pull/8)).

| 그린 글자 | 인식 결과 |
|---|---|
| `Hello World 2026` | `HelIO World 2026` |
| `Wide Image Test` | `Wide lmage Test` |
| `문장입니다` | `문장입 니다` |

앞의 둘은 한국어 엔진이 라틴 문자 `l`과 `I`를 헷갈린 것이다. 같은 이미지를 `en-US` 엔진으로 읽으면 맞게 나오고, 단어 상자도 같았다. 그래서 기본 엔진이 영어가 아니고 `en-US`가 설치돼 있으면 영어 엔진을 보조로 만든다. 기본 엔진 결과에 라틴 문자가 있고 CJK 글자가 없는 단어가 하나라도 있을 때만 영어 엔진을 한 번 더 돌리므로, 한글만 있는 이미지는 느려지지 않는다. 그런 단어마다 영어 엔진 단어 중 상자가 IoU(두 상자의 교집합 넓이를 합집합 넓이로 나눈 값) 0.5 이상 겹치는 것의 글자로 바꾼다. 단어 상자와 줄 구성은 기본 엔진 것을 그대로 쓴다.

```powershell
# 영문 단어를 영어 엔진 결과로 바꿀 때 두 box가 같은 단어라고 볼 최소 IoU
$LatinMatchIoU = 0.5

# 영문 글자가 있고 CJK 글자가 없는 단어
function Test-LatinWord([string]$Text) {
    if ($Text -cnotmatch '[A-Za-z]') { return $false }
    foreach ($c in $Text.ToCharArray()) { if (Test-Cjk $c) { return $false } }
    return $true
}
```

세 번째는 앞에서 말한 글자 조각 붙이기의 기준이 좁았던 것이다. `문장입니다`의 두 조각 사이 간격은 줄 높이의 0.32였는데, 기준(`$CjkMergeGapRatio`)이 0.2라서 붙지 않았다. 실제 띄어쓰기는 0.49 이상이었다. 그래서 기준을 0.4로 올렸다. 다만 이 값은 맑은 고딕(Malgun Gothic) 56px 한 가지로만 잰 것이다. 다른 글꼴과 크기에서는 다시 맞춰야 할 수 있다.

고친 뒤 같은 시험은 28개 통과, 0개 실패였다(고치기 전 22개 통과, 3개 실패). 이 변경을 담아 확장 버전을 1.0.2로 올렸다. ping 응답의 `ocrLanguage`도 이제 `ko,en-US`처럼 보조 엔진까지 적는다.

## Windows에서 만난 문제 2: 메시지 길이 348109807

GitHub Actions에서 자가 시험이 첫 요청부터 멈춘 실행이 있었다([#9](https://github.com/seunggabi/chrome-image-text/pull/9)). runner에 한국어 OCR 언어 설치가 성공한 실행이었다.

```text
[FAIL] 시험 중단 - host가 응답 도중 stdout을 닫았습니다
host.log: 메시지 길이 348109807이(가) 너무 큽니다. 종료합니다
```

host는 4바이트 길이가 64 MiB에 여유를 더한 `$MaxIncoming`보다 크면 스트림이 어긋났다고 보고 바로 끝낸다. 문제는 그 길이 값이었다. 348109807은 16진수로 `0x14BFBBEF`이고, little-endian 바이트 순서로 쓰면 `EF BB BF 14`다. 앞의 세 바이트는 UTF-8 BOM이고, 마지막 `14`는 ping 프레임 길이(20)의 첫 바이트다. host가 받은 stdin 맨 앞에 BOM이 끼어 있었던 것이다.

브라우저는 BOM을 보내지 않는다. 시험 스크립트가 .NET의 `Process`로 host를 띄우는데, 콘솔 입력 코드 페이지가 65001(UTF-8)이면 .NET Framework가 `StandardInput`을 만들면서 BOM을 먼저 써 넣는 것으로 보였다. 그래서 host가 아니라 `test.ps1`을 고쳤다. 코드 페이지가 65001일 때만 BOM 없는 UTF-8 인코딩으로 바꾸고, 코드 페이지 자체는 그대로 둔다.

```powershell
try {
    if ([Console]::InputEncoding.CodePage -eq 65001) { [Console]::InputEncoding = New-Object System.Text.UTF8Encoding($false) }
} catch { }
$proc = [System.Diagnostics.Process]::Start($psi)
```

확실한 것은 여기까지다. 이 문제는 한국어 OCR 언어 설치가 성공한 실행에서 드러났고, 고친 뒤의 실행은 통과했다. 왜 그 조건에서 콘솔 입력 코드 페이지가 65001이 되는지는 확인하지 못했다. 실패한 실행 하나와 통과한 실행 하나뿐이라, 이 둘을 잇는 설명은 아직 추정이다.

## 시험은 어떻게 하나

확장 쪽은 `npm test`다. Playwright로 Chrome for Testing을 띄워 실제 확장과 실제 macOS host를 붙이고, 실제 마우스로 드래그해 `Cmd+C`로 복사한 내용을 기대 문자열과 비교한다. 링크 안 이미지, 어두운 테마, sandbox 문서, 화면 캡처 경로, 페이지가 글자를 읽으려는 시도까지 본다. 시험 수는 #2에서 59개, #7에서 67개였다. README의 보안 항목마다 이 시험으로 확인했는지(시험), 구현만 했는지(미시험)를 적었다.

Windows host는 `windows\test.ps1`이 자가 시험한다. host를 브라우저와 같은 방식(`cmd.exe /d /s /c`)으로 띄우고, 직접 그린 영문·한글 이미지와 깨진 입력, 너무 큰 PNG 등을 차례로 보내 글자와 상자 위치를 확인한다. 같은 스크립트를 GitHub Actions의 `windows-latest`에서 설치·삭제와 함께 돌린다([#6](https://github.com/seunggabi/chrome-image-text/pull/6)). runner에서는 한국어 OCR 언어 설치가 될 때도 있고 안 될 때도 있다. 첫 실행에서는 설치되지 않아 한글 항목이 SKIP됐고, #9를 고친 뒤의 실행에서는 설치된 상태로 28개 항목이 모두 통과했다.

## 아직 확인하지 않은 것

- 실제 Windows 브라우저에서 확장과 함께 쓰는 것. Windows host 자가 시험은 Windows 11 PC와 GitHub Actions에서 통과했지만, 브라우저가 host를 띄워 이미지를 드래그·복사하는 전체 흐름은 아직 확인하지 않았다. 그래서 README에는 Windows를 실험적이라고 적었다.
- Whale의 Windows 레지스트리 경로.
- CJK 조각 병합 기준 0.4가 맑은 고딕 56px 밖에서도 맞는지.
- BOM 문제에서 콘솔 입력 코드 페이지가 65001이 되는 조건.

## 스스로 묻고 답하기

### 페이지가 정말 아무것도 모르나

글자 내용은 모른다. 하지만 알 수 있는 것도 있다. 글자층이 생겼는지(그 이미지에 글자가 있는지), 줄 상자 위치(`clip-path` 스타일로 바로 읽힌다), 마우스가 줄 상자 위에 있는지, 글자 위에서 누르고 뗀 때다. README의 알려진 한계에 이 목록을 그대로 적었다.

### 기울어진 글자나 세로쓰기는 되나

고려하지 않았다. 상자는 수평으로만 둔다. 화면 캡처 경로는 화면에 보이는 부분만 인식한다.

## 참고 자료

- [seunggabi/chrome-image-text](https://github.com/seunggabi/chrome-image-text), [Windows host 문서](https://github.com/seunggabi/chrome-image-text/blob/main/windows/README.md)
- [#2 sandbox 문서 지원, 어두운 테마 수정](https://github.com/seunggabi/chrome-image-text/pull/2), [#7 1.0.1](https://github.com/seunggabi/chrome-image-text/pull/7), [#8 영문 보조 엔진](https://github.com/seunggabi/chrome-image-text/pull/8), [#9 BOM 수정](https://github.com/seunggabi/chrome-image-text/pull/9)
- [Chrome for Developers: Native messaging](https://developer.chrome.com/docs/extensions/develop/concepts/native-messaging)
- [Microsoft Edge: Native messaging](https://learn.microsoft.com/en-us/microsoft-edge/extensions/developer-guide/native-messaging)

## English summary

I built Image Text, a Chromium extension that lets you drag over text inside images on web pages and copy it, like Live Text on macOS. OCR runs on the device through a native messaging host: Apple Vision on macOS, and `Windows.Media.Ocr` called from Windows PowerShell 5.1 on Windows. The recognized text stays in an iframe from the extension's origin, so page scripts cannot read it, and sandboxed documents get a box-only fallback. On Windows, the host now re-reads Latin words with an English OCR engine, and a test run stopped because a UTF-8 BOM in the host's stdin was read as a message length of 348109807. The host self-test passes on a Windows 11 PC and on GitHub Actions, but I have not yet tried the extension in a real Windows browser. Both store listings are still in review, so for now you install it from the repository.
