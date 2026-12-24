---
title: "카페24 공유 호스팅에 Let's Encrypt 인증서를 넣고 갱신까지 자동으로 돌리기"
date: 2026-12-25 01:00:00 +0900
categories: [Platform & Infra, Security]
tags: [lets-encrypt, tls, certbot, acme-dns, cafe24, launchd, applescript]
description: "카페24 공유 웹호스팅의 오래된 PHP 사이트에 유료 SSL 없이 Let's Encrypt 인증서를 넣었다. HTTP-01이 막혀 DNS-01로 갔고, DNS API가 없어 acme-dns로 위임했고, 설치 API가 없어 브라우저를 스크립트로 조작했다. 남은 위험도 함께 적었다."
---

카페24 공유 웹호스팅에 올라가 있는 오래된 PHP 사이트를 https로 옮겼다. 호스팅 연장은 1년에 1만 원대인데 SSL 상품은 따로 사야 한다. 그런데 카페24 관리 화면에 이런 안내가 있다.

> SSL Basic 상품 구매 없이도 Let's Encrypt 인증서의 발급, 설치 및 연장 작업을 직접 수행할 수 있습니다

직접 해 보기로 했다. 2026년 12월에 첫 인증서를 받아 설치했고, 이어서 갱신을 자동으로 돌리는 스크립트를 만들었다. 막힌 곳이 세 군데였다. 하나는 앞단 프록시였고, 둘은 API가 없어서였다. 이 글은 그 순서대로 적는다. 도메인은 `example.com`로 바꿔 적었다.

## 확인 파일을 올리면 끝나지 않나

Let's Encrypt는 내가 그 도메인의 주인인지 확인한 뒤 인증서를 준다. 가장 흔한 방법이 HTTP-01이다. 사이트의 `/.well-known/acme-challenge/` 아래에 정해 준 파일을 올려 두면 Let's Encrypt가 http로 읽어 간다. FTP로 파일만 올리면 되니 공유 호스팅에 맞는 방법이다.

여기서는 안 됐다. 이 호스팅은 웹 서버 앞에 프록시가 있는데, 앞단이 `/.well-known/acme-challenge/` 경로를 가로챈다. 파일을 올려도 요청이 내 파일까지 닿지 않는다.

남은 방법은 DNS-01이다. `_acme-challenge.example.com`이라는 이름의 TXT 레코드에 정해 준 값을 넣으면 Let's Encrypt가 DNS로 확인한다. `www`까지 넣은 인증서라 이름은 둘이다.

| 인증서에 넣을 이름 | 값을 넣을 TXT 이름 |
|---|---|
| `example.com` | `_acme-challenge.example.com` |
| `www.example.com` | `_acme-challenge.www.example.com` |

첫 발급은 이렇게 받았다. certbot의 `--manual-auth-hook`에 스크립트를 하나 걸었다. 이 스크립트는 넣을 값을 파일에 적어 준다. 그 값을 카페24 DNS 관리 화면에 손으로 넣었다. 훅은 값이 네임서버에 보일 때까지 30초마다 조회하며 기다린다.

## 90일마다 TXT를 손으로 바꿔야 하나

Let's Encrypt 인증서는 유효기간이 90일이고, 앞으로 더 짧아질 예정이다. 갱신할 때마다 TXT 값이 바뀌는데 카페24 DNS에는 API가 없다. 이대로면 석 달에 한 번씩 관리 화면에 들어가 값 두 개를 바꿔야 한다.

[acme-dns](https://github.com/joohoi/acme-dns)가 이 문제를 푼다. 계정마다 자기 이름의 TXT 값만 바꿀 수 있는 작은 DNS 서버이고, HTTP API로 값을 넣는다. 내 도메인에는 CNAME만 한 번 걸어 둔다.

| 호스트 | 종류 | 값 |
|---|---|---|
| `_acme-challenge` | CNAME | `<acme-dns가 준 값>.auth.acme-dns.io` |
| `_acme-challenge.www` | CNAME | `<acme-dns가 준 다른 값>.auth.acme-dns.io` |

Let's Encrypt는 TXT를 찾다가 CNAME을 만나면 따라간다. 그래서 그 뒤로는 카페24 DNS를 건드리지 않고 acme-dns 쪽 값만 바꾸면 된다. 나는 누구나 쓸 수 있는 공개 서버 `auth.acme-dns.io`에 이름마다 계정을 하나씩 등록했다. 프로젝트는 직접 띄워 쓰기를 권한다. 공개 서버를 쓰는 위험은 아래에 적었다.

CNAME을 넣기 전에 할 일이 하나 있다. 첫 발급 때 넣은 TXT가 같은 이름에 남아 있으면 지워야 한다. 같은 이름에 TXT와 CNAME을 함께 둘 수 없다.

certbot 훅은 파이썬 표준 라이브러리만 쓴다. 값을 넣는 부분은 이게 전부다.

```python
def update(acct, value):
    body = json.dumps({"subdomain": acct["subdomain"], "txt": value}).encode()
    req = urllib.request.Request(
        CFG["server"] + "/update", data=body, method="POST",
        headers={"X-Api-User": acct["username"], "X-Api-Key": acct["password"],
                 "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        if r.status != 200:
            raise RuntimeError("acme-dns update HTTP %d" % r.status)
```

값을 넣은 뒤에는 `_acme-challenge.example.com`을 공개 리졸버 두 곳(`1.1.1.1`, `8.8.8.8`)에서 조회해 새 값이 보일 때만 성공으로 끝낸다. 위임이 빠져 있으면 여기서 걸린다. 계정 값이 든 파일은 권한 600으로 두고 스크립트는 `umask 077`로 돈다. 개인키는 그 폴더 밖으로 복사하지 않는다.

훅에는 `--selftest`도 넣었다. 인증서와 상관없는 시험 값을 넣어 API와 DNS 응답만 본다. acme-dns는 43자짜리 값만 받아서 시험 값도 43자로 맞춘다.

갱신 명령은 이렇게 된다.

```sh
certbot renew --cert-name example.com --non-interactive \
  --manual-auth-hook "$D/hooks/acmedns_auth.py" --deploy-hook "$D/hooks/deploy.sh" \
  --config-dir "$D/certbot" --work-dir "$D/certbot/work" --logs-dir "$D/certbot/logs"
```

`certbot renew`는 때가 되지 않았으면 아무것도 하지 않으므로 매일 돌려도 된다.

## 네임서버 네 곳의 답이 왜 다른가

CNAME을 넣고 조회하니 결과가 들쭉날쭉했다. 방금 보이던 레코드가 다음 조회에서는 없었다.

카페24 네임서버는 네 곳이다. `ns1.cafe24.com`, `ns2.cafe24.com`, `ns1.cafe24.co.kr`, `ns2.cafe24.co.kr`. 네 곳을 따로 조회해 보니 답이 서로 달랐다. 같은 네임서버가 방금 준 답을 다음 조회에서 안 주기도 했다. 몇 분 뒤에는 네 곳 모두 같은 답을 줬다. 원인은 확인하지 못했다. 어쨌든 Let's Encrypt가 답이 없는 곳에 물으면 발급은 실패한다.

그래서 발급 전에 네 곳을 하나씩 직접 조회해 모두 같은 답을 줄 때만 진행한다.

```sh
for ns in ns1.cafe24.com ns2.cafe24.com ns1.cafe24.co.kr ns2.cafe24.co.kr; do
  got=$(dig +short +time=5 +tries=2 CNAME "_acme-challenge.$d" "@$ns" | sed 's/\.$//' | tr 'A-Z' 'a-z')
  [ "$got" = "$want" ] || ok=1   # 하나라도 다르면 실패
done
```

네 곳이 모두 같은 답을 주는 것을 확인하고 시험 발급을 돌렸다. Let's Encrypt 시험 서버(staging)를 상대로 하는 `certbot renew --dry-run`이고, 두 이름 모두 성공했다.

여기까지가 확인한 것이다. 실제 갱신은 아직 한 번도 돌지 않았다. 인증서를 받은 지 얼마 되지 않았고 갱신할 때는 두 달쯤 뒤에 온다.

## 받은 인증서는 어떻게 넣나

인증서를 받아도 서버에 넣을 방법이 있어야 한다. 공유 호스팅이라 웹 서버 설정은 내가 만질 수 없고, 카페24의 "인증서관리 > 외부인증서 관리" 화면에 인증서와 개인키를 붙여 넣고 신청하는 방법뿐이다. 이것도 API가 없다.

첫 설치는 손으로 했다. 갱신 때는 로그인해 둔 브라우저(Whale)를 AppleScript로 조작하도록 만들었다. 카페24 비밀번호를 스크립트에 저장하지 않으려고 이미 로그인된 세션을 쓴다. 하는 일은 이렇다.

1. 새 탭을 뒤에서 연다. 보던 탭은 그대로 둔다.
2. 로그인 화면이면 아무것도 누르지 않고 `LOGIN`을 돌려준다. 알림만 띄우고 다음 날 실행에서 다시 시도한다.
3. 인증서를 넣고 "인증서 확인"을 누른다. 누르기 전과 화면이 달라졌고 발행 CA와 도메인이 보일 때만 통과로 본다.
4. 개인키를 넣고 "신청하기"를 누른다.
5. 개인키 칸을 비우고 자기가 연 탭만 닫는다.

개인키는 스크립트가 파일에서 직접 읽어 그 칸에만 넣는다. 클립보드를 거치지 않고, 로그와 명령줄 인자에도 남기지 않는다. 오류가 나면 오류 문구에 스크립트 원문이 섞일 수 있어서 단계 이름과 번호만 출력한다.

가장 신경 쓴 것은 예상하지 못한 확인 창이다. 화면이 평소와 다른 것을 물을 때 스크립트가 "예"를 눌러 버리면 안 된다. 그래서 `confirm`을 바꿔 두었다. 문구에 결제·비용·요금·삭제라는 말이 든 것만 거절하고 멈춘다. 나머지는 "예"로 넘긴다. 모르는 확인 창을 전부 막지는 못한다. 풀어 쓰면 이런 코드다.

```js
window.confirm = function (s) {
  s = String(s);
  add('confirm:' + s);                 // 무엇을 물었는지 기록
  if (/결제|비용|요금|삭제/.test(s)) {
    d.setAttribute('data-ssl-abort', '1');
    return false;                      // 거절하고 중단 표시
  }
  return true;
};
```

Whale에서 AppleScript로 실행하는 자바스크립트는 페이지와 분리된 영역에서 돌아 `window.confirm`을 직접 바꿀 수 없었다. `script` 요소를 만들어 페이지에 넣고, 결과는 `html` 요소의 `data-*` 속성으로 주고받았다.

이 설치 스크립트에는 로그인 여부와 입력 칸이 있는지만 보고 아무것도 누르지 않는 점검 모드가 있다. "인증서 확인"과 "신청하기"를 실제 화면에서 눌러 본 적은 아직 없다. 첫 갱신 때가 처음이다. launchd에서 브라우저를 조작하는 것도 첫 갱신 때가 처음이다. 자동화 권한을 묻는 창이 그때 뜰 수 있다. 그래서 통과 판정에 실패하면 신청하지 않고 알림만 띄우게 했고, 손으로 하는 절차도 문서로 남겼다.

## 매일 무엇이 도나

macOS의 launchd가 매일 10시 30분에 스크립트를 한 번 실행한다. 컴퓨터가 자고 있었으면 깨어날 때 실행된다. plist는 핵심만 옮겼다.

```xml
<key>Label</key><string>com.example.ssl-renew</string>
<key>ProgramArguments</key><array><string>/bin/bash</string><string>/path/to/ssl/renew.sh</string></array>
<key>StartCalendarInterval</key><dict><key>Hour</key><integer>10</integer><key>Minute</key><integer>30</integer></dict>
```

스크립트는 세 단계를 차례로 한다.

- **발급**: `certbot renew`. 남은 기간이 유효기간의 1/3 이하가 되면 실제로 발급한다. 90일 인증서라면 만료 30일쯤 전이다. 새 인증서가 나오면 deploy 훅이 일련번호를 `pending` 파일에 적는다.
- **설치**: `pending`이 있으면 위의 AppleScript로 신청한다. 신청한 뒤에는 5분마다, 최대 2시간 동안 사이트가 내주는 인증서의 일련번호가 새것으로 바뀌었는지 본다. 신청한 기록이 있으면 5일 동안은 다시 신청하지 않고 반영만 확인한다.
- **감시**: 사이트 인증서의 남은 날을 재고, 갱신이 끝났어야 할 때가 지났으면 알림을 띄운다. 14일 이하로 내려가면 닫을 때까지(최대 하루) 떠 있는 경고 창을 띄운다.

기준을 날짜가 아니라 비율로 잡은 것은 유효기간이 90일보다 짧은 인증서가 와도 같은 스크립트가 맞게 돌게 하려는 것이다.

이 스크립트가 통째로 죽는 경우를 대비해 cron으로 매주 월요일에 만료일만 보는 스크립트를 따로 돌린다. 갱신이 제때 끝났다면 조용하다.

옵션은 셋이다.

| 옵션 | 하는 일 |
|---|---|
| `--check` | DNS 위임, acme-dns API, 브라우저 로그인, 만료일을 읽기만 한다. 아무것도 바꾸지 않는다 |
| `--test` | Let's Encrypt 시험 서버(staging)로 시험 발급을 한다(`certbot renew --dry-run`). 운영 인증서는 건드리지 않는다 |
| `--force` | 같은 날 이미 돌았어도 다시 실행한다. 로그인한 뒤 바로 재시도할 때 쓴다 |

## https로 보내는 일은 언제 켜나

인증서가 들어갔다고 바로 모든 요청을 https로 보내지는 않았다. 스위치를 하나 두고 단계를 나눴다.

1. `off`: 인증서만 확인한다. https 주소가 경고 없이 열리는지 본다.
2. `check`: 이동하지 않고, 서버가 이 요청을 https로 보는지만 응답 헤더로 알려 준다. 확인이 끝나면 바로 내린다.
3. `302`: http로 온 화면 요청을 임시 이동시킨다. 지금 여기까지 켰다.
4. `301`: 며칠 뒤 영구 이동으로 바꿀 계획이다.
5. HSTS: `max-age`를 5분부터 시작해 늘릴 계획이다. 인증서가 죽으면 풀 방법이 없으므로, 자동 갱신이 실제로 한 번 도는 것을 본 뒤에 길게 잡는다.

프록시 뒤에서는 "이 요청이 https인가"를 무엇으로 판단하느냐가 문제다. `X-Forwarded-Proto`, `X-Forwarded-Ssl` 같은 요청 헤더는 방문자도 붙일 수 있다. 이걸 믿으면 http 요청에 헤더 한 줄을 붙여 https인 척할 수 있다. 그래서 웹 서버가 정해 주는 값(`HTTPS`, `SERVER_PORT`, `REQUEST_SCHEME`)만 보고, 요청 헤더는 기본으로 믿지 않는다. `check` 단계에서 보니 이 호스팅의 앞단은 PHP에 표준 값 `HTTPS`를 넘겨 주고 있었다. `302`로 켠 뒤 http 요청에 이런 헤더들을 https인 것처럼 붙여 보냈는데 모두 그대로 302로 이동했다.

```sh
# 302, Location: https://example.com/
curl -sI http://example.com/ | grep -iE '^(HTTP|location)'
# 헤더를 꾸며도 302
curl -sI -H 'X-Forwarded-Ssl: on' http://example.com/ | grep -iE '^(HTTP|location)'
# 200. 302면 바로 off로 되돌린다
curl -sI https://example.com/ | grep -iE '^(HTTP|location)'
```

그 밖에 지킨 것들이다.

- POST와 ajax 요청은 이동시키지 않는다. POST는 이동하면 보낸 값이 사라지고, ajax는 다른 출처로 이동하면 브라우저가 막기 때문이다.
- Host가 내 도메인과 정확히 같을 때만 이동한다. 남이 지어낸 Host로 다른 사이트에 보내는 데 쓰이지 않게 한다.
- 이동할 때 10분짜리 쿠키를 붙인다. 이 쿠키를 들고 왔는데도 https로 보이지 않으면 더 이동하지 않고 화면을 그대로 보여 준다. 무한 이동을 막는 장치다. 쿠키를 받지 않는 프로그램은 이걸로 막지 못하므로 `check` 단계의 확인을 건너뛰지 않는다.

하나 더 있다. 사이트 주소를 등록해 두고 쓰는 외부 서비스가 있으면 거기에 https 주소도 등록해야 한다. 이동을 켜기 전에 추가했고, http 주소는 지우지 않았다.

## 무엇이 위험하고 무엇이 불편한가

돈을 내지 않은 대신 남은 것들이다.

**acme-dns를 믿어야 한다.** `auth.acme-dns.io`는 누구나 쓰는 무료 공개 서비스다. 그 서버가 뚫리거나 내 계정 값이 새면, 다른 사람이 인증 값을 넣어 내 도메인의 인증서를 발급받을 수 있다. 그것만으로 사이트가 뚫리지는 않는다. 인증서를 쓰려면 방문자와 서버 사이의 통신을 가로챌 수 있는 자리에 따로 있어야 한다. 그래도 없던 위험이 생긴 것은 맞다. 서버가 사라지면 자동 발급도 멈춘다.

**줄이는 방법은 있고, 아직 하지 않았다.** CAA 레코드의 `accounturi`([RFC 8657](https://datatracker.ietf.org/doc/html/rfc8657))로 내 ACME 계정만 발급받게 묶을 수 있다. 다만 카페24 DNS 화면에서 CAA를 넣을 수 있는지는 아직 확인하지 못했다. `accounturi`로 묶으면 시험 서버의 계정은 운영 계정과 달라서 `--dry-run`이 실패한다는 점도 있다. acme-dns를 직접 띄워 쓰는 방법도 있다. 둘 다 적용하지 않았다.

**내 컴퓨터가 켜져 있어야 돈다.** 갱신은 개인 컴퓨터의 launchd가 돌린다. 한 달 가까이 꺼 두면 갱신도 없다. 그래서 감시와 알림을 두 겹으로 뒀다.

**설치는 브라우저 로그인에 기댄다.** 로그아웃되어 있으면 알림을 보고 내가 로그인해야 한다. Whale에서 "Apple Events의 자바스크립트 허용"이 꺼져도 실패한다. 그리고 이 설정을 켜 둔 브라우저에서는 내 컴퓨터의 다른 스크립트도 로그인된 탭을 조작할 수 있다. 이 일만 하는 전용 프로필이나 전용 브라우저를 따로 두는 편이 안전하다.

**카페24 화면이 바뀌면 깨진다.** 설치 스크립트는 입력 칸과 단추의 id에 기대고 있다. 화면이 바뀌면 신청하지 않고 멈추도록 만들었지만, 그때는 손으로 넣어야 한다.

손이 가는 것이 부담스러우면 유료 상품으로 바꾸면 된다. 내가 적어 둔 메모로는 SSL Basic은 설치비 11,000원을 한 번 내고 자동으로 연장된다.

## 참고 자료

- [Let's Encrypt: Challenge Types](https://letsencrypt.org/docs/challenge-types/)
- [Let's Encrypt: Staging Environment](https://letsencrypt.org/docs/staging-environment/)
- [joohoi/acme-dns](https://github.com/joohoi/acme-dns)
- [EFF: A Technical Deep Dive: Securing the Automation of ACME DNS Challenge Validation](https://www.eff.org/deeplinks/2018/02/technical-deep-dive-securing-automation-acme-dns-challenge-validation)
- [Certbot User Guide: Pre and Post Validation Hooks](https://eff-certbot.readthedocs.io/en/stable/using.html#pre-and-post-validation-hooks)
- [RFC 8657: CAA Record Extensions for Account URI and ACME Method Binding](https://datatracker.ietf.org/doc/html/rfc8657)

## English summary

I put a free Let's Encrypt certificate on an old PHP site running on Cafe24 shared hosting, without buying the paid SSL product. HTTP-01 did not work because the front proxy intercepts the challenge path, so I used DNS-01. Cafe24 DNS has no API, so I delegated the two `_acme-challenge` names to acme-dns with CNAME records once, and a certbot hook now updates the TXT value through the acme-dns API. There is no API for installing the certificate either, so an AppleScript drives a logged-in browser and stops if the page asks about payment or deletion. A dry run against the Let's Encrypt staging server succeeded for both names, but no real renewal has run yet, and the install script has not run against the real page; the first renewal will be its first run. A launchd job runs every day, renews when one third of the lifetime is left, and raises alerts if the new certificate is not live. The setup depends on a public acme-dns server, on my own computer being on, and on the hosting page not changing.
