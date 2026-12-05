---
title: "집 서버 점검에서 찾은 두 구멍, 인터넷에 열린 MySQL과 오픈 릴레이 메일 서버"
date: 2026-12-05 19:30:00 +0900
categories: [Platform & Infra, Security]
tags: [security, mysql, postfix, wsl, docker, windows-firewall, retrospective]
mermaid: true
description: "Windows·WSL2·Docker 집 서버에서 외부에 열린 MySQL과 오픈 릴레이가 된 postfix를 찾았다. 에러 로그만으로 시도 규모와 침입 여부를 가늠한 방법, netsh portproxy가 출발지 IP를 사설 주소로 바꾼 원인, WSL 연결을 끊지 않고 막은 방법을 정리한다."
---

집에 있는 Windows PC에서 WSL2 Ubuntu와 Docker로 봇 몇 개와 웹사이트, 메일 서버를 돌린다. 악성코드 점검부터 했다. Defender 빠른 검사와 전체 검사 모두 탐지 0건이었고, 자동 실행 항목과 예약 작업, 서비스 서명도 깨끗했다. 이상한 것은 MySQL 에러 로그에 있었다.

```text
[Warning] [MY-010057] [Server] IP address '66.132.172.181' has been resolved to the host name
'181.172.132.66.censys-scanner.com', which resembles IPv4-address itself.
```

censys는 인터넷 전체를 스캔하는 서비스다. 그 스캐너가 3306 포트에 닿았다는 뜻이다.

## MySQL은 어떻게 밖에서 보였나

밖에서 연결이 들어왔으니 공유기가 3306을 이 PC로 넘기고 있었던 것으로 보인다. Windows 방화벽에는 `MySQL 3306`(모든 원격 주소 허용)과 `mysqld`(Public 프로필 허용) 규칙이 있었고, 랜카드의 네트워크 프로필도 Public이었다. 바깥 요청이 막힐 곳이 없었다.

에러 로그에 외부 IP가 처음 찍힌 날은 3월 17일이다. 역방향 DNS 경고(MY-010055~010058)에 남은 고유 IP는 1,410개였다. 역방향 DNS가 정상인 IP는 경고를 남기지 않으니 실제 IP 수는 이보다 많을 수 있다.

## 몇 번이나 시도했나

인증 단계에서 나오는 경고 `MY-013360`(sha256_password 플러그인 deprecated)을 셌다. 뒤에 적을 방화벽 차단을 넣은 뒤로, WSL 봇은 계속 붙는데 이 경고만 0건이 됐다. 그래서 이 경고 수를 외부 시도 수로 봤다.

| 월 | MY-013360 건수 |
|---|---|
| 3월 | 435 |
| 4월 | 21,981 |
| 5월 | 11,901 |
| 6월 | 3,005 |
| 7~11월 | 1,659 |

합계 38,981건이고, 하루 최대는 5월 1일의 3,598건이다.

## 로그인에 성공했나

general log와 binlog가 둘 다 꺼져 있어서 성공한 로그인은 기록에 없다. 대신 에러 로그의 스레드 번호를 이어 봤다. 외부 IP가 찍힌 스레드에서 다른 메시지가 나오면, 그 연결이 인증을 넘어 쿼리까지 갔다는 뜻이다. 재시작하면 스레드 번호가 처음부터 다시 붙으므로 서버 시작 구간마다 따로 묶었다.

```awk
/\[MY-010116\]/ { run++ }                     # 서버 시작마다 구간을 나눈다
{ key = run ":" $2 }                           # $2 = 스레드 번호
/\[MY-0100(55|56|57|58)\]/ { if ($0 !~ /'(10|127|192\.168)\./) ext[key] = 1; next }  # 외부 IP만
(key in ext) { match($0, /MY-[0-9]+/); hits[substr($0, RSTART, RLENGTH)]++ }
END { for (c in hits) print hits[c], c }
```

외부 IP 1,410개 가운데 같은 스레드에서 다른 메시지가 함께 나온 IP는 162개, 513줄이었고 전부 `MY-013360`이었다. 쿼리 에러처럼 인증 뒤에 생기는 메시지는 없었다. 정상 쿼리만 날린 연결은 에러 로그에 흔적을 남기지 않으니, 이것만으로 성공을 배제할 수는 없다. 그래서 DB 안도 봤다.

| 확인 항목 | 결과 |
|---|---|
| 계정 | 관리자 계정(`localhost` 전용)과 앱 계정 하나, 비밀번호 변경 시각은 모두 3월 18일 |
| 랜섬 메모 DB·테이블 | 없음 |
| event, routine, trigger, UDF | 없음 |
| `secure_file_priv`, `local_infile` | `NULL`, `0` |

`secure_file_priv`가 `NULL`이면 `SELECT ... INTO OUTFILE`, `LOAD DATA INFILE`, `LOAD_FILE()`이 동작하지 않는다. SQL로 Windows 파일을 읽고 쓰는 경로는 막혀 있었다.

## WSL 연결은 두고 3306만 막으려면

처음에는 `my.ini`에 `bind-address=127.0.0.1`을 넣었다. 그러자 WSL의 봇들이 DB에 붙지 못했다.

```text
Can't connect to MySQL server on '<Windows 랜 IP>' (timed out)
```

WSL2의 기본값인 NAT 모드에서는 WSL 안에서 Windows의 `127.0.0.1`에 닿지 않는다. 봇들은 Windows 랜카드 주소로 MySQL에 붙고 있었다. 그 주소에서 듣게 하면 공유기를 거쳐 다시 밖에 열린다. 그래서 bind는 원래대로 두고 방화벽에서 출발지로 갈랐다.

```powershell
$public = '1.0.0.0-9.255.255.255','11.0.0.0-126.255.255.255',
  '128.0.0.0-169.253.255.255','169.255.0.0-172.15.255.255',
  '172.32.0.0-192.167.255.255','192.169.0.0-255.255.255.255','2000::/3'
New-NetFirewallRule -DisplayName 'Block MySQL from Internet' -Direction Inbound `
  -Action Block -Protocol TCP -LocalPort 3306,33060 -RemoteAddress $public -Profile Any
```

사설 대역(10/8, 172.16/12, 192.168/16)과 루프백, 링크 로컬을 뺀 IPv4 주소와 IPv6 글로벌 유니캐스트(`2000::/3`)를 막는다. CGNAT 대역(100.64/10)도 막히므로 Tailscale 같은 도구로 붙는다면 따로 열어야 한다. Windows 방화벽에서는 명시적 차단 규칙이 허용 규칙보다 우선하므로 기존 허용 규칙은 그대로 둬도 된다. 적용 뒤 WSL에서 3306 연결은 그대로 됐고, 외부 IP 경고는 다시 나오지 않았다.

## 메일 서버는 왜 아무 메일이나 보내 줬나

WSL 쪽 postfix 설정에서 `mynetworks`가 눈에 띄었다.

```text
mynetworks = 127.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 10.0.0.0/8
smtpd_relay_restrictions = permit_sasl_authenticated, permit_mynetworks, reject_unauth_destination
```

`mynetworks`에 든 주소는 로그인 없이 외부로 중계한다. 사설 대역만 넣었으니 안전해 보이지만, 연결이 들어오는 길이 문제였다.

```mermaid
flowchart LR
  A["인터넷 클라이언트"] --> B["Windows netsh portproxy 0.0.0.0:587"]
  B -->|"새 TCP 연결, 출발지 192.168.192.1"| C["WSL2 컨테이너 postfix"]
  C --> D["client=192.168.192.1"]
```

portproxy는 Windows가 연결을 받아 WSL로 새로 맺는다. 그래서 postfix 로그에는 늘 WSL 쪽 vEthernet 주소 `192.168.192.1`이 찍히고 이 주소는 `mynetworks` 안에 있다. 587로 붙어 `RCPT TO`에 외부 주소를 넣어 보니 로그인 없이 `250 2.1.5 Ok`가 돌아왔다. 대기열에 남은 메일 한 통도 출발지가 `192.168.192.1`이었다. 제목은 `Service Status NEW SCRIPT [PLAIN]`이고, 본문에 이 서버의 IP와 포트, `NoDomain NoPTR`이 들어 있다. 중계가 되는지 시험하고 결과를 모으는 메일로 보인다. 메일 로그(3월 19일~12월 5일)에서 센 숫자는 이렇다.

| 항목 | 건수 |
|---|---|
| 접수한 메일 | 175,805 |
| 외부로 전달 성공 (수신자 기준) | 31,993 |
| 그중 6월 | 31,967 |

전달은 6월에 몰렸고, 받는 주소의 도메인은 126.com(5,946건)과 163.com(5,030건)이 가장 많았다. 나머지는 반송되거나 재시도 대기에 머물렀다. 최근 재시도는 25번 포트 연결 시간 초과로 끝나고 있었다.

## postfix는 어떻게 막았나

`mynetworks`를 루프백으로 줄였다. 이제 로그인 없이 중계받을 수 있는 클라이언트는 컨테이너 자신뿐이다.

```bash
docker exec mail-postfix postconf -e "mynetworks = 127.0.0.0/8"
docker exec mail-postfix postfix reload
```

이미지를 다시 빌드해도 유지되도록 Dockerfile의 같은 줄도 바꿨다. 같은 시험을 다시 하면 `RCPT TO` 단계에서 `554 5.7.1 Relay access denied`가 돌아온다. 시험 스크립트는 `DATA` 전에 끊으므로 실제 메일은 나가지 않는다.

## 스스로 묻고 답하기

### MySQL 로그에는 왜 진짜 외부 IP가 남았나

MySQL은 Windows에서 바로 돈다. 공유기를 지난 연결이 portproxy 없이 MySQL에 닿으니 출발지가 그대로 남았고, 방화벽도 출발지로 거를 수 있었다. postfix는 WSL 컨테이너 안에 있어서 portproxy를 거쳤다. 같은 PC 안에서도 서비스가 어디서 도느냐에 따라 출발지 IP를 믿을 수 있는지가 달랐다.

### `skip_name_resolve`를 켜면 무엇이 달라지나

MySQL이 접속마다 역방향 DNS를 조회하지 않으므로 연결이 빨라지고, 이번에 쓴 MY-010055~010058 경고도 나오지 않는다. 대신 계정의 허용 호스트를 이름이 아니라 IP로 적어야 한다. 이번 분석에서 외부 IP 1,410개를 찾은 것은 이 조회가 켜져 있어서였다.

## 참고 자료

- [MySQL 8.4: secure_file_priv](https://dev.mysql.com/doc/refman/8.4/en/server-system-variables.html#sysvar_secure_file_priv)
- [MySQL 8.4: DNS lookups and the host cache](https://dev.mysql.com/doc/refman/8.4/en/host-cache.html)
- [Postfix: mynetworks](https://www.postfix.org/postconf.5.html#mynetworks)
- [Microsoft: Windows Firewall rules](https://learn.microsoft.com/en-us/windows/security/operating-system-security/network-security/windows-firewall/rules)
- [Microsoft: WSL networking](https://learn.microsoft.com/en-us/windows/wsl/networking)
- [Microsoft: netsh interface portproxy](https://learn.microsoft.com/en-us/windows-server/networking/technologies/netsh/netsh-interface-portproxy)

## English summary

I checked my home server and found two holes. MySQL on Windows had been open to the internet at least since March, and its error log shows about 39,000 login attempts. I found no sign of a successful login, and file import and export were disabled. Binding MySQL to localhost broke my WSL bots, so I blocked public source addresses in the Windows firewall instead. My postfix container was an open relay, because netsh portproxy made every client look like the WSL gateway address in mynetworks. Now only loopback can relay without a login. A proxy in front can rewrite the source address, so I do not trust it for relaying.
