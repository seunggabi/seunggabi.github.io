---
# the default layout is 'page'
icon: fas fa-user
order: 0
title: 김승갑 프로필
description: CDC, 스트리밍, 레이크하우스를 설계·운영하는 데이터 엔지니어 김승갑의 경력, 오픈소스 기여, 사이드 프로젝트 요약.
image:
  path: /assets/img/og-profile-ko.png
  width: 1200
  height: 630
  alt: "김승갑, Data Engineering Team Lead"
---

<!-- One-page profile. Details and changing totals (PR counts, stars) live in Resume and Portfolio only. Styles: .pf-* in assets/css/site-extra.css -->
<div class="pf-hero">
  <a class="pf-avatar" href="https://github.com/seunggabi" aria-label="김승갑 GitHub 프로필"><img src="{{ site.avatar }}" alt="" width="120" height="120"></a>
  <p class="pf-name">김승갑 <span>Seunggab Kim</span></p>
  <p class="pf-lead">데이터가 흐르는 길을 끝까지 따라가는 데이터 엔지니어</p>
  <p class="pf-sub">10년 차 개발자, 데이터 엔지니어링 8년 넘게. CDC부터 스트리밍, 레이크하우스까지 데이터 플랫폼을 설계하고 운영합니다. 원인이 오픈소스에 있으면 업스트림에 직접 고쳐서 올립니다.</p>
  <p class="pf-actions">
    <a class="pf-btn pf-btn-main" href="/assets/pdf/seunggabi-resume-ko.pdf?v=20261230" aria-label="한국어 이력서 PDF KO"><i class="fas fa-download" aria-hidden="true"></i> PDF KO</a>
    <a class="pf-btn" href="/assets/pdf/seunggabi-resume-en.pdf?v=20261230" aria-label="English resume PDF EN"><i class="fas fa-download" aria-hidden="true"></i> PDF EN</a>
    <a class="pf-btn" href="/resume/">Resume</a>
    <a class="pf-btn" href="/portfolio/">Portfolio</a>
  </p>
</div>

## 주로 다루는 기술

<ul class="pf-stack">
  <li>Kafka</li><li>Debezium</li><li>Flink</li><li>Spark</li><li>Iceberg</li><li>Airflow</li><li>Athena</li><li>Superset</li><li>Kotlin</li><li>Java</li><li>Python</li><li>AWS</li><li>Terraform</li>
</ul>

## 경력

<div class="pf-grid">
  <div class="pf-card pf-wide pf-tint" style="--h: 260">
    <p class="pf-when">2023.10 – 현재</p>
    <p class="pf-title" role="heading" aria-level="3">오렌지스퀘어 (WOWPASS)</p>
    <p class="pf-role">Data Engineering Team Lead</p>
    <p>1인 팀으로 데이터 플랫폼을 설계·운영합니다.</p>
    <dl class="pf-stats">
      <div><dt>데이터 반영 주기</dt><dd>1시간 → 3분</dd></div>
      <div><dt>CDC 대상 테이블</dt><dd>약 200개</dd></div>
      <div><dt>Airflow DAG</dt><dd>1,200여 개</dd></div>
    </dl>
    <p class="pf-links"><a href="/posts/data-platform-map/">플랫폼 지도</a> <a href="/posts/cdc-connectors-to-iceberg/">CDC 파이프라인</a> <a href="/posts/flink-realtime-log-and-poi/">Flink 잡</a></p>
  </div>
  <div class="pf-card pf-tint" style="--h: 300">
    <p class="pf-when">2022.10 – 2023.10</p>
    <p class="pf-title" role="heading" aria-level="3">티맵모빌리티</p>
    <p class="pf-role">Data Engineer</p>
    <p>EMR·S3 비용을 40% 줄이고, 모노레포와 공용 모듈로 신규 배치 잡 개발 기간을 3일에서 몇 시간으로 단축했습니다.</p>
  </div>
  <div class="pf-card pf-tint" style="--h: 215">
    <p class="pf-when">2022.04 – 2022.10</p>
    <p class="pf-title" role="heading" aria-level="3">버킷플레이스 (오늘의집)</p>
    <p class="pf-role">Data Engineer</p>
    <p>OLAP 동기화를 API 호출에서 Kafka 구독으로 바꿔 배포 중 변경이 빠지던 문제를 없앴습니다.</p>
    <p class="pf-links"><a href="/posts/api-sync-to-kafka-subscribe/">Kafka 구독 전환</a></p>
  </div>
  <div class="pf-card pf-wide pf-tint" style="--h: 155">
    <p class="pf-when">2016.12 – 2022.04</p>
    <p class="pf-title" role="heading" aria-level="3">NAVER</p>
    <p class="pf-role">Front End Developer → Data Engineer → Data Engineering Tech Lead</p>
    <p>VIBE·LINE MUSIC·NOW의 하루 수억 건 로그 시스템을 한국·일본으로 확장하고, 6명 팀의 기술 리드로 서비스별 로그를 한 파이프라인으로 통합했습니다.</p>
    <p class="pf-links"><a href="/posts/log-collection-api/">로그 수집 API</a> <a href="/posts/spark-streaming-to-hive/">스트리밍 적재</a> <a href="/posts/year-end-recap-spark/">연말 결산</a></p>
  </div>
</div>

## 오픈소스

<div class="pf-grid pf-three">
  <div class="pf-card">
    <p class="pf-title" role="heading" aria-level="3">Apache Superset</p>
    <p>다운로드 사유 기록 기능을 SIP-230으로 제안해 투표를 통과시키고 구현까지 머지</p>
    <p class="pf-links"><a href="/posts/superset-download-reason-sip/">SIP-230 과정</a></p>
  </div>
  <div class="pf-card">
    <p class="pf-title" role="heading" aria-level="3">Apache Spark</p>
    <p><code>SparkSession.<wbr>builder.<wbr>config(Map)</code> 추가, Spark 3.4.0에 포함</p>
    <p class="pf-links"><a href="/posts/spark-session-config-map/">3.4.0에 들어가기까지</a></p>
  </div>
  <div class="pf-card">
    <p class="pf-title" role="heading" aria-level="3">PyAthena</p>
    <p>MAP·ARRAY·STRUCT 값이 NULL로 사라지던 복합 타입 파싱 수정</p>
    <p class="pf-links"><a href="/posts/pyathena-complex-types/">원인과 수정</a></p>
  </div>
</div>

[더 많은 기여는 Portfolio에 정리했습니다.](/portfolio/)

## 사이드 프로젝트

<div class="pf-grid">
  <div class="pf-card">
    <p class="pf-title" role="heading" aria-level="3">agent9s</p>
    <p>Claude Code·Codex 세션을 k9s처럼 관리하는 터미널 UI (옛 이름 claude-dashboard)</p>
    <p class="pf-links"><a href="/agent9s/">프로젝트</a> <a href="https://github.com/seunggabi/agent9s">GitHub</a> <a href="/posts/claude-dashboard/">소개 글</a></p>
  </div>
  <div class="pf-card">
    <p class="pf-title" role="heading" aria-level="3">Agent Tabs</p>
    <p>JetBrains IDE 창 탭에 브랜치와 에이전트 상태를 보여 주는 플러그인</p>
    <p class="pf-links"><a href="/jetbrains-agent-tabs/">프로젝트</a> <a href="https://plugins.jetbrains.com/plugin/37068-agent-tabs">Marketplace</a> <a href="/posts/agent-tabs/">소개 글</a></p>
  </div>
  <div class="pf-card">
    <p class="pf-title" role="heading" aria-level="3">agent-kakao</p>
    <p>AI 에이전트가 카카오톡 데스크톱 앱으로 메시지를 읽고 보내는 CLI·MCP 서버</p>
    <p class="pf-links"><a href="https://github.com/seunggabi/agent-kakao">GitHub</a> <a href="/posts/agent-kakao/">소개 글</a></p>
  </div>
  <div class="pf-card">
    <p class="pf-title" role="heading" aria-level="3">mac-ops</p>
    <p>지운 파일을 72시간 안에 되돌릴 수 있는 macOS 자동 정리 CLI</p>
    <p class="pf-links"><a href="/mac-ops/">프로젝트</a> <a href="https://github.com/seunggabi/mac-ops">GitHub</a> <a href="/posts/mac-ops-and-mac-optimize/">소개 글</a></p>
  </div>
</div>

[공개한 도구와 서비스를 모두 모았습니다.](/projects/)

## 학력

<div class="pf-grid">
  <div class="pf-card pf-wide">
    <p class="pf-title" role="heading" aria-level="3">명지대학교</p>
    <p class="pf-role">컴퓨터공학 학사</p>
    <p>학점 4.18 / 4.5</p>
  </div>
</div>

## 연락

[seunggabi@gmail.com](mailto:seunggabi@gmail.com) · [LinkedIn](https://www.linkedin.com/in/seunggabi/) · [GitHub](https://github.com/seunggabi)
