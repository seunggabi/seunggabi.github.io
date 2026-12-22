# seunggabi.github.io

데이터 엔지니어링 블로그입니다. 주소는 <https://seunggabi.github.io/>입니다.

CDC, Kafka Connect, Iceberg, Flink·Spark 내부 동작, 시스템 디자인, 오픈소스 기여 과정을 적습니다.

## 구성

| 경로 | 내용 |
|---|---|
| `_posts/` | 글. 파일 이름은 `YYYY-MM-DD-slug.md` |
| `_tabs/` | Profile, Resume, Portfolio, Essay 등 상단 탭 |
| `resume-en.md` | 영문 이력서 (`/resume-en/`) |
| `assets/pdf/` | 이력서 PDF |
| `assets/img/posts/` | 글에 쓰는 이미지 |
| `_drafts/template.md` | 새 글 템플릿 |

테마는 [Chirpy](https://github.com/cotes2020/jekyll-theme-chirpy)이고, [chirpy-starter](https://github.com/cotes2020/chirpy-starter)에서 시작했습니다.

## 글 쓰기

1. `_drafts/template.md`를 `_posts/YYYY-MM-DD-slug.md`로 복사합니다.
2. 내용을 채우고 PR을 올려 `main`에 병합합니다. GitHub Actions가 빌드하고 배포합니다.

날짜가 미래인 글은 그 날짜가 되면 공개됩니다. 사이트를 매일 한 번 다시 빌드합니다.

## 로컬 실행

```shell
bundle install
bash tools/run.sh
```

## License

[MIT](LICENSE)
