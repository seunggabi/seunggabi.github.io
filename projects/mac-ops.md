---
layout: page
title: "mac-ops: hourly macOS cleanup you can undo"
permalink: /mac-ops/
lang: en
description: "Command line tool that cleans old caches, temp files and logs on macOS every hour. Everything it moves stays in its own trash for 72 hours, so you can put it back."
image:
  path: /assets/img/posts/mac-ops-and-mac-optimize/thumb.webp
  width: 1200
  height: 630
  alt: "mac-ops and mac-optimize"
software:
  name: mac-ops
  os: macOS
  category: UtilitiesApplication
  repo: https://github.com/seunggabi/mac-ops
---
mac-ops clears old caches, temp files and logs on a Mac every hour. It moves them to its own trash instead of deleting them, and only reports anything riskier.

**[GitHub](https://github.com/seunggabi/mac-ops)** · [한국어 소개 글](/posts/mac-ops-and-mac-optimize/) · [All projects](/projects/)

![Output of a mac-ops preview run](/assets/img/posts/mac-ops-and-mac-optimize/dry-run.webp)

## Install

```bash
brew install seunggabi/tap/mac-ops   # install
mac-ops run --dry-run                # preview, moves nothing
mac-ops install                      # turn on the hourly job
```

Read the preview before you turn on the hourly job.

## What it does

- **Moves to its trash by default:** old caches, temp files, logs, and leftover caches of apps you removed.
- **Only reports:** settings and data folders of removed apps, unless you change that setting.
- **Leaves off by default:** Homebrew, developer tools, browsers, Docker and processes. Some of these delete permanently when you turn them on.
- **Undo:** `mac-ops restore <path>` puts back one item, and `mac-ops restore --run <run-id>` puts back everything one run moved.

## Want a one-time checkup instead?

[mac-optimize](https://github.com/seunggabi/mac-optimize) is a Claude Code skill that checks memory, disk, services and login items with you, asks before anything that needs a decision, and ends with a before and after report.
