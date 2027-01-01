---
layout: page
title: "agent9s: a terminal dashboard for Claude Code and Codex sessions"
permalink: /agent9s/
lang: en
description: "A k9s-style terminal UI that lists every Claude Code and Codex CLI session with its status, CPU, memory and git branch. Sessions run in tmux, so they survive a closed terminal."
image:
  path: /assets/img/posts/claude-dashboard/cover.webp
  width: 1400
  height: 700
  alt: "agent9s session table in a terminal"
software:
  name: agent9s
  os: macOS, Linux
  category: DeveloperApplication
  repo: https://github.com/seunggabi/agent9s
---
agent9s (formerly claude-dashboard) puts all your Claude Code and Codex sessions in one table, in the style of k9s. You can see which session is working and which one is waiting for you, then jump into it.

**[GitHub](https://github.com/seunggabi/agent9s)** · [한국어 소개 글](/posts/claude-dashboard/) · [All projects](/projects/)

![agent9s listing several sessions with their status](/assets/img/posts/claude-dashboard/demo.gif)
_The sessions in the recording run a stub in place of `claude`._

## Install

```bash
brew install seunggabi/tap/agent9s
agent9s
```

If you have claude-dashboard from Homebrew, run `brew upgrade seunggabi/tap/agent9s` once, with the full name. The old command `claude-dashboard` keeps working. It needs tmux and runs on macOS and Linux. The [README](https://github.com/seunggabi/agent9s#quick-start) also has an install script and a `go install` command.

## What it does

- **One table for every session:** status, CPU, memory, uptime and git branch, refreshed every 2 seconds.
- **Finds sessions you started elsewhere:** tmux sessions and plain terminal tabs that run `claude` or `codex`.
- **Keeps sessions running:** they live in tmux, so you can close the terminal and attach again later.
- **Shows what happened:** session logs, the last prompt, unfinished todos and uncommitted git changes, without attaching.
- **Exact status with hooks:** `agent9s setup` offers Claude Code hooks that report working, waiting or idle. It shows the changes first and asks before it edits a file.

## Limits

- Sessions in plain terminal tabs can be viewed, but not attached or killed.
- Codex sessions have a few limits: the hooks and the overview read Claude Code only.

## Works with

[Agent Tabs](/jetbrains-agent-tabs/) starts an agent9s session for each project you open in a JetBrains IDE and shows its state on the project tab.
