---
layout: page
title: "Second Brain GitHub: shared memory for Claude Code, Codex and Cursor"
permalink: /second-brain-github/
lang: en
description: "Local MCP memory server that gives Claude Code, Codex and Cursor one shared memory. Notes live in your own private GitHub repository, and search runs on your computer."
software:
  name: Second Brain GitHub
  os: macOS, Linux
  category: DeveloperApplication
  repo: https://github.com/seunggabi/second-brain-github
---
Second Brain GitHub gives Claude Code, Codex and Cursor the same memory. Your notes are stored in a private GitHub repository that you own, and search runs on your computer.

**[GitHub](https://github.com/seunggabi/second-brain-github)** · [All projects](/projects/)

**Your AI client sends the notes it reads to its AI provider,** such as Anthropic or OpenAI. With automatic recall on, this happens at the start of every session.

## Install

```sh
git clone https://github.com/seunggabi/second-brain-github.git
cd second-brain-github
node bin/second-brain-github.js
```

It is not on npm yet, so install it from the repository. It needs macOS or Linux, Node.js 18.3 or later, Git, GitHub CLI and uv. Setup asks before it creates a repository or turns on automatic memory.

## What it does

- **One memory for several clients:** save a note in Claude Code and find it in Codex or Cursor.
- **Search by keyword or by meaning:** the model runs on your computer, about 530 MB on first use.
- **Tasks, links and decisions:** follow due dates, connect notes and compare a decision with how it turned out.
- **Local dashboard:** browse your notes in the browser.
- **Undo:** a forgotten note goes to the trash and can be restored.

## Limits

- The data repository must be private. The server checks this on every read.
- A deleted note stays in the Git history of that repository.
