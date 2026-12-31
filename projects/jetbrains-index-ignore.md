---
layout: page
title: "Index Ignore: a .gitignore-style file for JetBrains indexing"
permalink: /jetbrains-index-ignore/
lang: en
description: "JetBrains IDE plugin that leaves folders such as dist, coverage or .claude out of indexing, Find in Files and Go to File, using a .analysisignore file with .gitignore syntax."
software:
  name: Index Ignore
  os: macOS, Windows, Linux
  category: DeveloperApplication
  repo: https://github.com/seunggabi/jetbrains-index-ignore
---
Index Ignore keeps build output, caches and AI tool folders out of the JetBrains index. You list them in one file that reads like `.gitignore`.

**[GitHub](https://github.com/seunggabi/jetbrains-index-ignore)** · [JetBrains Marketplace](https://plugins.jetbrains.com/plugin/37071-index-ignore) · [한국어 소개 글](/posts/jetbrains-index-ignore/) · [All projects](/projects/)

```gitignore
# .analysisignore (committed)
/dist/
coverage/
**/__snapshots__/
```

## Install

In the IDE, open **Settings → Plugins → Marketplace** and search for **Index Ignore**. It needs a JetBrains IDE 2025.3 or later.

## What it does

- **Team rules:** `.analysisignore` in the project folder, shared through the repository.
- **Personal rules:** kept in your IDE settings and never committed, for folders like `.claude/` or `.cursor/`.
- **No project file changes:** nothing is written to `.iml`, so there is no diff to commit.
- **Applies by itself:** after you edit the file, switch branches or open the project.
- **Leaves your own exclusions alone:** folders you excluded by hand stay that way.

## Limits

- Only folders are excluded. A pattern that matches files only, like `*.log`, does nothing.
- Only the file in the project folder is read, not nested ones.
- A teammate needs this plugin, or the built-in support in 2026.3 and later, for the shared file to work.
