---
layout: page
title: "Agent Tabs: git branch and AI agent status on JetBrains project tabs"
permalink: /jetbrains-agent-tabs/
lang: en
description: "JetBrains IDE plugin that shows the git branch and the state of your coding agent (working, waiting, done) in each project window title, and sorts and switches project tabs."
image:
  path: /assets/img/posts/agent-tabs/thumb.webp
  width: 1200
  height: 630
  alt: "Project Tabs panel of Agent Tabs"
software:
  name: Agent Tabs
  os: macOS, Windows, Linux
  category: DeveloperApplication
  repo: https://github.com/seunggabi/jetbrains-agent-tabs
---
Agent Tabs is for people who keep many projects open, each with a coding agent running. The window title shows the branch and whether the agent is working, waiting for you or done.

**[GitHub](https://github.com/seunggabi/jetbrains-agent-tabs)** · [JetBrains Marketplace](https://plugins.jetbrains.com/plugin/37068-agent-tabs) · [한국어 소개 글](/posts/agent-tabs/) · [All projects](/projects/)

![Agent Tabs switching between project tabs](/assets/img/posts/agent-tabs/demo.gif)

## Install

In the IDE, open **Settings → Plugins → Marketplace** and search for **Agent Tabs**. It works in IntelliJ IDEA, PyCharm, WebStorm, GoLand and other JetBrains IDEs, and is tested in IntelliJ IDEA.

## What it does

- **Title:** branch, agent state (⏳ working, ❓ waiting, ✓ done) and the pull request with its CI result.
- **Tab order:** sorted by branch, with release branches at the end.
- **Shortcuts:** jump to a tab by number, or to the one that has waited longest for your answer.
- **Project Tabs panel:** every project with its branch, state, model and tokens.
- **Agent Chats:** Claude Code conversations of several projects side by side.

## Platforms

On macOS, project windows merge into tabs. On Windows and Linux each project stays its own window. For a tab strip there, add the companion plugin [Project Window Tabs](https://github.com/seunggabi/jetbrains-window-tabs). Agent Tabs was checked on macOS and Windows 11. It has not been run on Linux yet.

## Works with

Agent state comes from [claude-dashboard](/claude-dashboard/), or from terminal titles when it is not installed.
