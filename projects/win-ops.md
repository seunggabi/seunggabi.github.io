---
layout: page
title: "win-ops: Windows cleanup from PowerShell"
permalink: /win-ops/
lang: en
description: "PowerShell tool that cleans caches, temp files, logs and leftovers of removed apps on Windows 10 and 11. Preview every change first, and restore files from its trash for 72 hours."
software:
  name: win-ops
  os: Windows
  category: UtilitiesApplication
  repo: https://github.com/seunggabi/win-ops
---
win-ops cleans caches, temp files, logs and leftovers of removed apps on Windows. You can preview a run first, and files go to its own trash for 72 hours.

**[GitHub](https://github.com/seunggabi/win-ops)** · [All projects](/projects/)

## Install

```powershell
git clone https://github.com/seunggabi/win-ops.git
cd win-ops
.\install.ps1
```

It needs Windows 10, 11 or Server 2016 and later, with PowerShell 5.1 or later. The [README](https://github.com/seunggabi/win-ops#installation) covers the script permission Windows asks for.

## Use

```powershell
win-ops analyze         # see what could be cleaned
win-ops run --dry-run   # preview the exact changes
win-ops run             # clean, after a confirmation
```

## What it does

- **Modules you can turn on or off:** caches, temp files, logs, browsers, package managers, registry leftovers, Docker and more.
- **Trash with a 72-hour limit:** list and restore files it moved.
- **Protected folders and file types** are skipped.
- **Scheduled runs:** hourly, daily or weekly.
- **English and Korean,** chosen from the system language.

On a Mac, use [mac-ops](/mac-ops/) instead.
