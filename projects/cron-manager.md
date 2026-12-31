---
layout: page
title: "Cron Manager: a crontab GUI for macOS, Windows and Linux"
permalink: /cron-manager/
lang: en
description: "Desktop app for editing crontab without the command line. Check schedules before you save, see the next runs, set environment variables and restore an earlier crontab from a backup."
image:
  path: /assets/img/posts/cron-manager/m3_backup.png
  width: 2622
  height: 1920
  alt: "Backup screen of Cron Manager"
software:
  name: Cron Manager
  os: macOS, Windows, Linux
  category: DeveloperApplication
  repo: https://github.com/seunggabi/cron-manager
---
Cron Manager is a desktop app for your crontab. You edit jobs in a table, see when they run next, and go back to an earlier version if something breaks.

**[GitHub](https://github.com/seunggabi/cron-manager)** · [Download](https://github.com/seunggabi/cron-manager/releases/latest) · [한국어 소개 글](/posts/cron-manager/) · [All projects](/projects/)

![Backup screen of Cron Manager](/assets/img/posts/cron-manager/m3_backup.png)

## Install

Download it from the [latest release](https://github.com/seunggabi/cron-manager/releases/latest): DMG for macOS, an installer for Windows, AppImage or DEB for Linux.

The macOS app is not signed with an Apple Developer certificate, so macOS blocks the first launch. Windows may also show a SmartScreen warning. The [README](https://github.com/seunggabi/cron-manager#-installation) explains both.

## What it does

- **Jobs:** create, edit, reorder, turn off or run a job now.
- **Schedules:** checks the cron expression as you type and shows the next runs.
- **Environment variables:** for all jobs or for one.
- **Backups:** saves the crontab on every change, compares versions and restores one.
- **Logs:** set a log file per job and open it from the app.
- **Eight languages,** Korean and English included.
