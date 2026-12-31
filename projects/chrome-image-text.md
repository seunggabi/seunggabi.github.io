---
layout: page
title: "Image Text: copy text from images in Chrome"
permalink: /chrome-image-text/
lang: en
description: "Chrome and Whale extension that lets you drag over the text inside an image on any web page and copy it. Text recognition runs on your computer, and no image is sent to a server."
software:
  name: Image Text
  os: macOS, Windows
  category: BrowserApplication
  repo: https://github.com/seunggabi/chrome-image-text
---
Image Text works like Live Text on macOS, but for images on web pages. Hover over an image, drag across its text and copy it.

**[GitHub](https://github.com/seunggabi/chrome-image-text)** · [Chrome Web Store](https://chromewebstore.google.com/detail/image-text/mhgilciemehphbkbpbnhbohjdflpbcld) · [Whale Store](https://store.whale.naver.com/detail/hakcmknfpjaejaklnamaflcmijceolmi) · [한국어 소개 글](/posts/image-text/) · [All projects](/projects/)

![Dragging across the text in an image, copying it and pasting it](/assets/img/posts/image-text/demo.gif)

## Install

1. Add the extension from the [Chrome Web Store](https://chromewebstore.google.com/detail/image-text/mhgilciemehphbkbpbnhbohjdflpbcld) or the [Whale Store](https://store.whale.naver.com/detail/hakcmknfpjaejaklnamaflcmijceolmi).
2. Install the small helper that reads the text. The commands for [macOS](https://github.com/seunggabi/chrome-image-text#install-macos) and [Windows](https://github.com/seunggabi/chrome-image-text#install-windows) are in the README.

## What it does

- **Recognizes text on your computer:** Apple Vision on macOS, the OCR built into Windows on Windows.
- **Reads only the image you hover over:** nothing else on the page is processed.
- **Reads Korean and English.**
- **Leaves links alone:** a click where there is no text still works as usual.
- **Can be turned off per site** with the toolbar icon.

## Limits

- Images with a side shorter than 80 pixels are skipped.
- The first use can take tens of seconds while the recognition model loads. After that it takes about a second.
- There is no Linux version.
