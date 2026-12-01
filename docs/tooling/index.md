---
title: "Tooling"
sidebar:
  label: "Overview"
description: "Command-line tools that ship with Kronotop: kronotop-server, kronotop-cli and kronotop-ctl."
---

Kronotop ships with three command-line tools.

`kronotop-cli` and `kronotop-ctl` are standalone jars. You can download them from the
[Releases page](https://github.com/kronotop/kronotop/releases) or build them as native binaries from source.
`kronotop-server` is a launcher script in the `bin` directory of the source tree. The Docker image
`ghcr.io/kronotop/kronotop` includes all three.

| Tool                                  | Purpose                                                                   |
|---------------------------------------|---------------------------------------------------------------------------|
| [kronotop-server](kronotop-server.md) | Launcher script that starts a Kronotop server.                            |
| [kronotop-cli](kronotop-cli.md)       | Interactive client for running commands against a Kronotop server.        |
| [kronotop-ctl](kronotop-ctl.md)       | Control tool for cluster operations, such as bootstrapping a new cluster. |
