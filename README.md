# FabricShipyard

Tools to deploy structures on Microsoft Fabric, in C#, with REST calls only: no SDK, no CLI, no MSAL.

Part of **AzureDataHarness**. Projects built to work independently and designed to work together. FabricShipyard knows nothing about IoT: IoT projects build on it, never the other way round.

| Project | Content |
|---|---|
| `Fabric.Rest` | Workspaces and items (paging, long-running operations), Eventstream topology, Kusto commands and queries |
| `Fabric.Pipelines` | Ready pipelines. First one: custom endpoint → Eventstream → Eventhouse table |

The REST foundation is [`DotNetAzureHarness.RestCore`](https://github.com/marcoparenzan/DotNetAzureHarness).

- [USAGE.md](USAGE.md): installation and first pipeline
- [ARCHITECTURE.md](ARCHITECTURE.md), [ROADMAP.md](ROADMAP.md), [OPENPOINTS.md](OPENPOINTS.md)

MIT, Copyright (c) 2026 Marco Parenzan.
