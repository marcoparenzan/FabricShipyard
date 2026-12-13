# Roadmap

## Done

- Fabric REST client, Kusto client, first pipeline (custom endpoint → Eventstream → Eventhouse), verified live on 2026-12-12.
- 2026-12-13: packages `preview.2` on `DotNetAzureHarness.RestCore` `preview.4` (no subscription id in long-running-operation errors, device code sign-in that survives a network error, sign-in again for MFA); `Fabric.Rest` and `Fabric.Pipelines` published on the public feed.

## Next

- Update of an existing item definition (schema or topology changes).
- Lakehouse, notebooks, semantic model and report as deployable items.
- Other Eventstream sources (Event Hubs, IoT Hub). The IoT-specific wiring belongs to AzureIoTHarness.
- A CLI for deploy and remove.
- Packages `Fabric.Rest` and `Fabric.Pipelines` are in the local feed since 2026-12-12 (used by AzureIoTShipyard); publishing them elsewhere is open.
