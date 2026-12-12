# Architecture

```
Fabric.Pipelines  →  Fabric.Rest  →  DotNetAzureHarness.RestCore (package)
```

## Fabric.Rest

- `FabricClient`: `https://api.fabric.microsoft.com/v1`. Lists follow `continuationUri`. A 202 is waited on through `operations/{id}` and then `/result`. The `Location` header can name a regional host (`*.analysis.windows.net`): the token is not sent there, the operation id is read and polled on the API host.
- `Workspace`: find, ensure and delete items by display name; Eventstream topology and source connection.
- `KustoClient`: management commands and queries on the query URI of a KQL database (its own token audience).

## Fabric.Pipelines

`EventstreamToEventhouse`:

```
HTTPS sender → custom endpoint → Eventstream (ManageFields) → Eventhouse table
```

- Deploy: Eventhouse (its KQL database comes with it), `.create-merge table`, Eventstream from a generated `eventstream.json`. Existing items are kept, so a deploy can be repeated.
- Send: Event Hubs HTTPS API with a shared access signature made from the keys of the custom endpoint. The Event Hubs signature uses the key as text; IoT Hub decodes it from base64.
- Keys are read when needed and not stored.

## Tests

`Fabric.Tests` runs offline on a fake HTTP handler. The live verification is listed in [OPENPOINTS.md](OPENPOINTS.md).
