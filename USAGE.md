# Usage

## Installation

1. .NET 11 SDK.
2. The package `DotNetAzureHarness.RestCore` comes from the public feed `https://nuget.marcoparenzan.com/v3/index.json`, already set in `nuget.config`. It is not on nuget.org.
3. `dotnet build FabricShipyard.slnx` and `dotnet test FabricShipyard.slnx` (offline).

To use the libraries from another project: `Fabric.Rest` and `Fabric.Pipelines` are on the public feed; `dotnet pack FabricShipyard.slnx` puts them all in the local feed.

## Prerequisites on Fabric

- A workspace on an active Fabric capacity.
- A signed-in identity that can create items in that workspace. The examples use the Azure CLI token (`az login`); any `ITokenProvider` of RestCore works.

## Deploy, send, check, remove

```csharp
using System.Text.Json.Nodes;
using DotNetAzureHarness.RestCore.Auth;
using DotNetAzureHarness.RestCore.Http;
using Fabric.Pipelines;
using Fabric.Rest;

var tokens = new AzureCliTokenProvider().WithCache();
using var rest = new RestClient();
var fabric = new FabricClient(rest, tokens);
var workspaceId = await Workspace.FindIdAsync(fabric, "my-workspace")
                  ?? throw new InvalidOperationException("Workspace not found.");
var pipeline = new EventstreamToEventhouse(new Workspace(fabric, workspaceId), rest, tokens);

var spec = new EventstreamToEventhouseSpec("demo_eh", "Readings", "demo_es",
    [new("ts", "datetime"), new("sensorId", "string"), new("value", "real")]);

var deployed = await pipeline.DeployAsync(spec);   // keeps what already exists
await pipeline.WaitUntilRunningAsync(deployed);    // about a minute for a new one

await pipeline.SendAsync(deployed, new JsonObject
{
    ["ts"] = DateTimeOffset.UtcNow.ToString("o"), ["sensorId"] = "s1", ["value"] = 21.5,
});

// Ingestion is not immediate: ask again after some seconds.
var rows = await pipeline.CountAsync(deployed, "Readings", "sensorId == 's1'");

await pipeline.RemoveAsync(spec);                  // deletes the data too
```

Only the columns listed in the spec reach the table. Table, column names and types must be plain identifiers.

`CountAsync` puts its predicate into the KQL query as it is: never build it from untrusted input.
