using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using DotNetAzureHarness.RestCore.Auth;
using DotNetAzureHarness.RestCore.Http;
using System.Security.Cryptography;
using System.Text;
using Fabric.Rest;

namespace Fabric.Pipelines;

/// <summary>A column of the destination table: a field of the JSON events and its KQL type.</summary>
public sealed record Column(string Name, string Type);

/// <summary>Names and schema of the pipeline.</summary>
public sealed record EventstreamToEventhouseSpec(string Eventhouse, string Table, string Eventstream, IReadOnlyList<Column> Columns);

/// <summary>What a deployment produced.</summary>
public sealed record DeployedPipeline(string QueryUri, string DatabaseId, string EventstreamId, string SourceId);

/// <summary>
/// Custom endpoint source → Eventstream → table of an Eventhouse database. Deploy is idempotent; existing items are kept.
/// </summary>
public sealed partial class EventstreamToEventhouse(Workspace workspace, RestClient rest, ITokenProvider tokens)
{
    /// <summary>The Eventstream definition (<c>eventstream.json</c>).</summary>
    public static string Definition(EventstreamToEventhouseSpec spec, string workspaceId, string databaseId)
    {
        Check(spec);
        var columns = new JsonArray([.. spec.Columns.Select(c => (JsonNode)new JsonObject
        {
            ["type"] = "Rename",
            ["alias"] = c.Name,
            ["properties"] = new JsonObject
            {
                ["column"] = new JsonObject { ["expressionType"] = "ColumnReference", ["node"] = null, ["columnName"] = c.Name, ["columnPathSegments"] = new JsonArray() },
            },
        })]);
        var stream = spec.Eventstream + "-stream";
        static JsonArray From(string node) => new(new JsonObject { ["name"] = node });
        return new JsonObject
        {
            ["compatibilityLevel"] = "1.1",
            ["sources"] = new JsonArray(new JsonObject { ["name"] = "source", ["type"] = "CustomEndpoint", ["properties"] = new JsonObject() }),
            ["streams"] = new JsonArray(new JsonObject { ["name"] = stream, ["type"] = "DefaultStream", ["properties"] = new JsonObject(), ["inputNodes"] = From("source") }),
            ["destinations"] = new JsonArray(new JsonObject
            {
                ["name"] = "Eventhouse",
                ["type"] = "Eventhouse",
                ["properties"] = new JsonObject
                {
                    ["dataIngestionMode"] = "ProcessedIngestion",
                    ["workspaceId"] = workspaceId,
                    ["itemId"] = databaseId,
                    ["databaseName"] = spec.Eventhouse,
                    ["tableName"] = spec.Table,
                    ["inputSerialization"] = new JsonObject { ["type"] = "Json", ["properties"] = new JsonObject { ["encoding"] = "UTF8" } },
                },
                ["inputNodes"] = From("ManageFields"),
            }),
            ["operators"] = new JsonArray(new JsonObject
            {
                ["name"] = "ManageFields",
                ["type"] = "ManageFields",
                ["inputNodes"] = From(stream),
                ["properties"] = new JsonObject { ["columns"] = columns },
            }),
        }.ToJsonString(new JsonSerializerOptions { WriteIndented = true });
    }

    /// <summary>Creates whatever is missing: Eventhouse, table, Eventstream.</summary>
    public async Task<DeployedPipeline> DeployAsync(EventstreamToEventhouseSpec spec, CancellationToken ct = default)
    {
        Check(spec);
        await workspace.EnsureAsync("eventhouses", spec.Eventhouse, ct: ct).ConfigureAwait(false);
        var database = await workspace.FindAsync("kqlDatabases", spec.Eventhouse, ct).ConfigureAwait(false)
                       ?? throw new InvalidOperationException($"The KQL database '{spec.Eventhouse}' is not there yet: deploy again in a moment.");
        var databaseId = database["id"]!.GetValue<string>();
        var queryUri = database["properties"]!["queryServiceUri"]!.GetValue<string>();

        var kusto = new KustoClient(rest, tokens, queryUri, databaseId);
        var schema = string.Join(", ", spec.Columns.Select(c => $"{c.Name}:{c.Type}"));
        await kusto.CommandAsync($".create-merge table {spec.Table} ({schema})", ct).ConfigureAwait(false);

        var parts = new Dictionary<string, string> { ["eventstream.json"] = Definition(spec, workspace.Id, databaseId) };
        var eventstream = await workspace.EnsureAsync("eventstreams", spec.Eventstream, parts, ct).ConfigureAwait(false);
        var eventstreamId = eventstream["id"]!.GetValue<string>();
        var topology = await workspace.EventstreamTopologyAsync(eventstreamId, ct).ConfigureAwait(false);
        var source = topology["sources"]!.AsArray().First(s => s!["type"]!.GetValue<string>() == "CustomEndpoint")!;
        return new DeployedPipeline(queryUri, databaseId, eventstreamId, source["id"]!.GetValue<string>());
    }

    /// <summary>
    /// Waits until every source and destination of the Eventstream is <c>Running</c>. A new destination needs about a
    /// minute.
    /// </summary>
    public async Task WaitUntilRunningAsync(DeployedPipeline pipeline, TimeSpan? timeout = null, Func<TimeSpan, CancellationToken, Task>? delay = null, CancellationToken ct = default)
    {
        delay ??= Task.Delay;
        var interval = TimeSpan.FromSeconds(10);
        var attempts = (int)Math.Ceiling((timeout ?? TimeSpan.FromMinutes(5)) / interval);
        for (var attempt = 0; ; attempt++)
        {
            var topology = await workspace.EventstreamTopologyAsync(pipeline.EventstreamId, ct).ConfigureAwait(false);
            var waiting = topology["sources"]!.AsArray().Concat(topology["destinations"]!.AsArray())
                .Where(n => n!["status"]?.GetValue<string>() != "Running")
                .Select(n => $"{n!["name"]}={n["status"]}")
                .ToList();
            if (waiting.Count == 0)
                return;
            if (attempt >= attempts)
                throw new TimeoutException("Eventstream not running: " + string.Join(", ", waiting));
            await delay(interval, ct).ConfigureAwait(false);
        }
    }

    /// <summary>Sends one JSON event to the custom endpoint over the Event Hubs HTTPS API.</summary>
    public async Task SendAsync(DeployedPipeline pipeline, JsonNode message, CancellationToken ct = default)
    {
        var connection = await workspace.SourceConnectionAsync(pipeline.EventstreamId, pipeline.SourceId, ct).ConfigureAwait(false);
        var host = connection["fullyQualifiedNamespace"]!.GetValue<string>();
        var hub = connection["eventHubName"]!.GetValue<string>();
        var key = connection["accessKeys"]!["primaryKey"]!.GetValue<string>();
        var keyName = connection["accessKeys"]!["primaryConnectionString"]!.GetValue<string>()
            .Split(';').First(p => p.StartsWith("SharedAccessKeyName=", StringComparison.OrdinalIgnoreCase))["SharedAccessKeyName=".Length..];
        var resource = $"https://{host}/{hub}";
        var sas = EventHubSas(resource, keyName, key, DateTimeOffset.UtcNow.AddMinutes(5));
        var request = RestRequest.Json(HttpMethod.Post, new Uri(resource + "/messages"), message, RestAuth.Sas(() => sas));
        await rest.SendAsync(request, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Event Hubs shared access signature. The key is used as text (IoT Hub and DPS decode it from base64 instead).
    /// </summary>
    public static string EventHubSas(string resourceUri, string keyName, string key, DateTimeOffset expiresOn)
    {
        var resource = Uri.EscapeDataString(resourceUri);
        var expiry = expiresOn.ToUnixTimeSeconds();
        var signature = Convert.ToBase64String(HMACSHA256.HashData(Encoding.UTF8.GetBytes(key), Encoding.UTF8.GetBytes(resource + "\n" + expiry)));
        return $"SharedAccessSignature sr={resource}&sig={Uri.EscapeDataString(signature)}&se={expiry}&skn={Uri.EscapeDataString(keyName)}";
    }

    /// <summary>Number of rows of the table that match a KQL predicate.</summary>
    public async Task<long> CountAsync(DeployedPipeline pipeline, string table, string where = "true", CancellationToken ct = default)
    {
        var kusto = new KustoClient(rest, tokens, pipeline.QueryUri, pipeline.DatabaseId);
        var rows = await kusto.QueryAsync($"{table} | where {where} | count", ct).ConfigureAwait(false);
        return rows.Count == 0 ? 0 : rows[0][0]!.GetValue<long>();
    }

    /// <summary>Deletes the Eventstream and the Eventhouse (with its database and data).</summary>
    public async Task<(bool Eventstream, bool Eventhouse)> RemoveAsync(EventstreamToEventhouseSpec spec, CancellationToken ct = default) =>
        (await workspace.DeleteAsync("eventstreams", spec.Eventstream, ct).ConfigureAwait(false),
         await workspace.DeleteAsync("eventhouses", spec.Eventhouse, ct).ConfigureAwait(false));

    private static void Check(EventstreamToEventhouseSpec spec)
    {
        // Names go into KQL commands: only plain identifiers.
        if (!Identifier().IsMatch(spec.Table) || spec.Columns.Count == 0 || spec.Columns.Any(c => !Identifier().IsMatch(c.Name) || !Identifier().IsMatch(c.Type)))
            throw new ArgumentException("Table, column names and types must be identifiers, with at least one column.", nameof(spec));
    }

    [GeneratedRegex("^[A-Za-z_][A-Za-z0-9_]*$")]
    private static partial Regex Identifier();
}
