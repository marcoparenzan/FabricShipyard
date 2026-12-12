using System.Text;
using System.Text.Json.Nodes;

namespace Fabric.Rest;

/// <summary>The items of one workspace.</summary>
public sealed class Workspace(FabricClient fabric, string workspaceId)
{
    /// <summary>The workspace id.</summary>
    public string Id { get; } = workspaceId;

    private string At(string tail) => $"workspaces/{Uri.EscapeDataString(Id)}/{tail}";

    /// <summary>The id of the workspace with this display name, or null.</summary>
    public static async Task<string?> FindIdAsync(FabricClient fabric, string displayName, CancellationToken ct = default)
    {
        await foreach (var w in fabric.ListAsync("workspaces", ct).ConfigureAwait(false))
        {
            if (w["displayName"]?.GetValue<string>() == displayName)
                return w["id"]?.GetValue<string>();
        }

        return null;
    }

    /// <summary>The item of a collection (<c>eventhouses</c>, <c>kqlDatabases</c>, <c>eventstreams</c>...) by name, or null.</summary>
    public async Task<JsonNode?> FindAsync(string collection, string displayName, CancellationToken ct = default)
    {
        await foreach (var item in fabric.ListAsync(At(collection), ct).ConfigureAwait(false))
        {
            if (item["displayName"]?.GetValue<string>() == displayName)
                return item;
        }

        return null;
    }

    /// <summary>
    /// Creates the item when missing and returns it (an existing one is left unchanged). <paramref name="parts"/> are the
    /// definition files (path → text), for items that are created from a definition.
    /// </summary>
    public async Task<JsonNode> EnsureAsync(string collection, string displayName, IReadOnlyDictionary<string, string>? parts = null, CancellationToken ct = default)
    {
        var existing = await FindAsync(collection, displayName, ct).ConfigureAwait(false);
        if (existing is not null)
            return existing;
        var body = new JsonObject { ["displayName"] = displayName };
        if (parts is { Count: > 0 })
        {
            body["definition"] = new JsonObject
            {
                ["parts"] = new JsonArray([.. parts.Select(p => (JsonNode)new JsonObject
                {
                    ["path"] = p.Key,
                    ["payload"] = Convert.ToBase64String(Encoding.UTF8.GetBytes(p.Value)),
                    ["payloadType"] = "InlineBase64",
                })]),
            };
        }

        await fabric.PostAsync(At(collection), body, ct).ConfigureAwait(false);
        // A new item can take a few seconds to show up in the list.
        for (var i = 0; i < 30; i++)
        {
            var created = await FindAsync(collection, displayName, ct).ConfigureAwait(false);
            if (created is not null)
                return created;
            await Task.Delay(TimeSpan.FromSeconds(3), ct).ConfigureAwait(false);
        }

        throw new TimeoutException($"'{displayName}' was created but does not appear in {collection}.");
    }

    /// <summary>Deletes an item by name. False when there was none.</summary>
    public async Task<bool> DeleteAsync(string collection, string displayName, CancellationToken ct = default)
    {
        var item = await FindAsync(collection, displayName, ct).ConfigureAwait(false);
        return item is not null && await fabric.DeleteAsync(At("items/" + item["id"]!.GetValue<string>()), ct).ConfigureAwait(false);
    }

    /// <summary>The running topology of an Eventstream (sources, streams, operators, destinations with status).</summary>
    public async Task<JsonNode> EventstreamTopologyAsync(string eventstreamId, CancellationToken ct = default) =>
        (await fabric.GetAsync(At($"eventstreams/{eventstreamId}/topology"), ct).ConfigureAwait(false))!;

    /// <summary>The connection of a custom endpoint source. It contains keys: never log it.</summary>
    public async Task<JsonNode> SourceConnectionAsync(string eventstreamId, string sourceId, CancellationToken ct = default) =>
        (await fabric.GetAsync(At($"eventstreams/{eventstreamId}/sources/{sourceId}/connection"), ct).ConfigureAwait(false))!;
}
