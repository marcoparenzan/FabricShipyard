using System.Text.Json.Nodes;
using DotNetAzureHarness.RestCore.Auth;
using DotNetAzureHarness.RestCore.Http;

namespace Fabric.Rest;

/// <summary>KQL management commands and queries on a database (<c>/v1/rest/mgmt</c>, <c>/v1/rest/query</c>).</summary>
public sealed class KustoClient
{
    private readonly RestClient rest;
    private readonly RestAuth auth;
    private readonly Uri cluster;
    private readonly string database;

    /// <summary>Creates the client.</summary>
    /// <param name="rest">The HTTP pipeline.</param>
    /// <param name="tokens">Token provider; the token resource is the query URI.</param>
    /// <param name="queryUri">The <c>queryServiceUri</c> of the database.</param>
    /// <param name="database">Database name or id.</param>
    public KustoClient(RestClient rest, ITokenProvider tokens, string queryUri, string database)
    {
        this.rest = rest ?? throw new ArgumentNullException(nameof(rest));
        cluster = new Uri(queryUri.TrimEnd('/'));
        if (cluster.Scheme != Uri.UriSchemeHttps)
            throw new ArgumentException("The query URI must be https.", nameof(queryUri));
        auth = RestAuth.Bearer(tokens, cluster.GetLeftPart(UriPartial.Authority));
        this.database = database;
    }

    /// <summary>Runs a management command (<c>.create-merge table…</c>); returns the rows of the first table.</summary>
    public Task<IReadOnlyList<JsonArray>> CommandAsync(string command, CancellationToken ct = default) => RunAsync("mgmt", command, ct);

    /// <summary>Runs a query; returns the rows of the first table.</summary>
    public Task<IReadOnlyList<JsonArray>> QueryAsync(string query, CancellationToken ct = default) => RunAsync("query", query, ct);

    private async Task<IReadOnlyList<JsonArray>> RunAsync(string endpoint, string csl, CancellationToken ct)
    {
        var body = new JsonObject { ["db"] = database, ["csl"] = csl };
        var response = await rest.SendAsync(RestRequest.Json(HttpMethod.Post, new Uri(cluster, "/v1/rest/" + endpoint), body, auth), ct).ConfigureAwait(false);
        var rows = response.Json()?["Tables"]?[0]?["Rows"] as JsonArray;
        return rows is null ? [] : [.. rows.OfType<JsonArray>()];
    }
}
