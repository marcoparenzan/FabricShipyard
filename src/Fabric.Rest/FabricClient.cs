using System.Text.Json.Nodes;
using DotNetAzureHarness.RestCore.Auth;
using DotNetAzureHarness.RestCore.Http;

namespace Fabric.Rest;

/// <summary>A Fabric long-running operation that did not succeed.</summary>
public sealed class FabricOperationException(string status, string? code, string? message)
    : Exception($"Fabric operation {status}" + (code is null ? "" : $" ({code})") + (message is null ? "" : $": {message}"))
{
    /// <summary>The service error code.</summary>
    public string? ErrorCode { get; } = code;
}

/// <summary>
/// Microsoft Fabric REST (<c>https://api.fabric.microsoft.com/v1</c>): workspaces and items, with paging and
/// long-running operations. Fabric answers 202 with a <c>Location</c> to an operation whose <c>status</c> must be read,
/// which is not the ARM convention.
/// </summary>
public sealed class FabricClient
{
    /// <summary>The token resource of the Fabric API.</summary>
    public const string Audience = "https://api.fabric.microsoft.com";

    private static readonly Uri Root = new("https://api.fabric.microsoft.com/v1/");

    private readonly RestClient rest;
    private readonly RestAuth auth;
    private readonly Func<TimeSpan, CancellationToken, Task> delay;

    /// <summary>Creates the client.</summary>
    public FabricClient(RestClient rest, ITokenProvider tokens, Func<TimeSpan, CancellationToken, Task>? delay = null)
    {
        this.rest = rest ?? throw new ArgumentNullException(nameof(rest));
        auth = RestAuth.Bearer(tokens, Audience);
        this.delay = delay ?? Task.Delay;
    }

    /// <summary>GET a path below <c>/v1/</c>.</summary>
    public async Task<JsonNode?> GetAsync(string path, CancellationToken ct = default) =>
        (await rest.SendAsync(new RestRequest(HttpMethod.Get, new Uri(Root, path)) { Auth = auth }, ct).ConfigureAwait(false)).Json();

    /// <summary>Lists a collection, following <c>continuationUri</c>.</summary>
    public IAsyncEnumerable<JsonNode> ListAsync(string path, CancellationToken ct = default) =>
        Paging.ReadAllAsync(rest, new RestRequest(HttpMethod.Get, new Uri(Root, path)) { Auth = auth }, PageFormat.Fabric, ct);

    /// <summary>POST and, when Fabric answers 202, wait for the operation. Returns the result when there is one.</summary>
    public async Task<JsonNode?> PostAsync(string path, JsonNode? body, CancellationToken ct = default)
    {
        var response = await rest.SendAsync(RestRequest.Json(HttpMethod.Post, new Uri(Root, path), body, auth), ct).ConfigureAwait(false);
        if (response.StatusCode != 202)
            return response.Json();

        var operation = OperationUri(response);
        var started = DateTimeOffset.UtcNow;
        var wait = response.Header("Retry-After");
        while (DateTimeOffset.UtcNow - started < TimeSpan.FromMinutes(10))
        {
            await delay(TimeSpan.FromSeconds(Math.Clamp(int.TryParse(wait, out var s) ? s : 2, 1, 30)), ct).ConfigureAwait(false);
            var poll = await rest.SendAsync(new RestRequest(HttpMethod.Get, operation) { Auth = auth }, ct).ConfigureAwait(false);
            var state = poll.Json();
            var status = state?["status"]?.GetValue<string>();
            if (status == "Succeeded")
            {
                // Only some operations have a result; a 400 here means there is none.
                var result = await rest.SendAsync(new RestRequest(HttpMethod.Get, new Uri(operation.GetLeftPart(UriPartial.Path).TrimEnd('/') + "/result")) { Auth = auth, AcceptStatus = [400, 404] }, ct).ConfigureAwait(false);
                return result.IsSuccess ? result.Json() : null;
            }

            if (status is "Failed" or "Undefined")
                throw new FabricOperationException(status, state?["error"]?["errorCode"]?.GetValue<string>(), state?["error"]?["message"]?.GetValue<string>());
            wait = poll.Header("Retry-After") ?? wait;
        }

        throw new TimeoutException("Fabric operation still running after 10 minutes.");
    }

    // Location may point to a regional host (*.analysis.windows.net). The token is not sent there: the same
    // operation is read on api.fabric.microsoft.com by its id.
    private static Uri OperationUri(RestResponse response)
    {
        var id = response.Header("x-ms-operation-id") ?? response.Header("Location")?.Split('?')[0].TrimEnd('/').Split('/')[^1];
        return Guid.TryParse(id, out var operationId)
            ? new Uri(Root, $"operations/{operationId}")
            : throw new FabricOperationException("accepted", null, "202 without an operation id");
    }

    /// <summary>DELETE; false when the item did not exist.</summary>
    public async Task<bool> DeleteAsync(string path, CancellationToken ct = default) =>
        (await rest.SendAsync(new RestRequest(HttpMethod.Delete, new Uri(Root, path)) { Auth = auth, AcceptStatus = [404] }, ct).ConfigureAwait(false)).StatusCode != 404;
}
