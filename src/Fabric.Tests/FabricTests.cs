using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using DotNetAzureHarness.RestCore.Auth;
using DotNetAzureHarness.RestCore.Http;
using Fabric.Pipelines;
using Fabric.Rest;

namespace Fabric.Tests;

public class FabricTests
{
    private sealed class Handler(params (HttpStatusCode Status, string Body, string? Location)[] answers) : HttpMessageHandler
    {
        private readonly Queue<(HttpStatusCode, string, string?)> queue = new(answers);

        public List<(HttpMethod Method, Uri Uri, string? Body)> Requests { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Requests.Add((request.Method, request.RequestUri!, request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken)));
            var (status, body, location) = queue.Dequeue();
            var response = new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
            if (location is not null)
                response.Headers.TryAddWithoutValidation("Location", location);
            return response;
        }
    }

    private sealed class Tokens : ITokenProvider
    {
        public ValueTask<AccessToken> GetTokenAsync(string resource, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(new AccessToken("t", DateTimeOffset.UtcNow.AddHours(1)));
    }

    private static FabricClient Client(Handler handler) => new(new RestClient(new HttpClient(handler)), new Tokens(), (_, _) => Task.CompletedTask);

    [Fact]
    public async Task Post_waits_for_the_operation_until_succeeded()
    {
        var h = new Handler(
            (HttpStatusCode.Accepted, "", "https://wabi-x-redirect.analysis.windows.net/v1/operations/0f8fad5b-d9cb-469f-a165-70867728950e"),
            (HttpStatusCode.OK, """{"status":"Running"}""", null),
            (HttpStatusCode.OK, """{"status":"Succeeded"}""", null),
            (HttpStatusCode.OK, """{"id":"x"}""", null));
        var result = await Client(h).PostAsync("workspaces/w/eventhouses", new JsonObject());
        Assert.Equal("x", result!["id"]!.GetValue<string>());
        Assert.EndsWith("/v1/operations/0f8fad5b-d9cb-469f-a165-70867728950e/result", h.Requests[3].Uri.ToString());
        Assert.All(h.Requests, r => Assert.Equal("api.fabric.microsoft.com", r.Uri.Host));
    }

    [Fact]
    public async Task Failed_operation_throws_with_the_service_code()
    {
        var h = new Handler(
            (HttpStatusCode.Accepted, "", "https://api.fabric.microsoft.com/v1/operations/0f8fad5b-d9cb-469f-a165-70867728950e"),
            (HttpStatusCode.OK, """{"status":"Failed","error":{"errorCode":"Boom","message":"no"}}""", null));
        var ex = await Assert.ThrowsAsync<FabricOperationException>(() => Client(h).PostAsync("x", new JsonObject()));
        Assert.Equal("Boom", ex.ErrorCode);
    }

    [Fact]
    public async Task Ensure_keeps_an_existing_item()
    {
        var h = new Handler((HttpStatusCode.OK, """{"value":[{"id":"1","displayName":"a"}]}""", null));
        var item = await new Workspace(Client(h), "w").EnsureAsync("eventhouses", "a");
        Assert.Equal("1", item["id"]!.GetValue<string>());
        Assert.Single(h.Requests);
    }

    [Fact]
    public void Definition_maps_the_columns_into_the_table()
    {
        var spec = new EventstreamToEventhouseSpec("eh", "readings", "es", [new("ts", "datetime"), new("value", "real")]);
        var definition = JsonNode.Parse(EventstreamToEventhouse.Definition(spec, "w", "db"))!;
        Assert.Equal("readings", definition["destinations"]![0]!["properties"]!["tableName"]!.GetValue<string>());
        Assert.Equal(2, definition["operators"]![0]!["properties"]!["columns"]!.AsArray().Count);
        Assert.Throws<ArgumentException>(() => EventstreamToEventhouse.Definition(spec with { Table = "a; .drop table b" }, "w", "db"));
    }

    [Fact]
    public void Event_hub_signature_has_the_expected_shape()
    {
        var sas = EventstreamToEventhouse.EventHubSas("https://ns.servicebus.windows.net/hub", "name", "key", DateTimeOffset.FromUnixTimeSeconds(1000));
        Assert.StartsWith("SharedAccessSignature sr=https%3A%2F%2Fns.servicebus.windows.net%2Fhub&sig=", sas);
        Assert.EndsWith("&se=1000&skn=name", sas);
    }

    [Fact]
    public async Task Wait_returns_once_every_node_is_running()
    {
        var h = new Handler(
            (HttpStatusCode.OK, """{"sources":[{"name":"source","status":"Running"}],"destinations":[{"name":"Eventhouse","status":"Creating"}]}""", null),
            (HttpStatusCode.OK, """{"sources":[{"name":"source","status":"Running"}],"destinations":[{"name":"Eventhouse","status":"Running"}]}""", null));
        var rest = new RestClient(new HttpClient(h));
        var fabric = new FabricClient(rest, new Tokens(), (_, _) => Task.CompletedTask);
        var pipeline = new EventstreamToEventhouse(new Workspace(fabric, "w"), rest, new Tokens());
        await pipeline.WaitUntilRunningAsync(new DeployedPipeline("q", "d", "e", "s"), delay: (_, _) => Task.CompletedTask);
        Assert.Equal(2, h.Requests.Count);
    }
}
