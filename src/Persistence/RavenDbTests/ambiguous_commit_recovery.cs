using Alba;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;
using Shouldly;
using Wolverine;
using Wolverine.Attributes;
using Wolverine.Http;
using Wolverine.Persistence.Durability;
using Wolverine.RavenDb;
using Wolverine.RavenDb.Internals;
using Wolverine.Runtime;

namespace RavenDbTests;

[Collection("raven")]
public class ambiguous_commit_recovery(DatabaseFixture fixture)
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(MessageIdentity.IdOnly, false)]
    [InlineData(MessageIdentity.IdAndDestination, true)]
    public async Task inline_error_releases_only_the_committed_child_before_the_threshold(
        MessageIdentity identity, bool disableSweep)
    {
        using var store = fixture.StartRavenStore();
        var probe = new InboxProbe();
        using var host = await probe.Start(store, opts =>
        {
            opts.Durability.MessageIdentity = identity;
            if (disableSweep) opts.Durability.InboxStaleTime = null;
        });
        try
        {
            var command = new ProduceLocal(Guid.NewGuid().ToString(), false);
            var failure = await Should.ThrowAsync<IOException>(() => host.MessageBus().InvokeAsync(command));
            failure.Message.ShouldBe("lost save response");
            await assertReleased(store, probe, command.Id);
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task http_preserves_the_failure_and_releases_the_child()
    {
        using var store = fixture.StartRavenStore();
        var probe = new InboxProbe();
        var builder = WebApplication.CreateBuilder([]);
        builder.Host.UseWolverine(opts => probe.Configure(opts, store));
        builder.Services.AddWolverineHttp();
        await using var host = await AlbaHost.For(builder, app =>
        {
            app.Use(async (http, next) =>
            {
                try
                {
                    await next();
                }
                catch (IOException e) when (e.Message == "lost save response")
                {
                    http.Response.StatusCode = 503;
                }
            });
            app.MapWolverineEndpoints(opts => opts.CustomizeHttpEndpointDiscovery(q =>
            {
                q.Includes.WithCondition("The producer", t => t == typeof(LocalProducerEndpoint));
                q.Excludes.WithCondition("Only the producer", t => t != typeof(LocalProducerEndpoint));
            }));
        });
        probe.Attach(host.Services);
        await host.Scenario(x =>
        {
            x.Post.Url("/raven/produce");
            x.StatusCodeShouldBe(503);
        });
        await assertReleased(store, probe, "effects/http");
    }

    [Fact]
    public async Task a_second_explicit_save_leaves_the_first_child_in_custody()
    {
        using var store = fixture.StartRavenStore();
        var probe = new InboxProbe { Block = true };
        using var host = await probe.Start(store);
        try
        {
            using var session = store.OpenAsyncSession();
            var outbox = new RavenDbOutbox(probe.Runtime, session) { MultiFlushMode = MultiFlushMode.AllowMultiples };
            await outbox.SendAsync(new LocalChild());
            var first = outbox.Outstanding.Single();
            var firstId = ((RavenDbMessageStore)probe.Runtime.Storage).IdentityFor(first);
            await outbox.SaveChangesAsync(Token);
            session.Advanced.NumberOfRequests.ShouldBe(1);
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), Token);

            using var request = new CancellationTokenSource();
            probe.AfterSave = request.Cancel;
            await InboxProbeHandler.Handle(new ProduceLocal("effects/two", false), session, outbox, probe);
            await Should.ThrowAsync<IOException>(() => outbox.SaveChangesAsync(request.Token));
            request.IsCancellationRequested.ShouldBeTrue();
            using var read = store.OpenAsyncSession();
            var previous = await read.LoadAsync<IncomingMessage>(firstId, Token);
            previous.OwnerId.ShouldBe(probe.Runtime.DurabilitySettings.AssignedNodeNumber);
            previous.PendingDispatchId.ShouldNotBeNull();
            var failed = await read.LoadAsync<IncomingMessage>(probe.Key, Token);
            failed.OwnerId.ShouldBe(0);
            failed.PendingDispatchId.ShouldBeNull();
            await outbox.FlushOutgoingMessagesAsync();
            probe.Release.TrySetResult();
            await probe.Poll(store);
            await probe.Finished.Task.WaitAsync(TimeSpan.FromSeconds(10), Token);
            await probe.Poll(store);
            probe.Runs.ShouldBe(new[] { first.Id, probe.ChildId });
        }
        finally
        {
            probe.Release.TrySetResult();
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task a_lost_release_reply_cannot_release_a_reclaimed_or_replaced_document(bool replace)
    {
        using var database = fixture.StartRavenStore();
        using var store = new DocumentStore { Urls = database.Urls, Database = database.Database };
        var probe = new InboxProbe();
        var armed = false;
        var lost = false;
        probe.AfterSave = () => armed = true;
        store.OnSucceedRequest += (_, args) =>
        {
            if (!armed || lost || !args.Url.Contains("bulk_docs")) return;
            lost = true;
            using var session = database.OpenSession();
            var row = session.Load<IncomingMessage>(probe.Key);
            row.OwnerId.ShouldBe(0);
            row.Assign(probe.Runtime.DurabilitySettings.AssignedNodeNumber, probe.Now);
            if (replace) row.PendingDispatchId = Guid.NewGuid();
            session.SaveChanges();
            throw new IOException("lost release response");
        };
        store.Initialize();
        using var host = await probe.Start(store);
        try
        {
            var failure = await Should.ThrowAsync<IOException>(() =>
                host.MessageBus().InvokeAsync(new ProduceLocal("effects/claim", false)));
            failure.Message.ShouldBe("lost save response");
            lost.ShouldBeTrue();
            using var read = database.OpenAsyncSession();
            (await read.LoadAsync<IncomingMessage>(probe.Key, Token)).OwnerId.ShouldBe(probe.Runtime.DurabilitySettings.AssignedNodeNumber);
            probe.Runs.ShouldBeEmpty();
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    private static async Task assertReleased(IDocumentStore store, InboxProbe probe, string effect)
    {
        using (var read = store.OpenAsyncSession())
        {
            (await read.LoadAsync<ProducerEffect>(effect, Token)).ShouldNotBeNull();
            var child = await read.LoadAsync<IncomingMessage>(probe.Key, Token);
            child.Status.ShouldBe(EnvelopeStatus.Incoming);
            child.EnvelopeId.ShouldBe(probe.ChildId);
            child.ReceivedAt.ShouldBe(probe.Destination);
            child.OwnerId.ShouldBe(0);
            child.LastOwnershipAt.ShouldBeNull();
            child.PendingDispatchId.ShouldBeNull();
        }
        probe.Runs.ShouldBeEmpty();
        await probe.Poll(store);
        await probe.AssertDelivered(store);
        await probe.Poll(store);
        probe.Runs.ShouldBe(new[] { probe.ChildId });
    }
}

[WolverineIgnore]
public static class LocalProducerEndpoint
{
    [WolverinePost("/raven/produce")]
    public static async Task<string> Post(IAsyncDocumentSession session, IMessageContext context, InboxProbe probe)
    {
        await InboxProbeHandler.Handle(new ProduceLocal("effects/http", false), session, context, probe);
        return "committed";
    }
}
