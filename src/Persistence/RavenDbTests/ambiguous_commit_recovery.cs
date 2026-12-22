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
using Wolverine.Persistence;
using Wolverine.ErrorHandling;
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

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task committed_delivery_is_settled_and_unrelated_outputs_still_flush(bool eager)
    {
        using var store = fixture.StartRavenStore();
        var probe = new InboxProbe();
        using var host = await probe.Start(store, opts =>
        {
            opts.Discovery.IncludeType(typeof(ParentProducerHandler));
            opts.LocalQueueFor<DurableProducer>().UseDurableInbox();
            opts.OnException<Exception>().MoveToErrorQueue();
        });

        try
        {
            if (eager) await host.MessageBus().SendAsync(new EagerProducer());
            else await host.MessageBus().SendAsync(new DurableProducer());
            await probe.OtherOutput.Task.WaitAsync(TimeSpan.FromSeconds(10), Token);
            probe.ParentExecutions.ShouldBe(1);
            using var read = store.OpenAsyncSession();
            var inbox = (RavenDbMessageStore)probe.Runtime.Storage;
            var parent = await read.LoadAsync<IncomingMessage>(inbox.IdentityFor(probe.Parent!), Token);
            parent.Status.ShouldBe(EnvelopeStatus.Handled);
            parent.KeepUntil.ShouldNotBeNull();
            parent.HandledByAttempt.ShouldNotBeNull();
            (await inbox.Admin.FetchCountsAsync()).DeadLetter.ShouldBe(0);
            await assertReleased(store, probe, "effects/durable");
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task a_late_dead_letter_cannot_remove_a_committed_parent(bool durableFault)
    {
        using var store = fixture.StartRavenStore();
        var inbox = new RavenDbMessageStore(store, new WolverineOptions());
        var envelope = new Envelope
        {
            Status = EnvelopeStatus.Incoming, Destination = new Uri("local://producer/"),
            OwnerId = 42, Data = [1], MessageType = "producer"
        };
        await inbox.StoreIncomingAsync(envelope);
        await inbox.MarkIncomingEnvelopeAsHandledAsync(envelope);
        var fault = new Envelope
        {
            Status = EnvelopeStatus.Incoming, Destination = new Uri("local://fault/"),
            OwnerId = 42, Data = [2], MessageType = "fault"
        };
        if (durableFault)
        {
            var faults = new DeadLetterFaults();
            await faults.PersistIncomingAsync(fault);
            await ((IDeadLetterFaultStorage)inbox).MoveToDeadLetterStorageAsync(envelope, new IOException(), faults);
            faults.Written.ShouldBeFalse();
        }
        else
        {
            await inbox.MoveToDeadLetterStorageAsync(envelope, new IOException());
        }

        (await inbox.IsHandledAsync(envelope, Token)).ShouldBeTrue();
        (await inbox.ExistsAsync(fault, Token)).ShouldBeFalse();
        (await inbox.Admin.FetchCountsAsync()).DeadLetter.ShouldBe(0);
    }

    [Fact]
    public async Task dropped_http_response_and_late_visibility_use_the_enlisted_database()
    {
        using var database = fixture.StartRavenStore();
        using var other = fixture.StartRavenStore();
        var probe = new InboxProbe();
        using var host = await probe.Start(database);
        // Only the producer uses this client. Its default database is deliberately different.
        using var store = new DocumentStore { Urls = database.Urls, Database = other.Database };
        var fault = new DropSaveResponse();
        store.Conventions.HttpClientType = typeof(ProducerClient);
        store.Conventions.CreateHttpClient = handler => new ProducerClient(handler, fault);
        store.Initialize();
        try
        {
            using var session = store.OpenAsyncSession(database.Database);
            var outbox = new RavenDbOutbox(probe.Runtime, session);
            await session.StoreAsync(new ProducerEffect("effects/dropped"), Token);
            await outbox.SendAsync(new LocalChild());
            var child = outbox.Outstanding.Single();
            probe.Key = ((RavenDbMessageStore)probe.Runtime.Storage).IdentityFor(child);
            probe.ChildId = child.Id;
            probe.Destination = child.Destination;
            var failure = await Should.ThrowAsync<Exception>(() => outbox.SaveChangesAsync(Token));
            failure.ToString().ShouldContain("dropped batch response");
            fault.Hidden.ShouldBeTrue();
            await assertReleased(database, probe, "effects/dropped");
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    private sealed class ProducerClient : HttpClient
    {
        public ProducerClient(HttpClientHandler inner, DropSaveResponse fault) : base(fault)
        {
            fault.InnerHandler = inner;
        }
    }

    private sealed class DropSaveResponse : DelegatingHandler
    {
        private bool _dropped;
        public bool Hidden;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            var response = await base.SendAsync(request, token);
            var path = request.RequestUri!.AbsolutePath;
            if (!_dropped && response.IsSuccessStatusCode && path.EndsWith("/bulk_docs", StringComparison.Ordinal))
            {
                _dropped = true;
                response.Dispose();
                throw new IOException("dropped batch response");
            }

            // Model a replica that cannot see the child on the first direct read.
            if (_dropped && !Hidden && path.EndsWith("/docs", StringComparison.Ordinal))
            {
                Hidden = true;
                response.Content.Dispose();
                response.Content = new StringContent("""{"Results":[null],"Includes":{}}""",
                    System.Text.Encoding.UTF8, "application/json");
            }
            return response;
        }
    }

    [Fact]
    public async Task a_real_rejection_does_not_create_a_child()
    {
        using var store = fixture.StartRavenStore();
        var probe = new InboxProbe();
        using var host = await probe.Start(store);
        try
        {
            const string id = "effects/conflict";
            using (var seed = store.OpenAsyncSession())
            {
                await seed.StoreAsync(new ProducerEffect(id), Token);
                await seed.SaveChangesAsync(Token);
            }

            using var session = store.OpenAsyncSession();
            var outbox = new RavenDbOutbox(probe.Runtime, session);
            await session.StoreAsync(new ProducerEffect(id), string.Empty, id, Token);
            await outbox.SendAsync(new LocalChild());
            var child = outbox.Outstanding.Single();
            await Should.ThrowAsync<Raven.Client.Exceptions.ConcurrencyException>(() => outbox.SaveChangesAsync(Token));
            (await probe.Runtime.Storage.Inbox.ExistsAsync(child, Token)).ShouldBeFalse();
            probe.Runs.ShouldBeEmpty();
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task saga_save_through_a_middleware_session_releases_the_original_child()
    {
        using var store = fixture.StartRavenStore();
        var probe = new InboxProbe();
        using var host = await probe.Start(store, opts =>
        {
            opts.Discovery.IncludeType(typeof(LocalProducerSaga));
            opts.Policies.AddMiddleware<ProducerSessionMiddleware>(x => x.MessageType == typeof(StartProducerSaga));
        });
        try
        {
            await Should.ThrowAsync<IOException>(() => host.MessageBus().InvokeAsync(new StartProducerSaga("saga/1")));
            await assertReleased(store, probe, "effects/saga");
            using var read = store.OpenAsyncSession();
            (await read.LoadAsync<LocalProducerSaga>("saga/1", Token)).ShouldNotBeNull();
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task dead_letter_move_loses_to_a_concurrent_completion()
    {
        using var database = fixture.StartRavenStore();
        using var store = new DocumentStore { Urls = database.Urls, Database = database.Database };
        var writer = new RavenDbMessageStore(database, new WolverineOptions());
        var envelope = new Envelope
        {
            Status = EnvelopeStatus.Incoming, Destination = new Uri("local://producer/"),
            OwnerId = 42, Data = [1], MessageType = "producer"
        };
        await writer.StoreIncomingAsync(envelope);
        var raced = false;
        store.OnBeforeRequest += (_, args) =>
        {
            if (raced || !args.Url.Contains("bulk_docs")) return;
            raced = true;
            writer.MarkIncomingEnvelopeAsHandledAsync(envelope).GetAwaiter().GetResult();
        };
        store.Initialize();
        var inbox = new RavenDbMessageStore(store, new WolverineOptions());
        await inbox.MoveToDeadLetterStorageAsync(envelope, new IOException());
        raced.ShouldBeTrue();
        (await writer.IsHandledAsync(envelope, Token)).ShouldBeTrue();
        (await writer.Admin.FetchCountsAsync()).DeadLetter.ShouldBe(0);
    }

    [Fact]
    public async Task release_skips_completed_reassigned_and_unrelated_work()
    {
        using var store = fixture.StartRavenStore();
        var probe = new InboxProbe();
        using var host = await probe.Start(store, opts =>
        {
            opts.Durability.MessageIdentity = MessageIdentity.IdAndDestination;
            opts.Durability.RecoveryBatchSize = 2;
        });
        try
        {
            var inbox = (RavenDbMessageStore)probe.Runtime.Storage;
            using var session = store.OpenAsyncSession();
            var outbox = new RavenDbOutbox(probe.Runtime, session);
            await session.StoreAsync(new ProducerEffect("effects/batch"), Token);
            for (var i = 0; i < 4; i++) await outbox.SendAsync(new LocalChild());
            var staged = outbox.Outstanding.ToArray();
            var ids = staged.Select(inbox.IdentityFor).ToArray();
            var other = new Envelope
            {
                Id = staged[0].Id, Destination = new Uri("local://unrelated/"), Status = EnvelopeStatus.Incoming,
                OwnerId = probe.Runtime.DurabilitySettings.AssignedNodeNumber, Data = [3], MessageType = "other"
            };
            await inbox.StoreIncomingAsync(other);
            session.Advanced.OnAfterSaveChanges += (_, args) =>
            {
                if (args.Entity is not ProducerEffect) return;
                using var race = store.OpenSession();
                var rows = race.Load<IncomingMessage>(ids);
                rows[ids[0]].Status = EnvelopeStatus.Handled;
                rows[ids[1]].OwnerId = 765;
                rows[ids[2]].PendingDispatchId = Guid.NewGuid();
                race.SaveChanges();
                throw new IOException("lost batch");
            };

            await Should.ThrowAsync<IOException>(() => outbox.SaveChangesAsync(Token));
            using var read = store.OpenAsyncSession();
            var current = await read.LoadAsync<IncomingMessage>(ids, Token);
            current[ids[0]].Status.ShouldBe(EnvelopeStatus.Handled);
            current[ids[1]].OwnerId.ShouldBe(765);
            current[ids[2]].OwnerId.ShouldBe(other.OwnerId);
            current[ids[3]].OwnerId.ShouldBe(0);
            (await read.LoadAsync<IncomingMessage>(inbox.IdentityFor(other), Token)).OwnerId.ShouldBe(other.OwnerId);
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

public record DurableProducer;
public record EagerProducer;
public record OtherOutput;

[WolverineIgnore]
public static class ParentProducerHandler
{
    [Transactional(IdempotencyStyle.Eager)]
    public static Task Handle(EagerProducer command, IAsyncDocumentSession session, IMessageContext context, InboxProbe probe)
        => produce(session, context, probe);

    public static Task Handle(DurableProducer command, IAsyncDocumentSession session, IMessageContext context, InboxProbe probe)
        => produce(session, context, probe);

    private static async Task produce(IAsyncDocumentSession session, IMessageContext context, InboxProbe probe)
    {
        Interlocked.Increment(ref probe.ParentExecutions);
        probe.Parent = context.Envelope;
        await context.SendAsync(new OtherOutput());
        await InboxProbeHandler.Handle(new ProduceLocal("effects/durable", false), session, context, probe);
    }

    public static void Handle(OtherOutput output, InboxProbe probe) => probe.OtherOutput.TrySetResult();
}

public record StartProducerSaga(string Id);

public class ProducerSessionMiddleware
{
    public static void Before(IAsyncDocumentSession session, MessageContext context)
        => context.Transaction.ShouldBeOfType<RavenDbEnvelopeTransaction>().Session.ShouldBeSameAs(session);
}

[WolverineIgnore]
public class LocalProducerSaga : Saga
{
    public string Id { get; set; } = null!;

    public static async Task<LocalProducerSaga> Start(StartProducerSaga command, IAsyncDocumentSession session,
        IMessageContext context, InboxProbe probe)
    {
        await InboxProbeHandler.Handle(new ProduceLocal("effects/saga", false), session, context, probe);
        return new LocalProducerSaga { Id = command.Id };
    }
}
