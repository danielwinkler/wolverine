using Microsoft.Extensions.Logging;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;

namespace Wolverine.RavenDb.Internals;

public partial class RavenDbMessageStore
{
    internal record Parent(string Id, Guid EnvelopeId, Uri? Destination);

    internal bool Owns(IDocumentStore store) => ReferenceEquals(_store, store);

    // Independent of the request token: cancellation of an in-flight save is itself ambiguous.
    // Retry missing documents (a late commit) and uncertain writes against the original proof.
    internal async Task<bool> ReconcileAsync(IAsyncDocumentSession session, Guid attempt, Parent? parent,
        IReadOnlyList<Ownership> dispatches, CancellationToken shutdown)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(shutdown);
        budget.CancelAfter(TimeSpan.FromSeconds(2));
        var token = budget.Token;
        var store = session.Advanced.DocumentStore;
        var database = ((InMemoryDocumentSessionOperations)session).DatabaseName;
        var pending = dispatches.ToArray();
        var applied = false;
        foreach (var delay in new[] { 0, 50, 150, 400 })
        {
            if (token.IsCancellationRequested) break;
            try
            {
                if (delay > 0) await Task.Delay(delay, token);
                if (parent != null)
                {
                    using var read = store.OpenAsyncSession(new SessionOptions { Database = database, NoCaching = true });
                    var row = await read.LoadAsync<IncomingMessage>(parent.Id, token);
                    if (row?.Status == EnvelopeStatus.Handled)
                    {
                        applied = row.HandledByAttempt == attempt &&
                                  matches(read, row, new Envelope { Id = parent.EnvelopeId, Destination = parent.Destination });
                        parent = null;
                    }
                }
            }
            catch (Exception)
            {
                if (token.IsCancellationRequested) break;
                // The parent and its children can become visible independently during replication.
            }

            var remaining = new List<Ownership>();
            foreach (var page in pending.Chunk(ownershipBatchSize))
            {
                try
                {
                    remaining.AddRange(await releaseAsync(store, database, page,
                        (row, _) => row.PendingDispatchId == attempt, token));
                }
                catch (Exception)
                {
                    // A failed patch response may already have released some or all of these documents.
                    remaining.AddRange(page);
                }
            }

            pending = remaining.ToArray();
            if (pending.Length == 0 && parent == null) return applied;
        }

        _logger.LogWarning("Could not reconcile {Count} RavenDB inbox documents for save {Attempt}, parent {ParentId}, children {Ids}",
            pending.Length + (parent == null ? 0 : 1), attempt, parent?.EnvelopeId, string.Join(", ", pending.Select(x => x.EnvelopeId)));
        return applied;
    }
}
