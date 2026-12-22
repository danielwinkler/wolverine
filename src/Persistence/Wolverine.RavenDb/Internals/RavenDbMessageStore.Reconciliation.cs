using Microsoft.Extensions.Logging;
using Raven.Client.Documents;
using Raven.Client.Documents.Session;

namespace Wolverine.RavenDb.Internals;

public partial class RavenDbMessageStore
{
    internal bool Owns(IDocumentStore store) => ReferenceEquals(_store, store);

    // Independent of the request token: cancellation of an in-flight save is itself ambiguous.
    // Retry missing documents (a late commit) and uncertain writes against the original proof.
    internal async Task ReconcileAsync(IAsyncDocumentSession session, Guid attempt,
        IReadOnlyList<Ownership> dispatches, CancellationToken shutdown)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(shutdown);
        budget.CancelAfter(TimeSpan.FromSeconds(2));
        var token = budget.Token;
        var store = session.Advanced.DocumentStore;
        var database = ((InMemoryDocumentSessionOperations)session).DatabaseName;
        var pending = dispatches.ToArray();
        foreach (var delay in new[] { 0, 50, 150, 400 })
        {
            if (token.IsCancellationRequested) break;
            try
            {
                if (delay > 0) await Task.Delay(delay, token);
                var remaining = new List<Ownership>();
                foreach (var page in pending.Chunk(ownershipBatchSize))
                {
                    remaining.AddRange(await releaseAsync(store, database, page,
                        (row, _) => row.PendingDispatchId == attempt, token));
                }

                pending = remaining.ToArray();
                if (pending.Length == 0) return;
            }
            catch (Exception) when (!token.IsCancellationRequested)
            {
                // A failed patch response may already have released some or all of these documents.
            }
            catch (Exception) when (token.IsCancellationRequested)
            {
                break;
            }
        }

        _logger.LogWarning("Could not reconcile {Count} RavenDB inbox documents for save {Attempt}, ids {Ids}",
            pending.Length, attempt, string.Join(", ", pending.Select(x => x.EnvelopeId)));
    }
}
