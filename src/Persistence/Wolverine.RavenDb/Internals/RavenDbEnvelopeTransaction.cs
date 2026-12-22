using Microsoft.Extensions.Logging;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions.Documents.Session;
using Wolverine.Persistence.Durability;
using Wolverine.Runtime;
using Wolverine.Transports;

namespace Wolverine.RavenDb.Internals;

public class RavenDbEnvelopeTransaction : IEnvelopeTransaction
{
    private readonly int _nodeId;
    private readonly RavenDbMessageStore _store;
    private readonly MessageContext _context;

    // GH-5016: owned by any node (0) under ServerlessWithOutbox, which has no node record to own them. GH-5038:
    // otherwise this node, like every other store, rather than whatever the envelope was stamped with
    private readonly int _outgoingOwnerId;

    public RavenDbEnvelopeTransaction(IAsyncDocumentSession session, MessageContext context)
    {
        _store = context.Storage as RavenDbMessageStore ??
                 context.Runtime.Stores.AllStores().OfType<RavenDbMessageStore>()
                     .SingleOrDefault(x => x.Owns(session.Advanced.DocumentStore)) ??
                 throw new InvalidOperationException(
                     "This Wolverine application is not using RavenDb as the backing message persistence");
        _nodeId = context.Runtime.Options.Durability.AssignedNodeNumber;
        _outgoingOwnerId = context.Runtime.Options.Durability.OutgoingOwnerId;

        _context = context;
        Session = session;
        Session.Advanced.ExternalState[SessionKey] = this;
        Session.Advanced.OnBeforeStore += startOwnershipClock;
    }

    private void startOwnershipClock(object? sender, BeforeStoreEventArgs args)
    {
        // A handler can stage a child long before it saves. Once saved, the document has a
        // change vector and subsequent edits must leave the receiver's clock alone.
        if (args.Entity is IncomingMessage { LastOwnershipAt: not null } child &&
            Session.Advanced.GetChangeVectorFor(child) == null)
        {
            child.LastOwnershipAt = _store.Clock.GetUtcNow();
        }
    }

    /// <summary>
    /// GH-6824. True once the incoming envelope's mark as Handled was put into <see cref="Session" />
    /// </summary>
    internal bool InboxMarkQueued { get; private set; }

    /// <summary>
    /// GH-6824. Put the mark of the incoming envelope as Handled into <see cref="Session" />, so the next
    /// <c>SaveChangesAsync()</c> commits it in the same batch as the handler's own work, as PostgreSQL commits it in the
    /// handler's transaction. Saved on its own afterwards, a process that died in between left the work committed and
    /// the envelope Incoming, and recovery ran the handler again. The same rules as the relational stores decide when
    /// the handler's commit carries the mark
    /// </summary>
    internal void QueueInboxMark()
    {
        if (InboxMarkQueued) return;

        var envelope = _context.Envelope;

        // No envelope is an HTTP request, and no destination is nothing a listener received
        if (envelope?.Destination == null) return;

        // Only a durable endpoint has an inbox document to mark
        if (!envelope.WasPersistedInInbox) return;

        // The eager idempotency check stored this execution's document already Handled, in this session
        if (envelope.Status == EnvelopeStatus.Handled) return;

        // F13: a handler that rescheduled its envelope handed the document back as Scheduled
        if (_context.HasRescheduledEnvelope) return;

        // GH-5045: only when this store holds the document
        if (!envelope.InboxRowIsIn(_store, _context.Runtime.Storage)) return;

        _parent = new RavenDbMessageStore.Parent(_store.IdentityFor(envelope), envelope.Id, envelope.Destination);
        Session.Advanced.Defer(_store.BuildMarkAsHandledCommand(envelope, _attempt ??= Guid.NewGuid()));
        InboxMarkQueued = true;
    }

    /// <summary>
    /// GH-6824. Called once the session that carried the mark is saved: the envelope is Handled, so
    /// DurableReceiver does not mark it a second time
    /// </summary>
    internal void AfterCommit()
    {
        if (!InboxMarkQueued || _context.Envelope == null) return;
        _context.Envelope.Status = EnvelopeStatus.Handled;
    }
    
    public async Task<bool> TryMakeEagerIdempotencyCheckAsync(Envelope envelope, DurabilitySettings settings,
        CancellationToken cancellation)
    {
        var copy = Envelope.ForPersistedHandled(envelope, settings.Clock.GetUtcNow(), settings);
        try
        {
            // GH-6316: StoreAsync replaces a document that is already there, so the write alone never failed for
            // an envelope that was handled before. Look for it first, then store the Handled document as one that
            // must not exist yet, so a concurrent attempt that got past the look fails at SaveChangesAsync with a
            // ConcurrencyException instead of overwriting the first one's document
            if (await Session.Advanced.ExistsAsync(_store.IdentityFor(copy), cancellation))
            {
                return false;
            }

            var eager = await _store.StoreIncomingAsync(Session, copy, mustNotExist: true);
            eager.HandledByAttempt = _attempt ??= Guid.NewGuid();
            _parent = new RavenDbMessageStore.Parent(eager.Id, eager.EnvelopeId, eager.ReceivedAt);
            envelope.WasPersistedInInbox = true;
            envelope.Status = EnvelopeStatus.Handled;
            return true;
        }
        // GH-6306: only a duplicate is a duplicate. The session refuses a second document with the same id; any other
        // failure propagates as itself rather than being reported as a DuplicateIncomingEnvelopeException
        catch (NonUniqueObjectException)
        {
            return false;
        }
    }

    public IAsyncDocumentSession Session { get; }

    public Task PersistOutgoingAsync(Envelope envelope)
    {
        return Session.StoreAsync(buildOutgoing(envelope));
    }

    public async Task PersistOutgoingAsync(Envelope[] envelopes)
    {
        foreach (var envelope in envelopes)
        {
            await Session.StoreAsync(buildOutgoing(envelope));
        }
    }

    private OutgoingMessage buildOutgoing(Envelope envelope)
    {
        return new OutgoingMessage(envelope) { OwnerId = _outgoingOwnerId };
    }

    internal const string SessionKey = "Wolverine.RavenDb.EnlistedTransaction";
    private readonly List<RavenDbMessageStore.Ownership> _dispatches = new();
    private Guid? _attempt;
    private RavenDbMessageStore.Parent? _parent;

    public async Task PersistIncomingAsync(Envelope envelope)
    {
        var child = await _store.StoreIncomingAsync(Session, envelope);
        if (!child.LastOwnershipAt.HasValue) return;
        if (child.OwnerId != _nodeId || !envelope.IsFromLocalDurableQueue() ||
            child.ReceivedAt?.Scheme != TransportConstants.Local ||
            (_context.Envelope is { } parent && child.Id == _store.IdentityFor(parent))) return;

        child.PendingDispatchId = _attempt ??= Guid.NewGuid();
        _dispatches.Add(new RavenDbMessageStore.Ownership(child.Id, child.EnvelopeId, child.ReceivedAt, child.OwnerId, null));
    }

    internal async Task SaveChangesAsync(CancellationToken cancellation)
    {
        try
        {
            await Session.SaveChangesAsync(cancellation).ConfigureAwait(false);
        }
        catch (Exception failure) when (_attempt.HasValue)
        {
            // An exception, including one from a client callback, cannot tell us whether the
            // server committed. Never flush a child once we have attempted to release it.
            try
            {
                var ids = _dispatches.Select(x => x.Id).ToHashSet(StringComparer.OrdinalIgnoreCase);
                foreach (var envelope in _context.Outstanding)
                {
                    if (envelope.IsFromLocalDurableQueue() && ids.Contains(_store.IdentityFor(envelope)))
                        envelope.LeftInInboxForRecovery = true;
                }

                var applied = await _store.ReconcileAsync(Session, _attempt.Value, _parent, _dispatches,
                    _context.Runtime.Cancellation);
                if (applied && _context.Channel is not (null or InvocationCallback))
                {
                    // The marker proves the batch committed, not that every client callback succeeded.
                    // Report the error, settle this delivery and let the normal pipeline flush other outputs.
                    _context.Runtime.Logger.LogError(failure,
                        "RavenDB save {Attempt} reported an error after committing delivery {EnvelopeId}. Check client callbacks",
                        _attempt, _parent!.EnvelopeId);
                    return;
                }
            }
            catch (Exception error)
            {
                _context.Runtime.Logger.LogWarning("RavenDB reconciliation for {Attempt} failed with {Error}",
                    _attempt, error.GetType().Name);
            }

            throw;
        }
        finally
        {
            retire();
        }
    }

    private void retire()
    {
        _dispatches.Clear();
        _attempt = null;
        _parent = null;
    }

    internal void Detach()
    {
        Session.Advanced.OnBeforeStore -= startOwnershipClock;
        retire();
        if (Session.Advanced.ExternalState.TryGetValue(SessionKey, out var current) && ReferenceEquals(current, this))
            Session.Advanced.ExternalState.Remove(SessionKey);
    }

    public ValueTask RollbackAsync()
    {
        Detach();
        return ValueTask.CompletedTask;
    }
}
