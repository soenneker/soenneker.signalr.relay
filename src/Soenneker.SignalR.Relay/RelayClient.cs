using Soenneker.Atomics.ValueInts;
using Soenneker.SignalR.Relay.Dtos;
using System.Collections.Concurrent;

namespace Soenneker.SignalR.Relay;

/// <summary>Holds routing, membership, and invocation state for an attached client.</summary>
internal sealed class RelayClient(RelayPeer peer, RelayPeer server, string protocol, string? userId, RelayIdentity identity)
{
    public RelayPeer Peer { get; } = peer;
    public RelayPeer Server { get; } = server;
    public string Protocol { get; } = protocol;
    public string? UserId { get; } = userId;
    public RelayIdentity Identity { get; } = identity;

    // Only hub writers initialize these collections under the routing lock.
    // Subscriber filters can also read group membership outside that lock.
    private volatile ConcurrentDictionary<string, byte>? _groups;
    public ConcurrentDictionary<string, byte>? ExistingGroups => _groups;
    public Dictionary<string, TaskCompletionSource<byte[]>>? PendingManagement { get; private set; }
    public Dictionary<Guid, CachedClientResult>? CachedResults { get; private set; }

    /// <summary>Pending management completions keyed by invocation identifier.</summary>
    public Dictionary<string, TaskCompletionSource<byte[]>> ManagementResults => PendingManagement ??= new(StringComparer.Ordinal);

    /// <summary>Management results retained by idempotency key for repeated requests.</summary>
    public Dictionary<Guid, CachedClientResult> RetryableResults => CachedResults ??= [];

    /// <summary>Number of server and management invocations awaiting completion or cleanup.</summary>
    private ValueAtomicInt _outstandingInvocations;

    /// <summary>Gets whether a client completion could match an outstanding invocation.</summary>
    public bool HasOutstandingInvocations => _outstandingInvocations.Read() > 0;

    /// <summary>Counts a newly registered invocation before sending it to the client.</summary>
    public void TrackInvocation() => _outstandingInvocations.Increment();

    /// <summary>Releases the count for a completed or retired invocation.</summary>
    public void ReleaseInvocation() => _outstandingInvocations.Decrement();

    /// <summary>Membership by group name. Zero denotes a connection grant and one denotes an inherited user grant.</summary>
    public ConcurrentDictionary<string, byte> Groups => _groups ??= new(concurrencyLevel: 1, capacity: 1, StringComparer.Ordinal);
}
