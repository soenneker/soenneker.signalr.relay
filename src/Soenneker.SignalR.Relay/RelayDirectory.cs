using System.Collections.Concurrent;

using Soenneker.SignalR.Relay.Abstract;
using Soenneker.SignalR.Relay.Dtos;

namespace Soenneker.SignalR.Relay;

/// <summary>Indexes hubs and session bindings by their case-sensitive names and tokens.</summary>
internal sealed class RelayDirectory : IRelayDirectory
{
    private readonly RelayResultBudget _results = new();

    /// <summary>Hubs created on first access, keyed by name.</summary>
    private readonly ConcurrentDictionary<string, RelayHub> _hubs = new(StringComparer.Ordinal);

    /// <summary>Hub and identity bound to each active session token.</summary>
    private readonly ConcurrentDictionary<string, (string Hub, RelayIdentity Identity)> _sessions = new(StringComparer.Ordinal);

    public bool TryBind(string hub, RelayIdentity identity) =>
        identity.Token.Length == 0 || _sessions.TryAdd(identity.Token, (hub, identity));

    public bool IsBound(string token) => _sessions.ContainsKey(token);

    public bool CanResume(string hub, string token, System.Security.Claims.ClaimsPrincipal principal) =>
        !_sessions.TryGetValue(token, out var current) || (current.Hub == hub && current.Identity.Matches(principal));

    public void Unbind(RelayIdentity identity)
    {
        if (identity.Token.Length != 0) _sessions.TryRemove(identity.Token, out _);
    }

    public void Maintain(DateTimeOffset now)
    {
        foreach (var entry in _hubs)
        {
            entry.Value.Maintain(now);
            if (entry.Value.TryRetire()) _hubs.TryRemove(entry);
        }
    }

    public RelayStatistics GetStatistics()
    {
        long clients = 0, servers = 0, users = 0, groups = 0, invocations = 0;
        foreach (var entry in _hubs)
        {
            var hub = entry.Value.GetStatistics();
            clients += hub.ClientConnections;
            servers += hub.AvailableServerTunnels;
            users += hub.ConnectedUsers;
            groups += hub.ActiveGroups;
            invocations += hub.PendingServerInvocations;
        }
        return new RelayStatistics(clients, servers, users, groups, invocations);
    }

    public RelayHub? Find(string name) => _hubs.GetValueOrDefault(name);

    public RelayHubLease Acquire(string name)
    {
        while (true)
        {
            var hub = _hubs.GetOrAdd(name, static (_, budget) => new RelayHub(budget), _results);
            if (hub.TryAcquire() is { } lease) return lease;
            _hubs.TryRemove(new KeyValuePair<string, RelayHub>(name, hub));
        }
    }
}
