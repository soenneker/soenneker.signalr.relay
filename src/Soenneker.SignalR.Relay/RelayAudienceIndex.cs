using System.Runtime.InteropServices;
using System.Runtime.CompilerServices;

namespace Soenneker.SignalR.Relay;

// The owning hub serializes membership changes and recipient snapshots under its routing lock.
/// <summary>Indexes a hub's client connections by audience name.</summary>
internal sealed class RelayAudienceIndex
{
    /// <summary>Connections indexed by group name or user identifier.</summary>
    // Store a single connection directly until a second connection joins.
    private readonly Dictionary<string, (object Clients, RelayClient[]? Snapshot)> _members = new(StringComparer.Ordinal);

    public int Count => _members.Count;

    /// <summary>Adds a connection to the named audience.</summary>
    /// <param name="name">Audience name.</param>
    /// <param name="client">Attached client whose state is being updated.</param>
    public void Add(string name, RelayClient client)
    {
        if (!_members.TryGetValue(name, out var audience))
        {
            _members[name] = (client, null);
            return;
        }

        if (audience.Clients is RelayClient single)
        {
            if (!ReferenceEquals(single, client))
                _members[name] = (new HashSet<RelayClient> { single, client }, null);
            return;
        }

        if (((HashSet<RelayClient>)audience.Clients).Add(client) && audience.Snapshot is not null)
            _members[name] = (audience.Clients, null);
    }

    /// <summary>Removes a connection and drops the audience entry when its last member leaves.</summary>
    /// <param name="name">Audience name.</param>
    /// <param name="client">Attached client whose state is being updated.</param>
    public void Remove(string name, RelayClient client)
    {
        if (!_members.TryGetValue(name, out var audience)) return;
        if (audience.Clients is RelayClient single)
        {
            if (ReferenceEquals(single, client)) _members.Remove(name);
            return;
        }

        var clients = (HashSet<RelayClient>)audience.Clients;
        if (!clients.Remove(client)) return;
        if (clients.Count == 0)
            _members.Remove(name);
        else if (audience.Snapshot is not null)
            _members[name] = (audience.Clients, null);
    }

    /// <summary>Checks whether the audience has any members.</summary>
    /// <param name="name">Audience name.</param>
    /// <returns>True when the named audience contains at least one connection.</returns>
    public bool Contains(string name) => _members.ContainsKey(name);

    /// <summary>Enumerates the audience's connections under the owning hub's routing lock.</summary>
    /// <param name="name">Audience name.</param>
    /// <returns>The indexed connections, or an empty sequence for an unknown audience.</returns>
    public IEnumerable<RelayClient> Members(string name)
    {
        if (!_members.TryGetValue(name, out var audience)) return [];
        if (audience.Clients is HashSet<RelayClient> clients) return clients;
        return audience.Snapshot ?? Snapshot(name);
    }

    internal RelayAudienceEnumerator Enumerate(string name)
    {
        if (!_members.TryGetValue(name, out var audience)) return default;
        return audience.Clients is RelayClient single
            ? new RelayAudienceEnumerator(single)
            : new RelayAudienceEnumerator((HashSet<RelayClient>)audience.Clients);
    }

    internal bool HasGroupMember(string name, string group)
    {
        if (!_members.TryGetValue(name, out var audience)) return false;
        if (audience.Clients is RelayClient single)
            return single.ExistingGroups?.ContainsKey(group) == true;

        foreach (var client in (HashSet<RelayClient>)audience.Clients)
            if (client.ExistingGroups?.ContainsKey(group) == true) return true;
        return false;
    }

    // Only immutable snapshots can be read after the routing lock is released.
    internal RelayClient[] Snapshot(string name)
    {
        ref var audience = ref CollectionsMarshal.GetValueRefOrNullRef(_members, name);
        if (Unsafe.IsNullRef(ref audience)) return [];
        return audience.Snapshot ??= audience.Clients is RelayClient single ? [single] : ((HashSet<RelayClient>)audience.Clients).ToArray();
    }
}
