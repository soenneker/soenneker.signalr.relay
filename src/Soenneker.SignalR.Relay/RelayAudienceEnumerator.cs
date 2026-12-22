namespace Soenneker.SignalR.Relay;

// Used only while holding the hub routing lock. Never copy a snapshot just to walk a grant.
internal ref struct RelayAudienceEnumerator
{
    private HashSet<RelayClient>.Enumerator _clients;
    private readonly bool _multiple;
    private RelayClient? _single;

    internal RelayAudienceEnumerator(RelayClient single) => _single = single;

    internal RelayAudienceEnumerator(HashSet<RelayClient> clients)
    {
        _multiple = true;
        _clients = clients.GetEnumerator();
    }

    public readonly RelayAudienceEnumerator GetEnumerator() => this;

    public RelayClient Current { get; private set; } = null!;

    public bool MoveNext()
    {
        if (_multiple)
        {
            if (!_clients.MoveNext()) return false;
            Current = _clients.Current;
            return true;
        }

        if (_single is null) return false;
        Current = _single;
        _single = null;
        return true;
    }
}
