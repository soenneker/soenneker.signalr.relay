namespace Soenneker.SignalR.Relay;

internal sealed class RelayHubLease(RelayHub hub) : IDisposable
{
    private int _released;
    public RelayHub Hub => hub;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _released, 1) == 0) hub.Release();
    }
}
