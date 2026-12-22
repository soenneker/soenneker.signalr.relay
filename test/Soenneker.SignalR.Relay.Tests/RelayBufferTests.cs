using Soenneker.SignalR.Relay.Dtos;
using System;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Connections;
using Microsoft.Azure.SignalR.Protocol;

namespace Soenneker.SignalR.Relay.Tests;

public sealed class RelayBufferTests
{
    [Test]
    public async Task SingleAudiencePromotionKeepsOldSnapshotsStable()
    {
        var index = new RelayAudienceIndex();
        var first = new RelayClient(null!, null!, "json", "user", null!);
        var second = new RelayClient(null!, null!, "json", "user", null!);
        index.Add("user", first);
        var snapshot = index.Snapshot("user");
        index.Add("user", first);
        index.Remove("user", second);
        await Assert.That(ReferenceEquals(index.Snapshot("user"), snapshot)).IsTrue();
        index.Add("user", second);
        var both = index.Snapshot("user");
        index.Remove("user", first);
        await Assert.That(index.Snapshot("user")[0]).IsSameReferenceAs(second);
        index.Remove("user", second);
        await Assert.That(index.Count).IsEqualTo(0);
        await Assert.That(snapshot.Length).IsEqualTo(1);
        await Assert.That(both.Length).IsEqualTo(2);
    }

    [Test]
    public async Task DefaultGrantLimitExcludesExplicitLifetimesAndLeaveClearsAll()
    {
        var users = new RelayAudienceIndex();
        var groups = new RelayAudienceIndex();
        var grants = new RelayUserGroups(users, groups);
        var client = new RelayClient(null!, null!, "json", "user", null!);
        users.Add("user", client);
        grants.Join("user", "explicit", 600);
        for (int i = 0; i <= 100; i++) grants.Join("user", i.ToString(), null);
        await Assert.That(grants.Contains("user", "explicit")).IsTrue();
        await Assert.That(grants.Contains("user", "0")).IsFalse();
        await Assert.That(groups.Count).IsEqualTo(101);
        grants.Leave("user", null);
        await Assert.That(grants.HasGrants).IsFalse();
        await Assert.That(groups.Count).IsEqualTo(0);
        await Assert.That(client.Groups.IsEmpty).IsTrue();
    }

    [Test]
    public async Task CachedAudienceHonorsPerMessageExclusions()
    {
        var hub = new RelayHub();
        var budget = new RelayOutputBudget(1 << 20);
        await using var server = new DefaultConnectionContext("server");
        await using var transport = new DefaultConnectionContext("client");
        using var lifetime = new System.Threading.CancellationTokenSource();
        var tunnel = new RelayPeer(server, budget, "api");
        var peer = new RelayPeer(transport, budget);
        hub.Register(tunnel);
        var client = hub.Attach(peer, "json", "user", new OpenConnectionMessage(peer.Id, []), new RelayIdentity("", [], lifetime))!;
        hub.JoinGroup(peer.Id, "group");
        var payloads = new System.Collections.Generic.Dictionary<string, ReadOnlyMemory<byte>> { ["json"] = new byte[5] };

        hub.Dispatch(tunnel, new GroupBroadcastDataMessage("group", [peer.Id], payloads));
        hub.Dispatch(tunnel, new GroupBroadcastDataMessage("group", payloads) { ExcludedUserList = ["user"] });
        hub.SendManaged(null, "group", null, [peer.Id], new byte[5], default, null, null);
        hub.SendManaged(peer.Id, null, null, [peer.Id], new byte[5], default, null, null);
        await Assert.That(peer.PendingBytes).IsEqualTo(0L);

        hub.Dispatch(tunnel, new GroupBroadcastDataMessage("group", payloads));
        hub.SendManaged(peer.Id, null, null, [], new byte[5], default, null, null);
        await Assert.That(peer.PendingBytes).IsEqualTo(10L);

        hub.Dispatch(tunnel, new MultiGroupBroadcastDataMessage(["group"], payloads));
        hub.Dispatch(tunnel, new MultiUserDataMessage(["user"], payloads));
        hub.Dispatch(tunnel, new MultiConnectionDataMessage([peer.Id], payloads));
        hub.Dispatch(tunnel, new MultiConnectionDataMessage(["missing"], payloads));
        await Assert.That(peer.PendingBytes).IsEqualTo(25L);

        hub.LeaveGroup(peer.Id, "group");
        hub.Dispatch(tunnel, new MultiGroupBroadcastDataMessage(["group"], payloads));
        await Assert.That(peer.PendingBytes).IsEqualTo(25L);
        hub.Detach(client);
        hub.Remove(tunnel);
    }

    [Test]
    public async Task BlockedTransportRemainsChargedUntilWriteIsCanceled()
    {
        var budget = new RelayOutputBudget(1024);
        var pipe = new System.IO.Pipelines.Pipe(new System.IO.Pipelines.PipeOptions(pauseWriterThreshold: 1, resumeWriterThreshold: 1));
        await using var connection = new DefaultConnectionContext("slow") { Transport = new TestDuplexPipe(pipe.Reader, pipe.Writer) };
        using var timeout = new System.Threading.CancellationTokenSource(TimeSpan.FromSeconds(5));
        var peer = new RelayPeer(connection, budget);
        var pump = peer.Pump(timeout.Token);
        peer.Send(new byte[400]);
        var read = await pipe.Reader.ReadAsync(timeout.Token);
        peer.Send(new byte[300]);
        peer.Abort();
        await Assert.That(budget.Used).IsEqualTo(400);
        timeout.Cancel();
        try { await pump; } catch (OperationCanceledException) when (timeout.IsCancellationRequested) { }
        await Assert.That(budget.Used).IsEqualTo(0);
        pipe.Reader.AdvanceTo(read.Buffer.End);
        await pipe.Reader.CompleteAsync();
        await pipe.Writer.CompleteAsync();
        await WaitForAbort(connection);
    }

    [Test]
    public async Task PressureEvictsBackloggedClientAndReleasesAllReservations()
    {
        var budget = new RelayOutputBudget(1024);
        await using var slowConnection = new DefaultConnectionContext("slow");
        await using var freshConnection = new DefaultConnectionContext("fresh");
        await using var tunnelConnection = new DefaultConnectionContext("server");
        var slow = new RelayPeer(slowConnection, budget);
        var fresh = new RelayPeer(freshConnection, budget);
        var tunnel = new RelayPeer(tunnelConnection, budget, "api");
        slow.Send(new byte[800]);
        tunnel.Send(new byte[100]);
        await Assert.That(budget.Used).IsEqualTo(900);
        fresh.Send(new byte[128]);
        await Assert.That(budget.Used).IsEqualTo(228);
        await Assert.That(slow.PendingBytes).IsEqualTo(0);
        await Assert.That(fresh.PendingBytes).IsEqualTo(128);
        await Assert.That(tunnel.PendingBytes).IsEqualTo(100);
        slow.Send(new byte[10]);
        fresh.Abort();
        tunnel.Abort();
        await Assert.That(budget.Used).IsEqualTo(0);
        await Task.WhenAll(WaitForAbort(slowConnection), WaitForAbort(freshConnection), WaitForAbort(tunnelConnection));
    }

    [Test]
    public async Task BusyClientLeavesRoomForControlFramesOnItsServerTunnel()
    {
        var transport = new DefaultConnectionContext("test-server");
        var peer = new RelayPeer(transport, new RelayOutputBudget(64 << 20));
        var message = new ConnectionDataMessage("client", new byte[64 * 1024]);
        var count = 0;
        while (peer.TryForward(message)) count++;
        await Assert.That(count is > 0 and < 64).IsTrue();
        peer.Send(new CloseConnectionMessage("client"));
        await Assert.That(transport.ConnectionClosed.IsCancellationRequested).IsFalse();
        await transport.DisposeAsync();
    }

    [Test]
    public async Task DrainingTunnelFinishesExistingWorkAndRefusesNewClients()
    {
        await using var server = new DefaultConnectionContext("server");
        await using var connection = new DefaultConnectionContext("client");
        using var lifetime = new System.Threading.CancellationTokenSource();
        var peer = new RelayPeer(server, new RelayOutputBudget(64 << 20), "api");
        var receiver = new RelayPeer(connection, new RelayOutputBudget(64 << 20));
        var hub = new RelayHub();
        hub.Register(peer);
        var open = new OpenConnectionMessage(receiver.Id, []);
        var identity = new RelayIdentity("token", [], lifetime);
        var attached = hub.Attach(receiver, "json", "user", open, identity);
        await Assert.That(attached).IsNotNull();
        hub.Dispatch(peer, new PingMessage { Messages = ["shutdown", "fin:2"] });
        await Assert.That(hub.ServerCount).IsEqualTo(0);
        await Assert.That(hub.Contains(receiver.Id)).IsTrue();
        await Assert.That(hub.JoinGroup(receiver.Id, "existing")).IsTrue();
        await Assert.That(hub.Attach(receiver, "json", "user", open, identity)).IsNull();
        hub.Remove(peer);
        await Assert.That(hub.Contains(receiver.Id)).IsFalse();
        await WaitForAbort(connection);
    }

    [Test]
    public async Task SubscriberFiltersRejectUnknownSyntaxAndRespectAudience()
    {
        await using var transport = new DefaultConnectionContext("c1");
        var peer = new RelayPeer(transport, new RelayOutputBudget(64 << 20));
        using var stop = new System.Threading.CancellationTokenSource();
        var client = new RelayClient(peer, peer, "json", "listener-O'Brien", new RelayIdentity("", [], stop));
        var filter = SubscriberFilter.Parse("startswith(userId, 'listener-') and (connectionId eq 'c1' or endswith(userId, 'other'))");
        await Assert.That(filter!(client)).IsTrue();
        await Assert.That(SubscriberFilter.Parse("not (userId eq 'listener-O''Brien')")!(client)).IsFalse();
        await Assert.That(SubscriberFilter.Parse("  connectionId\t eq  'c1'  ")!(client)).IsTrue();
        await Assert.That(SubscriberFilter.Parse("connectionId eq 'c1' # or userId ne null")).IsNull();
        await Assert.That(SubscriberFilter.Parse("unknown eq 'v'")).IsNull();
        await Assert.That(SubscriberFilter.Parse("userId ne 'x' trailing")).IsNull();
    }

    [Test]
    public async Task UserGrantExpiryPreservesIndependentConnectionMembership()
    {
        var users = new RelayAudienceIndex();
        var groups = new RelayAudienceIndex();
        var grants = new RelayUserGroups(users, groups);
        await using var transport = new DefaultConnectionContext("session");
        var peer = new RelayPeer(transport, new RelayOutputBudget(64 << 20));
        using var stop = new System.Threading.CancellationTokenSource();
        var client = new RelayClient(peer, peer, "json", "reader", new RelayIdentity("", [], stop));
        grants.Join("reader", "inherited", 5);
        grants.Join("reader", "both", 5);
        users.Add("reader", client);
        grants.Attach(client, "reader");
        client.Groups["both"] = 0;
        await Assert.That(groups.Contains("inherited")).IsTrue();
        grants.Expire(DateTimeOffset.UtcNow.AddSeconds(6));
        await Assert.That(groups.Contains("inherited")).IsFalse();
        await Assert.That(groups.Contains("both")).IsTrue();
    }

    [Test]
    public async Task ManagementKeysRejectConflictsAndExpire()
    {
        var hub = new RelayHub();
        var key = Guid.NewGuid();
        int Send(string fingerprint) => hub.SendManaged(null, "subscribers", null, [], [], default, key, fingerprint);
        await Assert.That(Send("one")).IsEqualTo(202);
        await Assert.That(Send("one")).IsEqualTo(202);
        await Assert.That(Send("two")).IsEqualTo(409);
        hub.Maintain(DateTimeOffset.UtcNow.AddMinutes(6));
        await Assert.That(Send("two")).IsEqualTo(202);
    }

    [Test]
    public async Task FullOutputQueueStopsAcceptingClientMessages()
    {
        var transport = new DefaultConnectionContext("test-client");
        var peer = new RelayPeer(transport, new RelayOutputBudget(64 << 20));
        var data = new byte[1024 * 1024];
        for (int i = 0; i < 5; i++) peer.Send(data);
        await Assert.That(peer.TryForward(new ConnectionDataMessage("id", new byte[1]))).IsFalse();
        await WaitForAbort(transport);
        await transport.DisposeAsync();
    }

    [Test]
    public async Task MaintenancePreservesLeasesAndRetryWindowsThenRetiresTheHub()
    {
        var directory = new RelayDirectory();
        var now = DateTimeOffset.UtcNow;
        using (var lease = directory.Acquire("hub"))
        {
            directory.Maintain(now);
            await Assert.That(directory.Find("hub") == lease.Hub).IsTrue();
            lease.Hub.SendManaged(null, null, null, [], [], default, Guid.NewGuid(), "message");
        }
        directory.Maintain(now.AddMinutes(1));
        await Assert.That(directory.Find("hub")).IsNotNull();
        directory.Maintain(now.AddMinutes(6));
        await Assert.That(directory.Find("hub")).IsNull();
    }

    [Test]
    public async Task RetryBudgetIsReleasedOnExpiryAndDisconnect()
    {
        var budget = new RelayResultBudget(1);
        var hub = new RelayHub(budget);
        await using var server = new DefaultConnectionContext("server");
        await using var transport = new DefaultConnectionContext("client");
        using var lifetime = new System.Threading.CancellationTokenSource();
        var output = new RelayOutputBudget(64 << 20);
        var peer = new RelayPeer(server, output, "api");
        hub.Register(peer);
        var client = hub.Attach(new RelayPeer(transport, output), "json", null,
            new OpenConnectionMessage("client", []), new RelayIdentity("", [], lifetime))!;
        async Task Invoke()
        {
            var http = new Microsoft.AspNetCore.Http.DefaultHttpContext();
            var pending = hub.InvokeManaged(http, "client", "cf:1", [], default, Guid.NewGuid(), "request");
            hub.CompleteManaged(client, "cf:1", new System.Buffers.ReadOnlySequence<byte>(new byte[] { 1 }), default);
            await pending;
            await Assert.That(budget.TryReserve()).IsFalse();
        }
        await Invoke();
        hub.Maintain(DateTimeOffset.UtcNow.AddMinutes(6));
        await Assert.That(client.RetryableResults.Count).IsEqualTo(0);
        await Invoke();
        hub.Detach(client);
        await Assert.That(budget.TryReserve()).IsTrue();
        hub.Remove(peer);
    }

    private static async Task WaitForAbort(DefaultConnectionContext transport)
    {
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var callback = transport.ConnectionClosed.Register(() => closed.TrySetResult());
        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }
}
