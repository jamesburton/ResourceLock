namespace ResourceLock.Tests.Federation;

using System;
using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
using System.Threading;
using System.Threading.Tasks;
using ResourceLock.Coordinator.Federation;
using ResourceLock.Core.Engine;
using ResourceLock.Core.Ipc;
using ResourceLock.Core.Models;
using Xunit;

/// <summary>
/// Regression tests for the federated-lock exclusion bug: the remote engine liveness-checked the ORIGIN
/// machine's OwnerPid in its own PID namespace, saw it as dead, and evicted the lock on the next acquire.
/// </summary>
public class FederatedExclusionTests
{
    // A PID that cannot exist on any machine (Windows/Linux PIDs stay well below this).
    private const int ForeignPid = 2_000_000_000;

    private sealed class BridgeHandler(ILockEngine engine) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage req, CancellationToken ct)
        {
            if (req.RequestUri!.AbsolutePath == "/api/locks/acquire")
            {
                var lr = await req.Content!.ReadFromJsonAsync<LockRequest>(IpcFrameCodec.DefaultJsonOptions, ct);
                var result = await engine.AcquireAsync(lr!, ct);
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = JsonContent.Create(result, options: IpcFrameCodec.DefaultJsonOptions) };
            }
            if (req.RequestUri.AbsolutePath == "/api/locks")
            {
                var list = await engine.ListLocksAsync(ct);
                return new HttpResponseMessage(HttpStatusCode.OK) { Content = JsonContent.Create(list, options: IpcFrameCodec.DefaultJsonOptions) };
            }
            return new HttpResponseMessage(HttpStatusCode.NotFound);
        }
    }

    [Fact]
    public async Task TwoSessions_ForwardedToSameRemoteResource_SecondIsExcluded()
    {
        // Real PID liveness check, exactly as the production coordinator uses.
        using var remoteEngine = new InMemoryLockEngine();
        using var http = new HttpClient(new BridgeHandler(remoteEngine));
        using var client = new RemoteCoordinatorClient(http);

        var first = await client.ForwardAcquireAsync("framework", new LockRequest("framework:TESTLOCK", "sess-A", ForeignPid), default);
        var second = await client.ForwardAcquireAsync("framework", new LockRequest("framework:TESTLOCK", "sess-B", ForeignPid + 1), default);

        Assert.True(first.Success);
        Assert.False(second.Success);
        Assert.Equal("sess-A", second.CurrentHolder?.SessionId);

        var held = await remoteEngine.ListLocksAsync();
        Assert.Single(held);
        Assert.NotNull(held[0].OriginHost);
    }

    [Fact]
    public async Task ForwardAcquire_CaseVariantResourceNames_AreTheSameLock()
    {
        using var remoteEngine = new InMemoryLockEngine();
        using var http = new HttpClient(new BridgeHandler(remoteEngine));
        using var client = new RemoteCoordinatorClient(http);

        var a = await client.ForwardAcquireAsync("framework", new LockRequest("framework:GPU", "sess-A", ForeignPid), default);
        var b = await client.ForwardAcquireAsync("framework", new LockRequest("framework:gpu", "sess-B", ForeignPid + 1), default);

        Assert.True(a.Success);
        Assert.False(b.Success);
    }

    [Fact]
    public async Task FederatedWaiter_QueuesBehindForeignHolder_AndIsPromotedOnRelease()
    {
        using var engine = new InMemoryLockEngine();
        var holder = await engine.AcquireAsync(new LockRequest("r", "A", ForeignPid, OriginHost: "strix"));
        var waiting = engine.AcquireAsync(new LockRequest("r", "B", ForeignPid + 1, WaitSeconds: 30, OriginHost: "strix")).AsTask();

        await Task.Delay(100);
        Assert.False(waiting.IsCompleted);

        await engine.ReleaseAsync("r", "A");
        var promoted = await waiting.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(holder.Success);
        Assert.True(promoted.Success);
        Assert.Equal("B", promoted.SessionId);
    }

    [Fact]
    public async Task LocalLock_WithDeadPid_IsStillEvicted()
    {
        using var engine = new InMemoryLockEngine();
        Assert.True((await engine.AcquireAsync(new LockRequest("r", "A", ForeignPid))).Success);
        Assert.True((await engine.AcquireAsync(new LockRequest("r", "B", Environment.ProcessId))).Success);
    }

    [Fact]
    public async Task FederatedLock_WithoutTimeout_GetsBoundedLease()
    {
        using var engine = new InMemoryLockEngine(remoteDefaultLeaseSeconds: 600);
        var r = await engine.AcquireAsync(new LockRequest("r", "A", ForeignPid, OriginHost: "strix"));
        Assert.NotNull(r.ExpiresAt);
    }

    [Fact]
    public async Task ForwardList_UnreachableHost_ThrowsInsteadOfReturningEmpty()
    {
        using var http = new HttpClient(new ThrowingHandler());
        using var client = new RemoteCoordinatorClient(http);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await client.ForwardListAsync("framework"));
    }

    [Fact]
    public async Task ForwardAcquire_UnreachableHost_FailsLoudlyWithoutLocalFallback()
    {
        using var http = new HttpClient(new ThrowingHandler());
        using var client = new RemoteCoordinatorClient(http);
        var r = await client.ForwardAcquireAsync("framework", new LockRequest("framework:GPU", "A", 1), default);
        Assert.False(r.Success);
        Assert.Contains("Failed to contact remote coordinator", r.Message);
    }

    private sealed class ThrowingHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
            => throw new HttpRequestException("connection refused");
    }
}
