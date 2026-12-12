using Nimbus.Registry.Services;
using Nimbus.Shared.Models;
using Xunit;

namespace Nimbus.Proxy.Tests;

/// <summary>
/// Embedded mode is the default in nimbus.proxy.toml, and the variant with no HTTP listener
/// builds its stores by hand instead of getting them from a container. That is the path most
/// deployments run, so it is the one where a ban list that dies with the process (#79) would
/// hurt most, and the one where forgetting to wire the state file would go unnoticed.
/// </summary>
public sealed class EmbeddedRegistryStateTests : IDisposable
{
    private readonly string dir = Path.Combine(Path.GetTempPath(), "nimbus-embedded-state-" + Guid.NewGuid().ToString("N"));
    private readonly string relativeDir = "nimbus-embedded-state-" + Guid.NewGuid().ToString("N");

    public void Dispose()
    {
        try { Directory.Delete(dir, recursive: true); } catch { /* never created */ }
        try { Directory.Delete(Path.Combine(AppContext.BaseDirectory, relativeDir), recursive: true); } catch { /* never created */ }
    }

    // No listener: the proxy still keeps its in-process registry, and the config that reaches
    // ProxyRegistryHost is the one an operator wrote.
    private ProxyConfig Config() => new()
    {
        Registry = new RegistryConfig
        {
            Mode = "embedded",
            EmbeddedBind = "",
            ProxyId = "embedded-proxy",
            EmbeddedStateDir = dir,
        },
    };

    [Fact]
    public async Task ABanSurvivesTheProxyItWasAddedOn()
    {
        await using (var host = ProxyRegistryHost.Build(Config(), CancellationToken.None))
        {
            await host.Client!.AddBanAsync(new BanRequest
            {
                PlayerUid = "uid-1",
                PlayerName = "griefer",
                Reason = "griefing",
                BannedBy = "admin",
            }, CancellationToken.None);
        }

        await using var restarted = ProxyRegistryHost.Build(Config(), CancellationToken.None);

        var ban = Assert.Single((await restarted.Client!.GetBansAsync(CancellationToken.None))!);
        Assert.Equal("uid-1", ban.PlayerUid);
        Assert.Equal("griefing", ban.Reason);
    }

    [Fact]
    public async Task AWhitelistEntrySurvivesTheProxyItWasAddedOn()
    {
        await using (var host = ProxyRegistryHost.Build(Config(), CancellationToken.None))
        {
            await host.Client!.AddWhitelistAsync(
                new WhitelistRequest { PlayerUid = "uid-2", ServerId = "staff" }, CancellationToken.None);
        }

        await using var restarted = ProxyRegistryHost.Build(Config(), CancellationToken.None);

        // A closed network that forgets its whitelist on restart locks out everyone rather than
        // letting one person in, so this is the more expensive of the two failures.
        var entry = Assert.Single((await restarted.Client!.GetWhitelistAsync(CancellationToken.None))!);
        Assert.Equal("staff", entry.ServerId);
    }

    [Fact]
    public async Task AnUnbanSurvivesTooRatherThanComingBackOnTheNextBoot()
    {
        await using (var host = ProxyRegistryHost.Build(Config(), CancellationToken.None))
        {
            await host.Client!.AddBanAsync(new BanRequest { PlayerUid = "uid-1" }, CancellationToken.None);
            Assert.True(await host.Client.LiftBanAsync("uid-1", null, CancellationToken.None));
        }

        await using var restarted = ProxyRegistryHost.Build(Config(), CancellationToken.None);

        Assert.Empty((await restarted.Client!.GetBansAsync(CancellationToken.None))!);
    }

    [Fact]
    public async Task TheStateFilesLandWhereTheConfigSaid()
    {
        // Nothing is written at boot: the files appear on the first change.
        await using (ProxyRegistryHost.Build(Config(), CancellationToken.None))
            Assert.False(File.Exists(Path.Combine(dir, RegistryStateFiles.BansFileName)));

        await using var host = ProxyRegistryHost.Build(Config(), CancellationToken.None);
        await host.Client!.AddBanAsync(new BanRequest { PlayerUid = "uid-1" }, CancellationToken.None);

        Assert.True(File.Exists(Path.Combine(dir, RegistryStateFiles.BansFileName)));
    }

    [Fact]
    public async Task ARelativeStateDirectoryHangsOffTheExecutable()
    {
        var cfg = Config();
        cfg.Registry.EmbeddedStateDir = relativeDir;

        await using var host = ProxyRegistryHost.Build(cfg, CancellationToken.None);
        await host.Client!.AddBanAsync(new BanRequest { PlayerUid = "uid-1" }, CancellationToken.None);

        // Same rule as the drain flags: a proxy started by a service manager from some other
        // working directory still finds yesterday's bans.
        Assert.True(File.Exists(Path.Combine(AppContext.BaseDirectory, relativeDir, RegistryStateFiles.BansFileName)));
    }

    [Fact]
    public async Task AnUnexpiredTicketAndTheDrainSet_SurviveARestart_AndDedupStillHolds()
    {
        const string uid = "uid-recover";
        string ticketId;

        await using (var host = ProxyRegistryHost.Build(Config(), CancellationToken.None))
        {
            Assert.NotNull(host.Stores);
            host.Stores!.Backends.Upsert(new BackendHeartbeat
            {
                ServerId = "creative",
                DisplayName = "creative",
                PublicHost = "127.0.0.1",
                PublicPort = 42420,
                MaxPlayers = 32,
            });

            var first = await host.Client!.MintReservationAsync(uid, "alice", "creative", "evacuation", CancellationToken.None);
            Assert.NotNull(first);
            ticketId = first!.Id;

            // Dedup before the restart: the repeat request is the same ticket.
            var repeat = await host.Client.MintReservationAsync(uid, "alice", "creative", "evacuation", CancellationToken.None);
            Assert.Equal(ticketId, repeat!.Id);

            Assert.True(await host.Client.SetDrainedAsync("creative", true, CancellationToken.None));

            Assert.True(File.Exists(Path.Combine(dir, RegistryStateFiles.ReservationsFileName)));
            Assert.True(File.Exists(Path.Combine(dir, RegistryStateFiles.DrainsFileName)));
        }

        // Simulate the proxy coming back up: a fresh embedded host over the same state dir.
        await using var restarted = ProxyRegistryHost.Build(Config(), CancellationToken.None);
        Assert.NotNull(restarted.Stores);

        // The cordon set is restored at the registry authority...
        Assert.True(restarted.Stores!.Drains.IsDrained("creative"));
        // ...and the unexpired ticket is restored as the single live ticket for its key.
        var restored = Assert.Single(restarted.Stores.Reservations.Active());
        Assert.Equal(ticketId, restored.Id);

        // While still drained a repeat mint is refused rather than returning the ticket, because
        // drain is an admission rule.
        Assert.Null(await restarted.Client!.MintReservationAsync(uid, "alice", "creative", "evacuation", CancellationToken.None));

        // Operations repair the backend (undrain + re-heartbeat; backends themselves are
        // rediscovered by heartbeat and are not state). The repeat request then dedups onto the
        // RESTORED ticket instead of minting a new one.
        Assert.True(await restarted.Client.SetDrainedAsync("creative", false, CancellationToken.None));
        restarted.Stores.Backends.Upsert(new BackendHeartbeat
        {
            ServerId = "creative",
            DisplayName = "creative",
            PublicHost = "127.0.0.1",
            PublicPort = 42420,
            MaxPlayers = 32,
        });

        var afterRestart = await restarted.Client.MintReservationAsync(uid, "alice", "creative", "evacuation", CancellationToken.None);
        Assert.Equal(ticketId, afterRestart!.Id);

        // The restored ticket is still consumable by the target landing path.
        var consumed = restarted.Stores.Reservations.ConsumeByUid(uid, "creative");
        Assert.NotNull(consumed);
        Assert.Equal(ticketId, consumed!.Id);
    }
}
