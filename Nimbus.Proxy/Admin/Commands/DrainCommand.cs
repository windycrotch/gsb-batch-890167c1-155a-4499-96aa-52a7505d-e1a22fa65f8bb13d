namespace Nimbus.Proxy;

internal sealed class DrainCommand : IAdminCommand
{
    public string Name => "drain";
    public string Permission => "nimbus.command.drain";
    public string Summary => "stop routing new sessions to a backend";
    public string Usage => "drain <serverId>";

    public async Task<object> ExecuteAsync(AdminContext ctx)
    {
        if (!ctx.Request.TryString("serverId", out var serverId))
            return AdminCommandError.Missing(this, "serverId");

        // The local router set is the warm routing authority for this proxy and is persisted
        // by PersistentDrainStore, so it is updated first and is what restart recovery reads.
        bool added = ctx.Proxy.Router.Drain(serverId);

        // Propagate to the registry's drain set: the mint gate there refuses new tickets for
        // the backend, and other proxies learn the cordon through /api/servers. Best-effort:
        // a registry that is unreachable must not undo the local cordon, which is already in
        // force for every session this proxy routes.
        bool registrySynced = await PropagateAsync(ctx, serverId, drained: true).ConfigureAwait(false);

        return new { ok = true, serverId, added, registrySynced };
    }

    internal static async Task<bool> PropagateAsync(AdminContext ctx, string serverId, bool drained)
    {
        if (ctx.Proxy.Registry is null) return true; // registry disabled: the local set is the only authority
        try
        {
            return await ctx.Proxy.Registry.SetDrainedAsync(serverId, drained, ctx.StopToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Log.Warn($"drain: registry propagation of '{serverId}'={(drained ? "drained" : "undrained")} failed: {ex.Message}");
            return false;
        }
    }
}

internal sealed class UndrainCommand : IAdminCommand
{
    public string Name => "undrain";
    public IReadOnlyList<string> Aliases => new[] { "resume" };
    public string Permission => "nimbus.command.undrain";
    public string Summary => "resume routing new sessions to a backend";
    public string Usage => "undrain <serverId>";

    public async Task<object> ExecuteAsync(AdminContext ctx)
    {
        if (!ctx.Request.TryString("serverId", out var serverId))
            return AdminCommandError.Missing(this, "serverId");
        bool removed = ctx.Proxy.Router.Undrain(serverId);
        bool registrySynced = await DrainCommand.PropagateAsync(ctx, serverId, drained: false).ConfigureAwait(false);
        return new { ok = true, serverId, removed, registrySynced };
    }
}
