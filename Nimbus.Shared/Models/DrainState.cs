namespace Nimbus.Shared.Models;

// Admin/proxy -> registry cordon update. Drained=true adds the backend to the drain set
// (stop new landings); false removes it (resume).
public sealed class DrainServerRequest
{
    public string ServerId { get; set; } = "";
    public bool Drained { get; set; }
}

public sealed class DrainServerResponse
{
    public bool Ok { get; set; }
    public string ServerId { get; set; } = "";
    public bool Drained { get; set; }
    public bool Changed { get; set; }
    public string? Error { get; set; }
}

public sealed class DrainListResponse
{
    public bool Ok { get; set; }
    public List<string> Drained { get; set; } = new();
}
