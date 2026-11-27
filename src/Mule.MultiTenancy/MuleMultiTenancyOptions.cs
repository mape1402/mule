namespace Mule.MultiTenancy;

public sealed class MuleMultiTenancyOptions
{
    public bool RequireTenant { get; set; } = true;

    public bool AllowExplicitTenantOverride { get; set; }

    public bool PropagateResource { get; set; } = true;
}
