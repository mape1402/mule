namespace Mule.Scheduling;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.InMemory;
using Mule.Scheduling.Testing;

public static class MuleSchedulingTestingRegistrationExtensions
{
    public static IMuleSchedulingBuilder UseTesting(
        this IMuleSchedulingBuilder builder,
        DateTimeOffset? utcNow = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var time = new MuleSchedulingManualTimeProvider(utcNow ?? DateTimeOffset.UtcNow);
        builder.Services.UseInMemoryMule();
        builder.Services.Replace(ServiceDescriptor.Singleton(time));
        builder.Services.Replace(ServiceDescriptor.Singleton<TimeProvider>(time));
        builder.Services.TryAddSingleton<IMuleSchedulingTestHarness, MuleSchedulingTestHarness>();
        return builder;
    }
}
