namespace Mule.ControlPlane.Server;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Mule.ControlPlane.Storage.EntityFrameworkCore;

public static class ControlPlaneEntityFrameworkRegistrationExtensions
{
    public static IControlPlaneRegistrationBuilder UseEntityFrameworkCore(
        this IControlPlaneRegistrationBuilder builder,
        Action<DbContextOptionsBuilder> configureDb,
        Action<ControlPlaneEntityFrameworkOptions> configureModel = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configureDb);
        builder.Services.AddSingleton(configureModel ?? (_ => { }));
        builder.Services.AddDbContext<ControlPlaneDbContext>((provider, options) => configureDb(options));
        builder.Services.TryAddScoped<EntityFrameworkControlPlaneStore>();
        builder.Services.TryAddScoped<IControlPlaneServerStore>(provider => provider.GetRequiredService<EntityFrameworkControlPlaneStore>());
        builder.Services.TryAddScoped<IControlPlaneQueryService>(provider => provider.GetRequiredService<EntityFrameworkControlPlaneStore>());
        return builder;
    }
}
