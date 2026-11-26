namespace Mule.ControlPlane.Tests;

using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Mule.ControlPlane.Server;
using Mule.ControlPlane.Storage.EntityFrameworkCore;

public sealed class SqliteControlPlaneStoreTests
{
    [Fact]
    public async Task ActionProjectionAndDashboardQueriesUseProviderPortableTimestamps()
    {
        await using var database = await SqliteDatabase.CreateAsync();
        var identity = Identity();
        var actionId = Ulid.NewUlid();
        var previousMinute = DateTimeOffset.UtcNow.AddMinutes(-1);
        var now = new DateTimeOffset(
            previousMinute.Year,
            previousMinute.Month,
            previousMinute.Day,
            previousMinute.Hour,
            previousMinute.Minute,
            10,
            TimeSpan.Zero);

        await using (var scope = database.Provider.CreateAsyncScope())
        {
            var ingestion = scope.ServiceProvider.GetRequiredService<IControlPlaneIngestion>();
            await ingestion.IngestAsync(identity,
            [
                Event(identity, actionId, 1, ControlPlaneEventKind.ActionCreated, now),
                Event(identity, actionId, 2, ControlPlaneEventKind.ActionCompleted, now.AddSeconds(1))
            ]);
        }

        await using var queryScope = database.Provider.CreateAsyncScope();
        var queries = queryScope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>();
        var page = await queries.GetActionsAsync(new ControlPlaneActionQuery
        {
            ServiceId = identity.ServiceId,
            Environment = identity.Environment,
            Status = DurableActionStatus.Completed
        });
        var dashboard = await queries.GetDashboardAsync(identity.ServiceId, identity.Environment);

        var action = Assert.Single(page.Items);
        Assert.Equal(actionId, action.ActionId);
        Assert.Equal(now.ToUnixTimeMilliseconds(), action.CreatedOnUtc.ToUnixTimeMilliseconds());
        Assert.Equal(1, dashboard.Completed);
        Assert.Single(dashboard.Activity);
    }

    [Fact]
    public async Task CommandExpirationAndLeasingQueriesExecuteOnSqlite()
    {
        await using var database = await SqliteDatabase.CreateAsync(options => options.CommandLeaseDuration = TimeSpan.FromSeconds(2));
        var identity = Identity();
        var now = DateTimeOffset.UtcNow;
        var expired = Command(identity, now.AddMinutes(-2), now.AddMinutes(-1));
        var available = Command(identity, now.AddSeconds(-1), now.AddMinutes(1));

        await using (var scope = database.Provider.CreateAsyncScope())
        {
            var commands = scope.ServiceProvider.GetRequiredService<IControlPlaneCommandService>();
            await commands.ScheduleAsync(expired);
            await commands.ScheduleAsync(available);
        }

        await using (var scope = database.Provider.CreateAsyncScope())
        {
            var store = scope.ServiceProvider.GetRequiredService<IControlPlaneServerStore>();
            var claimed = Assert.Single(await store.ClaimCommandsAsync(identity, 10, now));
            Assert.Equal(available.CommandId, claimed.CommandId);
            Assert.NotEqual(Ulid.Empty, claimed.DispatchToken);
            var persisted = await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Commands
                .AsNoTracking()
                .SingleAsync(x => x.CommandId == available.CommandId);
            Assert.Equal(now.AddSeconds(2).ToUnixTimeMilliseconds(), persisted.LeaseExpiresOnUtc?.ToUnixTimeMilliseconds());
        }

        await using var queryScope = database.Provider.CreateAsyncScope();
        var records = await queryScope.ServiceProvider.GetRequiredService<IControlPlaneQueryService>().GetCommandsAsync();
        Assert.Equal(ControlPlaneCommandStatus.Expired, records.Single(x => x.CommandId == expired.CommandId).Status);
        Assert.Equal(ControlPlaneCommandStatus.Dispatched, records.Single(x => x.CommandId == available.CommandId).Status);
    }

    private static ControlPlaneAgentIdentity Identity() => new()
    {
        ServiceId = ServiceId.From("billing"),
        InstanceId = InstanceId.From("billing-1"),
        Environment = EnvironmentId.From("integration"),
        ApplicationVersion = "3.0.0"
    };

    private static ControlPlaneEventEnvelope Event(
        ControlPlaneAgentIdentity identity,
        Ulid actionId,
        long sequence,
        ControlPlaneEventKind kind,
        DateTimeOffset occurredOnUtc) => new()
        {
            EventId = Ulid.NewUlid(),
            Agent = identity,
            Sequence = sequence,
            Kind = kind,
            PayloadType = ContractType.From($"mule.{kind.ToString().ToLowerInvariant()}.v1"),
            OccurredOnUtc = occurredOnUtc,
            ActionId = actionId,
            ActionKey = ActionKey.From("billing.capture"),
            Lane = "payments"
        };

    private static ControlPlaneCommandEnvelope Command(
        ControlPlaneAgentIdentity identity,
        DateTimeOffset createdOnUtc,
        DateTimeOffset expiresOnUtc) => new()
        {
            CommandId = Ulid.NewUlid(),
            Kind = ControlPlaneCommandKind.CancelAction,
            ServiceId = identity.ServiceId,
            Environment = identity.Environment,
            PayloadType = ContractType.From("mule.cancel-action.v1"),
            CreatedOnUtc = createdOnUtc,
            ExpiresOnUtc = expiresOnUtc
        };

    private sealed class SqliteDatabase : IAsyncDisposable
    {
        private readonly SqliteConnection _connection;

        private SqliteDatabase(SqliteConnection connection, ServiceProvider provider)
        {
            _connection = connection;
            Provider = provider;
        }

        public ServiceProvider Provider { get; }

        public static async Task<SqliteDatabase> CreateAsync(Action<MuleControlPlaneServerOptions> configure = null)
        {
            var connection = new SqliteConnection("Data Source=:memory:");
            await connection.OpenAsync();
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddMuleControlPlane(controlPlane =>
            {
                if (configure != null) controlPlane.Configure(configure);
                controlPlane.UseEntityFrameworkCore(options => options.UseSqlite(connection));
            });
            var provider = services.BuildServiceProvider();
            await using var scope = provider.CreateAsyncScope();
            await scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>().Database.EnsureCreatedAsync();
            return new SqliteDatabase(connection, provider);
        }

        public async ValueTask DisposeAsync()
        {
            await Provider.DisposeAsync();
            await _connection.DisposeAsync();
        }
    }
}
