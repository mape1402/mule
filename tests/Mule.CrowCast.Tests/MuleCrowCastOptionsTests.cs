namespace Mule.CrowCast.Tests;

using Microsoft.Extensions.Options;

public sealed class MuleCrowCastOptionsTests
{
    private readonly MuleCrowCastOptionsValidator _validator = new();

    [Fact]
    public void Defaults_Should_Be_Valid_And_Reconciliation_Disabled()
    {
        var options = new MuleCrowCastOptions();

        Assert.Equal("default", options.StorageNamespace);
        Assert.Equal(8_192, options.BufferCapacity);
        Assert.Equal(512, options.BatchSize);
        Assert.Equal(TimeSpan.FromMilliseconds(10), options.BatchWindow);
        Assert.Equal(Timeout.InfiniteTimeSpan, options.ReconciliationInterval);
        Assert.True(options.NotifyOnQueueOverflow);
        Assert.True(options.NotifyOnRetry);
        Assert.True(options.NotifyOnDeferral);
        Assert.True(_validator.Validate(null, options).Succeeded);
    }

    [Theory]
    [MemberData(nameof(InvalidOptions))]
    public void Validator_Should_Reject_Invalid_Options(MuleCrowCastOptions options, string failure)
    {
        var result = _validator.Validate("test", options);

        Assert.True(result.Failed);
        Assert.Contains(failure, result.FailureMessage);
    }

    public static TheoryData<MuleCrowCastOptions, string> InvalidOptions() => new()
    {
        { null, "required" },
        { new() { StorageNamespace = " " }, "StorageNamespace" },
        { new() { BufferCapacity = 0 }, "BufferCapacity" },
        { new() { BatchSize = 0 }, "BatchSize" },
        { new() { BatchWindow = TimeSpan.FromTicks(-1) }, "BatchWindow" },
        { new() { ReconciliationInterval = TimeSpan.FromSeconds(-2) }, "ReconciliationInterval" }
    };
}
