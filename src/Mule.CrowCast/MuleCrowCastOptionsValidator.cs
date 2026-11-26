namespace Mule.CrowCast;

using Microsoft.Extensions.Options;

internal sealed class MuleCrowCastOptionsValidator : IValidateOptions<MuleCrowCastOptions>
{
    public ValidateOptionsResult Validate(string name, MuleCrowCastOptions options)
    {
        if (options == null)
            return ValidateOptionsResult.Fail("Mule CrowCast options are required.");
        if (string.IsNullOrWhiteSpace(options.StorageNamespace))
            return ValidateOptionsResult.Fail("StorageNamespace is required.");
        if (options.BufferCapacity <= 0)
            return ValidateOptionsResult.Fail("BufferCapacity must be greater than zero.");
        if (options.BatchSize <= 0)
            return ValidateOptionsResult.Fail("BatchSize must be greater than zero.");
        if (options.BatchWindow < TimeSpan.Zero)
            return ValidateOptionsResult.Fail("BatchWindow cannot be negative.");
        if (options.ReconciliationInterval < TimeSpan.Zero &&
            options.ReconciliationInterval != Timeout.InfiniteTimeSpan)
            return ValidateOptionsResult.Fail("ReconciliationInterval must be positive or infinite.");

        return ValidateOptionsResult.Success;
    }
}
