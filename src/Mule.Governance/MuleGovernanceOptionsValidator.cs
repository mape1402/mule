namespace Mule.Governance;

using Microsoft.Extensions.Options;

internal sealed class MuleGovernanceOptionsValidator : IValidateOptions<MuleGovernanceOptions>
{
    public ValidateOptionsResult Validate(string name, MuleGovernanceOptions options)
    {
        if (options == null)
            return ValidateOptionsResult.Fail("Governance options are required.");

        foreach (var (key, policy) in options.All())
        {
            var error = ValidatePolicy(key, policy);
            if (error != null)
                return ValidateOptionsResult.Fail(error);
        }

        return ValidateOptionsResult.Success;
    }

    private static string ValidatePolicy(string key, MuleGovernancePolicy policy)
    {
        if (policy.MaxConcurrency < 0) return $"Governance policy '{key}' MaxConcurrency cannot be negative.";
        if (policy.MinimumConcurrency <= 0) return $"Governance policy '{key}' MinimumConcurrency must be positive.";
        if (policy.InitialConcurrency < policy.MinimumConcurrency) return $"Governance policy '{key}' InitialConcurrency cannot be lower than MinimumConcurrency.";
        if (policy.MaximumConcurrency < policy.InitialConcurrency) return $"Governance policy '{key}' MaximumConcurrency cannot be lower than InitialConcurrency.";
        if (policy.IncreaseEverySuccesses <= 0) return $"Governance policy '{key}' IncreaseEverySuccesses must be positive.";
        if (policy.RequestsPerSecond < 0) return $"Governance policy '{key}' RequestsPerSecond cannot be negative.";
        if (policy.BurstCapacity <= 0) return $"Governance policy '{key}' BurstCapacity must be positive.";
        if (policy.CircuitFailureThreshold < 0) return $"Governance policy '{key}' CircuitFailureThreshold cannot be negative.";
        if (policy.CircuitBreakDuration <= TimeSpan.Zero) return $"Governance policy '{key}' CircuitBreakDuration must be positive.";
        if (policy.CapacityRetryDelay <= TimeSpan.Zero) return $"Governance policy '{key}' CapacityRetryDelay must be positive.";
        return null;
    }
}
