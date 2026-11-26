# Mule Benchmarks

Run the CrowCast routing benchmark on .NET 10:

```powershell
dotnet run --project benchmarks/Mule.Benchmarks/Mule.Benchmarks.csproj -c Release -f net10.0 -- --filter "*CrowCastRouting*"
```

`CrowCastRoutingBenchmarks` measures the local rendezvous-hash routing used only when Mule emits a reactive recovery signal. It does not include transport, network, or storage latency.

## CrowCast Routing Optimization

Local short run on .NET 10.0.15, BenchmarkDotNet 0.14.0, Windows 11. Results are environment-specific.

| Replicas | Before | Before allocation | After | After allocation | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 1,178 ns | 1.48 KB | 98 ns | 0 B | 12.0x |
| 8 | 3,916 ns | 4.62 KB | 643 ns | 0 B | 6.1x |
| 32 | 15,628 ns | 17.18 KB | 3,100 ns | 0 B | 5.0x |

The optimized implementation performs a single O(n) pass and hashes the ULID plus the node identity directly, avoiding LINQ sorting and per-candidate strings.
