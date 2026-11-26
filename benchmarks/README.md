# Mule Benchmarks

## CrowCast End-to-End Load Test

`Mule.CrowCast.LoadTests` compares the complete durable workflow using two Mule replicas and shared SQL Server storage:

```powershell
$env:MULE_SQLSERVER_CONNECTION_STRING = "<SQL Server connection string>"

dotnet run --project benchmarks/Mule.CrowCast.LoadTests/Mule.CrowCast.LoadTests.csproj `
  -c Release -f net10.0 -- `
  --actions 10000 `
  --iterations 3 `
  --handler-delay-ms 5 `
  --polling-ms 1000 `
  --idle-ms 3000
```

The harness alternates scenario order, creates an isolated database for every run, waits for durable `Completed` state, counts SQL commands with an EF Core interceptor, and reports medians. `First remote` is measured from the beginning of batch enqueue until replica B completes its first action.

Local run on .NET 10.0.15 and SQL Server 17.0.1155.3. Two replicas, 10,000 actions, 5 ms handler duration, polling every second, three iterations. Results are environment-specific.

| Scenario | Total | Enqueue | Throughput | First remote | Idle SQL | Run SQL | B completed | Duplicates |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Healthy scheduled | 17,522.8 ms | 8,803.1 ms | 570.7/s | n/a | 0 | 40,261 | 0 | 0 |
| Healthy + CrowCast | 17,799.1 ms | 8,302.6 ms | 561.8/s | n/a | 0 | 40,261 | 0 | 0 |
| Recovery polling | 50,360.6 ms | 6,100.5 ms | 198.6/s | 3,046.8 ms | 10 | 106,986 | 8,966 | 0 |
| Recovery CrowCast | 21,063.4 ms | 10,713.1 ms | 474.8/s | 282.3 ms | 0 | 44,780 | 9,991 | 0 |

In this run, enabling CrowCast changed healthy-path duration by 1.6% and added no SQL commands. Under saturation, reactive recovery delivered 2.39x throughput, reduced total duration by 58.2%, reduced time to first remote completion by 90.7%, and issued 58.1% fewer SQL commands than one-second polling. No duplicate handler completions were observed.

These results validate the behavior and relative cost for this workload; they are not a universal throughput guarantee. Run the harness against the target network, database, action duration, and replica count before selecting production limits.

## Routing Implementation Microbenchmark

Run the CrowCast routing benchmark on .NET 10:

```powershell
dotnet run --project benchmarks/Mule.Benchmarks/Mule.Benchmarks.csproj -c Release -f net10.0 -- --filter "*CrowCastRouting*"
```

`CrowCastRoutingBenchmarks` measures the local rendezvous-hash routing used only when Mule emits a reactive recovery signal. It does not include transport, network, or storage latency.

### Selector Optimization

Local short run on .NET 10.0.15, BenchmarkDotNet 0.14.0, Windows 11. Results are environment-specific.

This table compares the initial selector implementation created on the CrowCast feature branch against its final allocation-free implementation. It does not compare Mule releases or measure end-to-end recovery.

| Replicas | Initial prototype | Initial allocation | Final selector | Final allocation | Speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 1,178 ns | 1.48 KB | 98 ns | 0 B | 12.0x |
| 8 | 3,916 ns | 4.62 KB | 643 ns | 0 B | 6.1x |
| 32 | 15,628 ns | 17.18 KB | 3,100 ns | 0 B | 5.0x |

The optimized implementation performs a single O(n) pass and hashes the ULID plus the node identity directly, avoiding LINQ sorting and per-candidate strings.
