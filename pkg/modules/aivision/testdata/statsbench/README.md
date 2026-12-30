# Trace statistics publication benchmark

This fixture compares the original per-trace statistics loop with batched
replacement inside the same publication transaction. It runs synthetic first
writes and updates on OceanBase. The only benchmark-specific code in the Go
binary comes from a temporary test overlay. Production has no benchmark flag.

## Original measurements

The original store experiment used baseline `a255a83` and the optimization
recorded in `42cd903`. The HTTP experiment used the loop from `5a131e87`
and the same optimization with the HTTP fixture from `ace22d43`. These are
historical experiment identifiers. The public PR commit `5a131e87` contains
the same original loop and statistics method as the initial baseline.

Each row below shows the median of five measured runs per path for 50 traces
in two 25-trace commits on OceanBase CE 4.4.2.0. The warmup is excluded.

| Measurement | Phase | Original (ms) | Batched (ms) | Speedup |
| --- | --- | ---: | ---: | ---: |
| Store method | First | 12,823.0 | 1,840.8 | 6.97x |
| Store method | Update | 12,356.0 | 1,939.2 | 6.37x |
| Loopback HTTP | First | 17,636.9 | 2,020.1 | 8.73x |
| Loopback HTTP | Update | 17,756.0 | 2,124.6 | 8.36x |

For 50 traces, statistics statements fell from 200 to 8 and total logical
publication statements from 210 to 18. Each run compared 48 pairs, including
warmups, across sizes 1, 10, 25 and 50. Both paths produced identical receipts
and ordered source, projection, trace statistics and call statistics rows.
One trace uses the single-row path. Its original HTTP first-write maximum
was 974.0 ms against 998.1 ms for the candidate.

The store timer covers validation through commit. The HTTP timer also covers
JSON encoding, loopback transport, handler work and response decoding. The
fixture injects organization claims and excludes authentication, source
collection, projection generation and external API hops. The store run used
interpolation while the HTTP run used prepared statements. Compare paths
within a run. These serial samples do not measure production throughput or
predict tail latency under load. With five samples, nearest-rank p95 is the
maximum.

## Rerun after integrating the pending-only guard

The rerun used the original statistics loop from `5a131e87` with both paths
sharing the integrated source lock and dirty checks from the updated branch.
The same server version, fixture sizes, warmup, order and five measured
pairs per size were used. All 48 paired comparisons passed in each mode.
For 50 traces the statement counts remained 200 to 8 for statistics and
210 to 18 for total publication.

| Measurement | Phase | Original (ms) | Batched (ms) | Speedup |
| --- | --- | ---: | ---: | ---: |
| Store method | First | 9,332.7 | 1,446.5 | 6.45x |
| Store method | Update | 9,609.4 | 1,542.3 | 6.23x |
| Loopback HTTP | First | 18,589.2 | 2,426.5 | 7.66x |
| Loopback HTTP | Update | 18,703.9 | 2,577.4 | 7.26x |

The one-trace HTTP update medians were 1,026.2 ms and 1,030.1 ms. The
single-row path still uses four statistics statements. See the integrated
[store samples](integrated-store-samples.txt) and
[HTTP samples](integrated-http-samples.txt) for all sizes and outliers.

## Reproduce

Use Go 1.25.7 and a checkout containing the original PR commit. Run from
`pkg/modules/aivision`. The builder extracts the original statistics method
and loop from that commit. All other code, including source locking, revision
checks, pending-only guards and commit boundaries, comes from the current
checkout. The harness uses one measured connection, alternates path order,
resets derived tables between paths and replaces the generation ID on update.
Each synthetic trace contains a generation and a tool.

Build once and select an **empty disposable** OceanBase database with a
unique `stats_ff7807_` prefix and `utf8mb4_bin` collation for each mode.
Provide the DSN privately via `SIGNOZ_TEST_OCEANBASE_DSN`. The fixture
deletes data from its own tables. Drop each database after use and check
that its exact name is absent from `information_schema.SCHEMATA`. Use an
exclusive test window and leave shared database settings unchanged.

```sh
export GOTOOLCHAIN=go1.25.7 GOMAXPROCS=2
unset SIGNOZ_AIVISION_PUBLISH_CHUNK_SIZE SIGNOZ_AIVISION_PROJECTION_SEMANTICS
work=$(mktemp -d)
python3 testdata/statsbench/build.py 5a131e874dd670107bc303d1b26bd00ce3f58a9d "$work/bench"
```

For the store measurement, use `interpolateParams=true` and a fresh database.

```sh
STATS_BENCH_HTTP=0 "$work/bench" -test.v -test.run='^TestCompareStatistics$' -test.timeout=65m > "$work/store"
python3 testdata/statsbench/summary.py < "$work/store"
```

For HTTP, switch to a new database and set the DSN options
`interpolateParams=false`, `maxAllowedPacket=4194304`, `compress=true`,
`ob_query_timeout=600000000`, `ob_trx_timeout=1800000000` and
`ob_trx_idle_timeout=1800000000`. These apply only to test connections.

```sh
STATS_BENCH_HTTP=1 "$work/bench" -test.v -test.run='^TestCompareStatistics$' -test.timeout=65m > "$work/http"
python3 testdata/statsbench/summary.py < "$work/http"
```

The historical [store samples](samples.txt) and [HTTP samples](http-samples.txt)
use the same summary script. Each SAMPLE records trace count, phase (0 first,
1 update), round (-1 warmup), original-loop flag, total and statistics-stage
milliseconds, logical SQL count and statistics write count. Statement counts
exclude transaction control, driver internals, fixture setup and comparisons.
