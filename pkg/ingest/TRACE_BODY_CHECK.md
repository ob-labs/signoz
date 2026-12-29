# Offline Trace body comparison

Use `trace-body-check` only with an isolated, idle, synthetic database that already has the W1 tables, raw spans and deletion metadata. The command has no application endpoint. It needs SELECT on those tables and permission to create, use and drop its own scratch table. Keep the DSN in `SIGNOZ_TEST_OCEANBASE_DSN` outside the repository. Never use a production DSN or live user data.

## Run from the SigNoz root

```sh
go test -count=1 ./pkg/ingest -run '^(TestReadShadowRange|TestTraceBody|TestOceanBaseTraceBody)'
go build -o /tmp/trace-body-check ./pkg/ingest/cmd/trace-body-check
/tmp/trace-body-check < selection.json > measurements.json
```

The database test skips without a dedicated test DSN. It constructs synthetic legacy rows under a fresh prefix and includes a valid JSON field exceeding 8 MiB.

Use the exact identifiers of a fixture. The format below illustrates one item. For comparisons across runs, add a lowercase hex `SHA256` on each item, obtained independently from the frozen field bytes. Rebuilding a historical ledger may reuse revision 1.

```json
{
  "Prefix": "signoz",
  "Org": "org",
  "Space": "trusted-space",
  "Agent": "agent-a",
  "Product": "prod-a",
  "User": "user-1",
  "Samples": 50,
  "Items": [
    {
      "Trace": "41000000000000000000000000000000",
      "Span": "0102030405060708",
      "Field": "attributes",
      "Revision": 1
    }
  ]
}
```

The user in this input is the synthetic writer identity in the resource stamp. Application reader authorization must be exercised independently. Leave `PinnedOrg` false unless the synthetic deployment explicitly pins the organization and legacy stamps omit it. A missing deletion epoch alone cannot grant deletion rights. Conflicting owners, markers, an active deletion gate, absent or stale facts and inconsistent raw stamps prevent verification.

## Budgets and interpretation

- The command accepts one JSON input up to 32 KiB, 1–16 items and 0–50 measured pairs per item. It allows `attributes`, `payload`, `events` and `links`. The overall timeout is six minutes, with 20 seconds per item.
- Each item runs in a separate repeatable-read transaction. The checker verifies scope, revision, physical keys and normalized byte count before body work. It refuses fields above 8 MiB. This experimental per-field limit does not change ingest or application limits.
- The database computes SHA-256 over the original field. The checker retrieves at most 256 KiB per source range, inserts 64 KiB chunks with individual digests and verifies the full reassembly against the original. Text pages default to 128 KiB and accept up to 256 KiB plus up to three bytes to finish a UTF-8 character. These bounds cover client transfers. Database work for hashes and substring operations can be larger.
- One randomly named `aiv_body_trial_*` table belongs to one invocation. Body writes always roll back. The command attempts to drop the table on exit, including after cancellation. On abrupt process termination, inspect the disposable database for an orphaned table. Never remove a table belonging to another invocation.
- JSON results follow selection order. States are `verified`, `unavailable`, `invalid_selection`, `content_changed`, `component_limit` and `failed`. Individual refusals allow later items to run. Invalid scope, schema failure or cancellation can stop the run. The command exits nonzero for any refusal or error. Check both the exit code and JSON.
- `BuildMicros` covers source transfer, chunk construction and insertion. `RawMicros` and `ChunkMicros` cover the same first range after full verification and two discarded warmup pairs. Execution order alternates. The source query slices the scoped raw row. The scratch query scans ordinals for a single component and includes checksum and UTF-8 validation. Both run after shared checks in the same transaction. The latter reads its own uncommitted writes. These timings exclude application startup, authorization, HTTP, cold storage, committed multi-tenant indexes and compaction.

A production change needs a separate committed-data comparison with real lookup keys, mixed concurrent traffic, deletion and recovery checks, per-field tail latency and end-to-end first usable screens. Keep the online path unchanged until those results support a switch.
