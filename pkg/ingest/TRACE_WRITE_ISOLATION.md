# Native Trace write isolation

The opt-in W1 profile applies to the authenticated SigNoz `POST /v1/traces`
route. It keeps the current gateway acknowledgement asynchronous. A public
HTTP 200 can precede storage, projection and search visibility. Verify native
receipts and database state separately. Logs and metrics retain their own
ingest paths.

## Qualification and cutover

Leave `SIGNOZ_AIVISION_TRACE_W1_ENABLED` unset for the existing pipeline.
For an isolated trial, set it to `true` on **both** the matching Antcollector
and SigNoz builds. Use the same internal key, organization and table prefix.
The gateway must authenticate and stamp organization (unless pinned by the
deployment), Space, user, Agent ID and Agent product. A client attribute
cannot supply a missing stamp. Keep the native endpoint private.

Drain queues and stop all writers before changing profiles. A legacy gateway
can combine multiple requests and send more than the new native envelope.
An old writer, direct SQL import or raw retention job that bypasses these
locks can invalidate the accounting. Do not mix those writers with W1.
Use an isolated prefix or [reconcile the existing dataset](#historical-accounting). Old rows without
verified accounting remain readable, but W1 declines updates to that Trace
with `legacy_trace_capacity_unverified`. No historical backfill runs at startup.

The profile creates two additive tables under the configured prefix and
checks their column types, collation and indexes. Neither table contains
prompt or output text. Keep both in the raw-data backup and restore set.

- `trace_ingest_w1` stores exact ownership, first and last start times,
  accepted ID count, current bytes, write revision and rejected attempts.
- `span_ingest_w1` stores start time, charged bytes and a fingerprint over
  the normalized incoming row. Restoration markers supplied by clients
  are removed before fingerprinting.

Projection maintenance may be suspended or rebuilt independently. Its
source revision can change without a new Span write. The write revision
only advances on a changed committed chunk. Existing deletion gates and
markers still apply. Purging an evidence Span invalidates the affected
Trace accounting conservatively. For W1 rollback, drain and restart the
**same builds** with W1 disabled on both sides. Keep the retry and V2
settings required by the ledger format. A legacy write retires the
affected ledger and requires reconciliation before W1 can extend it again.

## Historical accounting

Use the [offline command](cmd/trace-w1-reconcile/main.go) from the SigNoz
source tree. Initialize the matching W1 schema first, with ingress closed.
The command checks the schema and never creates tables. Select a trusted
historical dataset whose producers stamped identities. Drain all exporters,
stop writers and suspend out-of-band imports and retention before applying.
Keep that fence through the last page. The command does not stop those
processes. Keep the database connection in `SIGNOZ_W1_RECONCILE_DSN`.

```sh
go build -o ./trace-w1-reconcile ./pkg/ingest/cmd/trace-w1-reconcile
./trace-w1-reconcile -prefix "$PREFIX" -org "$ORG" -space "$SPACE" -limit 20
./trace-w1-reconcile -prefix "$PREFIX" -org "$ORG" -space "$SPACE" -limit 20 -apply
```

The first command after the build previews one page without acquiring
write locks. The second verifies it again and commits each eligible Trace
separately. For the next page supply `-after "$CURSOR"` from `nextAfter`
with the same scope. The page limit is 1 to 100. Each Trace gets up to
10 seconds. On an error inspect the failed IDs and retry the same page.
The cursor advances only past attempted IDs. A successful exit can still
include skipped items. Inspect every state before allowing updates.

- `eligible` and `applied` identify verified balances. `existing` means a
  directory row already exists. This operation does not audit or repair
  existing ledgers. `orphan_facts` needs a separate integrity check.
- Missing or conflicting trusted attributes, invalid IDs, conflicting
  ownership and deletion gates or markers block publication. Use
  `-pinned-org` only when that organization was pinned by the original
  writer. It cannot override an explicit conflicting organization.
- The scan reads lengths and bounded identity metadata. It skips more than
  100,000 Spans, resource attributes above 64 KiB per Span or estimated
  metadata above 64 MiB per Trace. The raw body stays in the database.
  The command never rewrites source revisions or publishes a rich summary.
- Historical rows have no trustworthy pre-projection fingerprint. A reserved
  non-hex marker distinguishes them from SHA-256 values. An equal-size
  candidate requires an exact stored-column comparison after media
  projection. An identical replay keeps the revision stable. The first
  changed write records the regular digest. A balance above 128 MiB may
  shrink in steps. Growth beyond the limit is still refused.

## Admission and outcomes

| Scope | Limit or result |
|---|---|
| Gateway native export | Up to 4 MiB of uncompressed protobuf and 256 Spans per queue entry, preserving input request boundaries |
| Native envelope | Up to 8 MiB of identity-encoded JSON or protobuf, or the configured smaller limit. See [structural preflight](trace_w1_preflight.go). |
| Native pressure | Two admitted deliveries per process, 100 ms admission wait, 30 s work deadline |
| One Span | Up to 2 MiB canonical protobuf including resource and scope, 1 MiB per compact JSON attribute value and 4 MiB normalized row. See [field validation](trace_w1_plan.go). |
| Transaction | One Trace, up to 256 Spans and 16 MiB of normalized rows. Media and evidence writes with side effects use separate rollback boundaries. |
| Current Trace | Up to 128 MiB and 100,000 Span IDs. Replacements remove the old contribution. A known over-limit balance may shrink. |

Bytes include variable-width columns and the duplicate payload, measured
after [media projection](TRACE_MEDIA.md) for stored rows. A separate 4 MiB
check also applies to the mapped input before projection. The counter excludes
physical indexes, separate media tables, projections and transport framing.
Within one transaction, each run of new Spans uses paired raw and fact
inserts with up to 64 rows and an estimated 1 MiB of combined arguments
per pair. A larger admitted row runs on its own. Replacements retain exact
single-row updates. A failed insert rolls back the entire transaction,
including earlier pairs and retry receipts. Neither a pair boundary nor an
individual replacement advances the write revision separately.

A database packet must accommodate the statement and each bound value.
Attachments and original fields above 7.5 MiB use transactional appends.
Verify packet limits and statement timeouts on the selected engine.
This storage path does not raise the gateway or W1 envelope limits.

The native endpoint returns OTLP partial success with bounded reason counts
for terminal item rejections. Conflicting versions of one ID within a request
are rejected together. Matching the current accepted value is a no-op.
A changed value follows last successful arrival order. Replaying an earlier
value after another change can replace it again. A rejected growth can fit
after a later shrink.

Accepted data and accounting commit together. Known rejection counts
accompany the next changed chunk. A remaining rejection-only count updates
an existing, owner-matched row separately and can be lost on interruption.
It counts delivery attempts, including retries. A rejected-only new Trace
does not create a synthetic directory. Only an opted-in, unfiltered Agent list sorted by time can use a verified
directory entry when compact summarization has exceeded capacity. The
source and ledger must agree on scope and time bounds. A directory entry
never asserts execution status, search matches or body availability.

An unparseable or over-budget envelope fails as a unit. Admission pressure
returns 429. A storage failure returns 503 with retry guidance even when
other chunks have committed. Inspect the database after replay. The receipt
does not establish a persistent producer sequence or exactly-once transport.

## Opt-in replay protection

Set `SIGNOZ_AIVISION_TRACE_RETRY_ENABLED=true` on **both** matching builds in
an isolated trial. It is independent of W1. An empty setting or `false`
keeps it off. Other values fail startup. Install the receiver first. Drain
all older queue entries and avoid concurrent writers that bypass the ledger.
No rows written before activation are backfilled into the receipt history.

The Collector queues independent Trace IDs separately within one trusted
scope. An HTTP 503 remains retryable. The fallback for ambiguous identities,
shared log UIDs or excessive duplicated headers can still retry a whole
scope. The receiver protects both replay paths. It compares the complete
normalized row including trusted identity and signal before media projection.
This ignores incoming restoration markers. Batch composition, JSON versus
protobuf encoding and record order do not enter the receipt key for stable
OTLP identities. Legacy position-derived IDs require stable positions.

The default retry format (V1) creates `<prefix>_otlp_applied_versions` on activation. It stores
a signal discriminator and a 32-byte digest, with one primary key per accepted
version and no raw identifiers or content. Lookups and inserts use at most
200 keys per statement. Deletion and provenance checks precede replay
filtering. If an upsert key is blocked, all versions of that key in the
envelope wait together. Other keys can commit. An accepted version and its
raw write, revision and derived write effects share one transaction. A replay
does not dirty projections or restore an older accepted version. A database
uniqueness race rolls back and returns a retryable error. Rejection counts
still describe attempts. OTLP acceptance at the gateway remains asynchronous.

The history has no automatic expiry, even on raw deletion. It is a replay
tombstone without a reverse mapping. Budget the primary key, table overhead
and replication per distinct version. Validate growth and retention policy
before rollout. Do not prune history with older requests in flight. For V1, disabling
the option removes replay protection even if the table remains. The ledger
cannot order distinct versions that have never committed, recover lost
queue contents or distinguish a deliberate byte-identical restoration from
a delayed retry. Use a new version attribute for an intentional restoration.
Metrics do not use this table.

## Optional exact receipt pages (V2)

For an isolated receiver trial, use a **fresh, exclusive table prefix** and
enable both `SIGNOZ_AIVISION_TRACE_RETRY_ENABLED=true` and
`SIGNOZ_AIVISION_TRACE_RECEIPT_PACK_ENABLED=true`. Packing defaults to off.
This receiver-only option works with legacy Spans, W1 Spans and logs.
It does not change W1 accounting, the Collector or the lifetime of a receipt.

V2 keeps the same table name and defines its own physical format.

```sql
CREATE TABLE <prefix>_otlp_applied_versions (
  signal_type TINYINT NOT NULL,
  receipt_key VARBINARY(32) NOT NULL,
  packed VARBINARY(4002) NOT NULL,
  PRIMARY KEY (signal_type, receipt_key)
)
```

A hot row has the complete 32-byte digest as its key and an empty value.
A page shares the first byte of every digest. It stores a 32-byte checksum
bound to the signal, page key and contents, a two-byte child bitmap and
up to 128 strictly ordered 31-byte suffixes. Each signal has 256 permanent
one-byte root keys. A four-byte child key encodes the first byte, prefix
width and two masked bytes. The candidate widths are 8, 10, 12, 16, 20 and
24 bits. These are lookup hints. Equality uses all 256 bits. A saturated
path retains additional versions in ordinary hot rows.

One locking query probes hot keys and all candidate pages for at most
200 incoming versions (up to 1,400 distinct primary keys). The root lock
coordinates writers with packers. A missing root, a mismatched child bit
on the probed path or a malformed page aborts the operation. A failed
transaction cannot publish the page without removing its hot copies, or
remove the hot copies without publishing the page. Each move re-reads the exact
page bytes before deleting point keys to catch silent truncation. A corrupt
page stops the affected write with a retryable 503. Pause the packer and
repair the ledger before the exporter's finite retry deadline. Never treat
a missing root as permission to initialize an empty history. The tradeoff is more
bytes per lookup, more shared locks and potentially higher tail latency.
Measure contention, write amplification and physical storage after comparable
compaction before considering a rollout.

### Maintenance and verification

The batch size bounds moved entries. An ordered range scan may examine
more entries when paths are saturated. Use the maintenance deadline and
monitor lock waits before increasing the work rate.

No scheduler runs automatically. Build the standalone command from the
SigNoz root. Supply `SIGNOZ_TRACE_RECEIPT_PACK_DSN` through a secret manager
in the command's environment. Use a dedicated MySQL-compatible connection
with an explicit database and only the permissions to read and maintain
the selected receipt table. Before the first transaction the command verifies the V2 column types,
widths and nullability (including `packed VARBINARY(4002) NOT NULL`), the
primary key and the absence of other unique keys. It opens one connection
at a time and never creates tables or initializes the service.
The prefix selects a table shared by all organizations using that prefix.
Use the exact prefix of the isolated V2 trial.

```sh
go build -mod=readonly -o ./trace-receipt-pack ./pkg/ingest/cmd/trace-receipt-pack
SIGNOZ_AIVISION_TRACE_RETRY_ENABLED=true \
SIGNOZ_AIVISION_TRACE_RECEIPT_PACK_ENABLED=true \
./trace-receipt-pack -apply -prefix trial25 -signal spans -bucket 0 \
  -steps 4 -interval 500ms -timeout 3s
```

Both opt-ins, `-apply`, `-prefix`, `-signal` and `-bucket` are required.
Choose `spans` or `logs` separately. The example visits buckets 0–3.
Each step calls `ingest.PackTraceReceipts` once and moves at most 128 hashes
in one transaction. The defaults are one step, a 500 ms pause between steps
and a 3 s timeout per transaction. Use 1–64 steps without crossing bucket
255, an interval from 100 ms to 5 s and a timeout from 100 ms to 10 s.
The overall deadline is one minute.

Each successful step emits a JSON line with `bucket`, `moved` and
`next_bucket`. Resume by passing `next_bucket` as `-bucket` for the same
prefix and signal. Bucket 255 reports 0 for the next pass. A zero move count
only describes that bucket at that instant. Repeat passes to handle backlogs.
Use Ctrl+C or SIGTERM to pause. On lock conflict, timeout, lost output or
uncertain commit, retry the last unconfirmed bucket. The command stops on the
first error, leaves earlier transactions committed and prints no connection
details. An interrupted transaction can safely be retried.

Use `ingest.ReadTraceReceipts(ctx, db, prefix, signal, limit)` offline with
a positive count limit up to 4,000,000. It returns the complete sorted set
of hex digests for V1 or V2 in a single data snapshot, or an error. Budget
memory for that set. Compare it for each signal before and after maintenance
at a stable input boundary. Do not log individual digests. Row counts include
empty root pages and cannot substitute for exact membership.

### Compatibility

There is no online conversion. Startup rejects V1 or existing raw tables
when creating V2. This build rejects a V2 table if either option is off.
An earlier retry-enabled receiver references the absent V1 `version_hash`
column and fails its write. Old receivers with retry disabled never consult
the table. Exclude them with deployment and database write permissions
before provisioning a V2 prefix. Do not run mixed writers. To end a trial,
drain the queue and stop the isolated writers. Retain the V2 data and its
reader together. Never reinterpret, truncate or expire the receipt table
to force a downgrade.

From the SigNoz root, run the codec, rollback and opt-in database checks with
`go test -mod=readonly -count=1 ./pkg/ingest -run '^(TestReceiptPack|TestOceanBaseReceiptPack)'`.
The database test requires one of the isolated test DSNs described below.

## OceanSeek concurrency trial

Only the literal value `SIGNOZ_AIVISION_TRACE_CONCURRENCY_TRIAL=1` selects
this experimental path. Leave it unset in normal deployments. It is independent
of the existing W1, retry, V2 packing and projection switches. It changes no
table definitions. Qualify only a homogeneous test fleet on OceanSeek with
READ COMMITTED and a working `FOR UPDATE WAIT 1`. Drain in-flight writers before
changing modes. Keep the receiver and publication transactions near the
database. Remote callers can submit the same OTLP and batch publication
requests over HTTP.

- Eligible W1 chunks and single or batch publishers read the enabled
  maintenance generation first. They lock the control row immediately before
  commit and require an enabled, supported schema and the original generation.
  A lock error or stale generation rolls back the chunk. Earlier committed
  chunks retain their receipts. Suspension can revoke a transaction in flight.
  Commit still has a short exclusive section.
- With deletion tracking, filter on the Agent gate, reserve the destination
  Trace keys in sorted order and recheck the gate under READ COMMITTED.
  Deletion preparation reserves absent IDs too. This orders a conflicting
  deletion before or after the write without pinning unrelated Traces behind
  the Agent row. Legacy, media and evidence writers and maintenance controls
  keep their original ordering. Opposite lock orders can still conflict on a
  common key. Do not infer safe mixed-version rollout from disjoint-key tests.
- In W1, after destination locking, a single READ COMMITTED statement reads
  the hot keys and all possible V2 pages without locking each bucket root.
  A pack is atomic, so the statement sees a key on one side of the move.
  Never separate these reads. Packers, logs and other write paths retain
  their locking probes. Pages still require full integrity checks.
- Two normal slots remain available for small single-Span deliveries. A
  separate slot handles envelopes over 64 KiB, multiple Spans before dedup,
  expanded candidates over 64 KiB and isolated media or evidence. Two
  additional lookahead slots bound unknown-length bodies up to 64 KiB plus
  one byte before switching classes. A handoff cannot spend a second wait
  budget. If its destination is full the receiver returns 429 and
  `Retry-After: 1` before changing storage. The initial wait remains 100 ms.
  Slow declared-small uploads can still consume ordinary capacity.

The trial can admit three writes and two bounded pre-reads per process.
This exceeds the default two-request concurrency policy. Measure memory,
connection use, shared pool contention and recovery under saturation before
changing the default. Admission is process-local. It offers no cluster-wide
reservation across multiple gateways.

### Sender timing feedback

During the concurrency trial an authenticated gateway can send a single
`X-Signoz-W1-Feedback: 1` request header. For a successful ordinary
single-Span delivery with a known, matching body length up to 64 KiB, the
receiver returns `X-Signoz-W1-Service-Us` as a positive decimal count of
microseconds. The interval starts before admission and includes reading,
validation, storage and release of the slot. It ends before writing the
response. It omits the network transit of the acknowledgement.

The receiver classifies each delivery independently. The request header
grants no priority or extra slots. Bulk work, partial rejections, errors
and requests outside the trial receive no timing feedback. An exact replay
can acknowledge a previously committed version. Use the OTLP response
and native receipts for delivery checks, and the timing hint only for
scheduling. Senders must tolerate absent or malformed timing headers.

## Diagnosis admission

The writer reservation adds a nullable `trace_ids` field. An authenticated
writer can submit up to 1,000 canonical IDs covering all inputs. Only complete,
current, exclusively owned selections qualify for disjoint admission. Null,
malformed or unproven scopes remain broad. A released writer cannot be
reactivated. The active command's state carries the full requested ID set,
including absent IDs. Check the request identity, phase and source identities
before narrowing another service's fence. Writers and commands serialize
their admission under the Agent lock in either arrival order.

## Verification

Run from the SigNoz repository root. Use a dedicated disposable database
in `SIGNOZ_TEST_OCEANBASE_DSN` or `SIGNOZ_TEST_SEEKDB_DSN` for the second
command. Integration tests create and drop tables with unique test prefixes.

```sh
go test -count=1 ./pkg/ingest ./pkg/http/middleware ./pkg/apiserver/signozapiserver
go test -count=1 ./pkg/ingest -run '^TestOceanBase(W1|RetryIsolation|RetryAfterW1Throttle|TraceDeletionWriterIsolation|ScopedDeletionEnvelope)' -v
```
