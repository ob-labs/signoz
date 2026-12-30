# OceanBase trace writer scheduling

Trace ingest, single-trace publication, publication chunks and backfill chunks
share one FIFO queue per process. Each transaction waits before borrowing a
database connection. Cancellation while queued skips the transaction. The
writer releases its turn after commit or rollback, including on a failed
transaction start. Log ingest bypasses this queue.

The queue assumes one OceanBase store per process. Separate processes still
compete for the same database row. The maintenance row remains authoritative
for deletion, migration and suspension. Admission logs report the operation,
wait in milliseconds and cancellation for failed waits and waits of at least
100 ms.

Set SIGNOZ_AIVISION_PUBLISH_CHUNK_SIZE to an integer from 1 through 24 to
reduce the default maximum of 25 traces per transaction. Other values keep
the default. Smaller chunks give queued writers more frequent turns and add
commit overhead. Earlier chunks can remain committed if a later chunk fails.
Each chunk checks the maintenance fence again. When publishing statistics,
the transaction checks tables, typed columns, primary keys and the generated
receipt in one metadata query. Results expire with the transaction.

An OTLP trace or log request that encounters mysql.ErrInvalidConn during
BeginTx receives HTTP 503 with Retry-After set to one second. The same error
during a write or commit remains HTTP 500 because the outcome may be unknown.

For remote OceanBase, set SIGNOZ_AIVISION_SNAPSHOT_CHUNK_SIZE to a positive
integer below 100 to cap trace IDs per read before opening a transaction.
Invalid or absent values keep the protocol limit. The managed projector
bisects on source_batch_payload_limit. A multi-trace read returning MySQL
4012 with a live request uses the same signal only after successful rollback.
Single-trace, transaction start and commit errors propagate.
Each retry takes its own repeatable-read snapshot and
publication still checks the generation and source revision.

## Pending revisions and repair sweeps

On the authenticated read-model dirty endpoint, callers may send
`pending_after_trace_id` alongside `after_trace_id`. An empty pending
cursor starts a sweep. The server first looks for valid dirty sources
in this organization and space after the pending cursor. A nonempty
result carries `pending_only: true` and uses the pending cursor for
ordering. The same page limit and capability checks apply.

If that scan is empty, the server runs ordinary discovery from
`after_trace_id` in the same transaction. A missing marker always means
an ordinary page, including on older servers. Advance only the cursor
for the returned page. Periodically omit the pending parameter to
guarantee repair progress under sustained ingestion. Discovery does
not claim sources or replace the publication generation and revision checks.

## Concurrent publishers and rolling upgrades

For pages explicitly marked `pending_only`, send
`X-AIVision-Require-Dirty: 1` on both batch and single publication.
Repeated fields, comma-separated lists, empty values and values other than
`1` return HTTP 400 before publication on upgraded servers.
An upgraded server rechecks dirty under the existing scoped source lock
after checking the maintenance generation, identity and revision. A clean
source returns the per-item conflict `source_already_projected` without
writing summaries or statistics. This saves duplicate writes after a
race, not the initial snapshot work. Omit the condition on repair pages
so price changes and incomplete supplements can update clean sources.
Older servers ignore the header and retain revision CAS.

By default all publisher versions remain eligible. During a coordinated
upgrade an operator can set `SIGNOZ_AIVISION_PROJECTION_SEMANTICS` to the
exact summary semantics declared by the chosen publisher build in
`X-AIVision-Projection-Semantics`. This optional process-wide policy applies
to every tenant served by that process. Discovery and both publication
endpoints return `projection_semantics_mismatch` for missing, duplicate
or incompatible declarations. The declaration is a compatibility hint
from trusted publishers, never an authentication credential. It does
not order pricing snapshots or compare opaque context digests.

First verify that each affected route has a capable publisher and that
proxies preserve both headers. Configure every data plane writing the
same store consistently. A bad value or an unupgraded publisher can halt
projection for a route. Clear the variable to restore legacy compatibility.
Coordinate future semantics changes with the policy or disable it during
the transition. In-flight transactions may finish. Ingestion and query
fallback are unchanged.
