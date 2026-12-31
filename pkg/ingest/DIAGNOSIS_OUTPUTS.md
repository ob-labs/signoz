# Diagnosis output storage

The AI Vision gateway authenticates each publisher and forwards OTLP over a
private hop. This release always stores business executions and diagnosis
results separately. One installation covers every Space under a database
prefix. A single-table installation needs an offline migration before startup.
Run the matching AI Vision deployment CLI to coordinate the upgrade.

## New installations

1. Use an empty telemetry database and prefix, or a dedicated fresh prefix.
   Fence old provider replicas and disable admission while initializing.
   A standalone old binary cannot check the mode or the new headers.
2. Configure a nonblank
   `AIVISION_DIAGNOSIS_STORAGE_KEY` distinct from `SIGNOZ_INGEST_INTERNAL_KEY`
   and `SIGNOZ_TRACE_DELETION_KEY`. The existing gateway ingest key is
   required. Keep the discovery credential internal. It grants no writes.
3. Start one provider first. The singleton in `<prefix>_diagnosis_storage`
   reserves the mode across implicit DDL commits. An incomplete initialization,
   wrong version or mode, or missing split storage stops startup. Verify and
   repair incomplete installations offline before admitting writers.
4. Check `GET /v1/diagnosis-storage` over the trusted internal connection with
   `X-AIVision-Diagnosis-Storage-Key`. For prefix `signoz`, the split descriptor is

   ```json
   {"schema_version":1,"installation_id":"38bcbd7c659140c893d01c2632fb9eec","mode":"split","prefix":"signoz","business_table":"signoz_traces","result_table":"signoz_diagnosis_outputs"}
   ```

   The provider generates a random 128-bit `installation_id` once, when
   reserving the mode. Discovery returns 32 lowercase hex characters.
   SQL readers must compare the descriptor ID against the stored ID in row
   `id=1` of `<prefix>_diagnosis_storage`. A matching mode and prefix alone can
   refer to another database. Preserve the ID across restarts and consistent
   restores. Never run a restored clone and its source as independent live
   installations sharing the same ID.

   Access without the discovery credential returns 401. A failed storage check
   returns 503. Check every replica, issuer, gateway and reader against the same
   database, prefix and mode before releasing traffic. Do not downgrade a split
   installation to a single-table binary.

## Offline migration contract

Use `aiv migrate diagnosis-storage --dry-run` for a managed installation.
The data backend provides the following lower-level operations for the
deployment driver. Calling the binary directly bypasses deployment locks,
backup, admission checks, release selection and the maintenance window.
Always stop writers and retention across the whole prefix and have a tested
backup before permitting any changes.

Set `OCEANBASE_DSN` or `SIGNOZ_TELEMETRYSTORE_OCEANBASE_DSN` in the
private process environment. Select the installed prefix with `--prefix`
(default `signoz`). The CLI passes `--managed` to inspect the adjacent
`agentlens` and `aivision` databases for active tasks and saved selections.

```sh
signoz migrate diagnosis-storage --action probe
signoz migrate diagnosis-storage --action scan --managed --report inventory.jsonl
```

| Action | Behavior |
|---|---|
| `probe` | Read only. Reports fresh, legacy, interrupted, ready or inconsistent storage. A partial prefix cannot qualify as fresh. |
| `scan` | Read retained rows in physical-key order. Report counts, conservative copy bytes, blockers and the content digest. Inspect the state and blocker count even on exit code zero. |
| `apply` | Requires `--run-id` (32 lowercase hex characters) and the confirmed `--plan` digest. Under an advisory lock, repeat the scan, fence the control record and checkpoint the matching installation. |
| `resume` | Requires the same profile, run and digest. Compare remaining originals and copied versions before continuing. A change during the freeze requires investigation. |
| `verify` | Check the available layout and both locations of mixed evidence. Supply the original run ID for a migrated installation. |
| `rollback` | Requires the matching run ID and a second freeze. Copy live results back, including new feedback. Verify each restored key and fingerprint before dropping the split tables. A conflicting key stops recovery. |

The three mutating operations acquire the same prefix-scoped advisory lock
and verify its ownership on a dedicated connection. Before any writes, a
refusal can return a nonzero exit status with `state=inconsistent` and
`code=lock_unowned` when the database reports the name free despite denying
the lock. The managed seekdb driver waits 75 seconds and retries the exact
operation once. Repeated polling can prolong a stale allocation after restart.
An active holder or uncertain ownership returns `code=lock_unavailable`.
Neither response authorizes writes. Never switch lock names to bypass contention.

The optional scan manifest is a new operator-only file (mode 0600). Its
JSON Lines contain physical keys, content digests, scoped references and the
intended disposition or reason for review. The final line contains the
summary. Treat an incomplete file as invalid. Protect and expire it together
with the recovery journal. No raw span bodies or saved queries are exported.

Only upgrade from a trusted ingestion path that stripped caller-provided
identity fields and minted the internal AgentLens identity. The scanner
checks the service key, publisher marker, record fields, task and scope
agreement and source generations. Resolve unverifiable publications, active
writers and pending withdrawals before proceeding. A stale saved selection
is reported and continues to point to its original ID.

For a completed migration, a managed scan also checks the current outputs,
mixed copies and evidence links before the driver stops services for rollback.
The provider repeats these checks under the rollback lock. A source reference
must match the current generation, its owning Agent and the exact evidence
link. If another Agent reused a withdrawn trace ID, only the referenced
Agent's deletion marker applies to a verified link. Without a proven
generation, any marker in the same organization and Space blocks that trace
ID. Inspect `unverified_links`, `withdrawn` and `uncertain` in the scan counts.

Older installations could delete a diagnosis trace directly and leave a
link from its business source. The upgrade lists these links as
`remove_deleted_output_link` in the private manifest and counts them in
`deleted_output_links`. It checks the source generation, the completed
deletion command, the matching replay marker, cleared ownership and the
absence of retained data for the deleted trace. Missing or ambiguous proof
blocks the upgrade with `unverified_links`. Check the affected keys against
a consistent backup. The final cutover transaction rechecks the proof and
removes only the confirmed links. Rollback preserves the deletion markers
and does not recreate those links.

Upgrade and rollback check the entire trace key before copying any spans.
If different organization, Space or trace ID values compare equal under
the business table's collations, the transfer could cross a trace boundary.
The scanner counts affected outputs in `trace_key_conflicts` and records
`trace_key_conflict` in the private manifest. Rollback includes collisions
between outputs even when no business span exists yet. Unrelated business
traces without diagnosis outputs do not block migration.

The managed scan and locked rollback also compare every output against the
business row with the same organization, Space, trace ID and span ID. The
lookup uses the business table's key collations and includes new outputs
without a mixed locator. Within an exact trace key, different span IDs and
identical retained copies are safe. A difference in any transferred column,
including `updated_at` or NULL versus an empty value, increments
`destination_conflicts` and takes precedence over a trace key conflict for
that output. The private manifest lists the affected keys as
`destination_conflict`. A blocked
rollback leaves both rows intact and the installation ready at stage `done`.
Investigate the affected keys before retrying. Never overwrite a business
span to force rollback.

Some older gateways supplied the `agentlens` key ID before the publisher
marker existed. The offline scan counts these candidates as
`legacy_key_outputs` and identifies them with `legacy_key` in the manifest.
The marker and source references must be absent. The scanner requires the
original `agentlens.records` scope and consistent user, product and record
metadata. Without `--managed`, these rows block migration with
`legacy_requires_managed`. Managed scans require the job to match the Space
and Agent. A retained task must belong to that job. A task may have expired.
Rows with missing jobs block migration with `legacy_missing_jobs`. Mismatches
or a regular SpaceKey with the `agentlens` alias in that Space (including revoked
keys still in the database) block migration with `legacy_key_conflicts`.
If gateway history or prior alias use cannot be
verified, stop before approving the upgrade. Live writes still require both
markers. Migration does not synthesize missing source generations.

The journal in `<prefix>_diagnosis_migration` and the control row protect
implicit DDL boundaries. Each scoped trace is a separate transaction with
its progress checkpoint. Copying retains all physical versions and original
timestamps. Cleanup rechecks each group and removes verified output-only
originals. It invalidates affected projections and prepared lists. Normal
read-model workers refresh them after activation. A retained mixed trace
keeps its original spans and a verified output copy. Nonempty span IDs in
`<prefix>_diagnosis_mixed` exclude these exact originals from new model
inputs. Empty span IDs reserve retired trace IDs against business reuse.
Withdrawal checks an identical linked copy at each recorded location.
Never restore an old snapshot over a deployment that has admitted new writes.

Only offline migration adds these entries. Restart all providers and readers
after migration, rollback or restore. Each process checks the table again at
startup, even if the installation ID is unchanged. With no entries, ingestion
skips the extra reservation lookup. Source resolution checks retired IDs in
batches of up to 200 when any exist or the startup probe failed. AgentLens
filters historical spans only when mixed copies exist. Its startup checks
must succeed before it accepts work.

Use `purpose=diagnosis_input` on the native trace list and detail endpoints
(including `view=count`) for diagnosis selection. They return
`X-AIVision-Trace-Purpose: diagnosis_input` and exclude exact mixed span
locations before aggregation, pagination and detail limits. Preserve the
header through proxies. The query service probes on the first such read and
skips the exclusion only after confirming there are no mixed spans. Ordinary
trace requests continue to include the original history.

## Write semantics

Split ingestion requires the gateway's `X-Signoz-Ingest-Key` and the single
header `X-AIVision-Diagnosis-Storage-Mode: split` on `POST /v1/traces`.
The verified resource boolean `aivision.internal.evidence_publisher=true` and
`aivision.ingest.key_id=agentlens` must agree. A business resource may carry
lookalike names and attributes. Every trusted span must be an independent
`agentlens` root with a verified organization, Space and Agent. The provider
checks typed attributes for `diagnosis_record` and `task_stats` and leaves the
body opaque. The gateway must reject malformed publishers before batching.

In one transaction, acquire the projection maintenance lock, sorted Agent gates
and source ownership locks, then business source revisions. Only business
spans affect projections, usage, media and sampling. Both destinations commit
together. Replaying an identical scoped output is safe. Reusing its physical
key with different contents returns 409 and rolls back the batch. Feedback
uses a new physical key and preserves the logical record UUID. Explicit lock
errors receive at most two local retries. A blocked withdrawal gate returns
503 with a retry hint. A successful gateway flush does not confirm readback.

Native deletion retains the business ownership and gate protocol. Links point
to evidence in the active result table. The deletion transaction checks exact
lineage before removing linked outputs. A stale source generation cannot
republish a withdrawn artifact. Output IDs never confer business ownership.
The existing deletion credential and epoch settings control availability.

Back up and restore the complete prefix consistently, including mode, original
spans, diagnosis outputs, evidence associations, ownership, withdrawal markers,
media and projections. Apply the deployment's diagnostic retention policy to
the output table and keep associations consistent. A missing linked artifact
can block source deletion. Do not expire replay markers independently.

## Verification

Run `go test ./pkg/ingest`. Optionally set `AIVISION_DIAGNOSIS_FIXTURE` to
AI Vision's `agentlens/tests/fixtures/diagnosis_storage/v1.json` for the pinned
cross-repository cases. Use dedicated disposable MySQL-compatible test databases
only. With `SIGNOZ_TEST_SEEKDB_DSN` or `SIGNOZ_TEST_OCEANBASE_DSN`, run
`go test -count=1 -timeout 25m -run 'TestDiagnosisStorageDB|TestDiagnosisMigration|TestTraceDeletionOceanBaseAndSeekDB' ./pkg/ingest`. These tests
create and drop tables under temporary per-test prefixes.
