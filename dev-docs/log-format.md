# The durable change log

The format-2 and format-3 encodings, chunk and unit rules, and how ingest writes them.
Current entry points read both formats, and new stores start in format 3. The opening frozen
section describes the original format-2 contract. `tests/test_docs.py` pins both encoding
regions. Changes require the versioned cutover described below and in
[DEVELOPING.md](../DEVELOPING.md).

<!-- frozen:log-format begin -->
## Durable contract: format 2

Only format 2 is supported by production entrypoints. Each source owns a schema in
`CDC_DATABASE` (default `cdc_internal`). `bootstrap.bootstrap_log` is the explicit
setup path; `runtime.open_log` opens an existing store read-only using its recorded
binding and immutable unit configuration, without a PostgreSQL connection. A
legacy, unknown or malformed store refuses before source mutation or streaming.
An incomplete bootstrap refuses with slot/publication inspection instructions;
see [runbooks](../docs/runbooks.md#incomplete-format-2-bootstrap).

### Structured cells and received-wire digests

The pgoutput v1 decoder preserves text bytes losslessly as UTF8 strings. Frame
images are nullable structs of aligned `values: LIST<VARCHAR>` and
`kinds: LIST<UTINYINT>`; the golden fixes TEXT, NULL, UNCHANGED and ABSENT tags.
An outer NULL image differs from a present zero-column image with empty lists.
Old tuple kind records none, K or O explicitly. Full descriptors are immutable and
identified by relation OID, schema version and key layout; TRUNCATE retains the
cached descriptor of every listed OID and refuses an unknown relation.

EVENT and inline COMMIT frames carry epoch/unit identity, frame ordinal, commit
LSN/time/transaction metadata, binding/config/mapping revisions and raw-wire
length. The hot path hashes the RECEIVED wire tuple or COMMIT bytes with the
versioned header, not a JSON serialization or a reconstructed row. Golden/fuzz
oracles reconstruct and compare frame projections, tables and digests; production
does not re-encode every row, download content or add a rendering fingerprint.
Relation/Type/Origin messages are session context only: they never consume frame
ordinals or change chunk boundaries. SQL tables remain structured text, not typed
per-relation change logs; type casts belong to apply.

The closed replication binding pins TimeZone, DateStyle, IntervalStyle,
extra_float_digits, bytea_output, lc_monetary, xmlbinary, xmloption and UTF8 client
and server encodings, plus installed extension versions and cell-mapping revision.
Connection options enforce the canonical defaults before bootstrap; SHOW values
are recorded from the actual replication session. Existing sources use recorded
values, and every stream verifies its own session before START_REPLICATION. A
binding/mapping/config mismatch refuses with a guarded needs_action reason.

### Chunks and complete units

Charged bytes are the 8-byte ordinal, frame header and received wire bytes.
Chunk boundaries are deterministic from frame count and charged bytes
(default 5,000 frames or 10 MiB), not flush timing or Arrow allocation size. A
COMMIT is a physical frame even for an empty transaction. The immutable unit
configuration closes a group at a transaction boundary: default max_commits=100,
4 MiB target and 250 ms max delay. Delay cannot close an active source transaction;
poll/request_close and the content-driven drain marker use the existing hooks.
A whole-unit hold/quarantine can therefore cover up to 100 commits by default;
previews expose that repair radius. A large transaction can span many chunks.

Fresh frames go to UTC ingestion-day `frames_v2_YYYYMMDD`; `chunks_v2` records
identity, ordinal range, counts, charged bytes, digest/chain, physical day and the
ORDERED descriptor keys. `units_v2` records contiguous chunk ranges and the final
unit digest/member count/end. `descriptors_v2`, `unit_configs_v2` and `protocol_v2`
retain the decoding contract. A chunk retry compares identity/digests/descriptors
and server-side physical counts in the append snapshot. Ledger-missing physical
rows refuse instead of duplicating data. The day cache is invalidated on every
exception after BEGIN, including a lost commit response.

All fresh frames, ledgers, descriptors and the checkpoint commit in ONE fenced
transaction in the log database. Only a COMPLETE unit advances confirmed_end to
its last member's transaction END. A durable open prefix leaves confirmed_end at
its anchor; replay must be contiguous and byte-identical. Abandoned prefixes are
explicit terminal epoch-transition metadata, never invented complete commits.
Readers accept only epoch starts/complete unit ends, refuse straddles/gaps and
history at or below the retention floor, and stop at the captured head.high.
<!-- frozen:log-format end -->

<!-- frozen:log-format3 begin -->
## Durable contract: format 3 (column exclusion)

Format 3 is format 2 with one cell kind, one header field and one rule about what is
hashed, so a source can keep chosen columns out of MotherDuck storage. Everything not
stated here is format 2's: the COMMIT header, frame layout, ordinals, chunk and unit
rules, TRUNCATE frames, key projection and the text-output binding settings.

- FORMAT_VERSION is 3 in every EVENT and COMMIT header, the cell mapping revision is 2
  (binding and unit configuration), and every digest domain is `cdc-flight:format3:`.
- Cell tags are format 2's plus EXCLUDED (4), with no value. An excluded column's cell is
  EXCLUDED in `new`, in a FULL `old` and in a key-only `old`, whatever it was on the wire:
  text, null or unchanged TOAST. Its null-ness is not kept. A key column can't be
  excluded, so `old_key` and `new_key` never hold one.
- The redacted wire is the received message with each excluded column's TupleData cell
  (`t` with its length and bytes, `n` or `u`), in every tuple, replaced by the single byte
  `x`, which is not a pgoutput tag. The transaction and chunk digests, charged bytes,
  `wire_length` and so every chunk boundary are computed over the redacted wire. A message
  of a relation with no exclusions is hashed as received. The golden's oracle rebuilds the
  redacted wire from the stored frame alone (EXCLUDED → `x`) and recomputes every digest.
- A relation's exclusion set is part of its descriptor's identity: `exclusion_hash`, a
  SHA-256 in the `exclusions` domain over the sorted, framed names, NULL when it has none.
  Descriptors are keyed by relation OID, schema version, key layout and exclusion hash,
  and every EVENT frame carries its `exclusion_hash` (a new nullable frame column; NULL
  on COMMIT and TRUNCATE frames). The EVENT header is format 2's with the exclusion hash
  (ZERO_HASH for none) after the key layout hash, so every digest binds it.
- The configured exclusion list changes only at a unit boundary. Within a unit, a
  relation's set only widens, at a Relation message. Each change is recorded durably with
  its position, and a replay applies the recorded sets: a durable open prefix replays
  byte-identically only under the sets it was written with, and any other set is refused
  as a differing prefix.
<!-- frozen:log-format3 end -->

A new source is bootstrapped in format 3 (`format3_from_lsn` 0), and an existing one is cut
over in place, automatically:
- **The gate** (`releases.format3_ready`): every command that opens the log
  (`releases.LOG_READERS`) has recorded `FORMAT3` (5) or later, or is declared not deployed
  (the deploy declares the opted-out `[destructive]` Flights). It is read only while the
  store is format 2; once the store says 3, nothing consults it, and a gate that falls back
  never reverts the store.
- **The cut** (`IngestLog2.cut_to_format3`, from `Backend2.cut_format3` under the ingest
  lease, after recovery and before the stream): only with no durable open unit (a format-2
  prefix completes in format 2 first), in one fenced transaction, its `ALTER` (adding
  `protocol_v2.format3_from_lsn` to an older store) first: a new unit configuration
  revision with the same sizes and cell mapping revision 2, `protocol_v2` at format 3 with
  `min_reader` 3, the format-3 binding and `format3_from_lsn` at the confirmed end, and the
  registered identity at format 3. The run then recovers again and streams format 3.
- **One-way:** an older build refuses the store from then on (docs/upgrading.md).

Column exclusion on a format-3 store (`src/cdc_flight/core/apply/exclusion.py`):
- **The registry** holds each table's list (`tables.excluded_columns`: names and attnums)
  and its last verified catalog state (`tables.exclusion_baseline`). A list activates only
  at a unit start (no durable open unit), once every log reader records `EXCLUSION` (6).
  Once any exclusion has activated on the source (`min_reader` 4), every list applies
  whatever the levels, in every epoch.
- **Each change** (configured, verified, or the strict check's widening to every non-key
  column, `unverified_schema_change`) is recorded in `exclusion_changes` at its unit start
  and the relation's next frame ordinal, in the append transaction that makes that frame
  durable, with the registry's new state. A replay inside a durable prefix applies the
  recorded set at each Relation message's position; past it, ingest checks the catalog.
- **A descriptor's exclusion set** is recorded in `descriptor_exclusions_v3` with the
  descriptor, and a format-3 chunk's descriptor key carries its exclusion hash as a 4th
  element; recovery requires the row (a missing one is corruption).
- **The first non-empty exclusion** raises `protocol_v2.min_reader` to 4 in that same
  transaction, so an older build refuses the store (docs/upgrading.md).
- **A failed check** holds the table through the catalog checks' path, with reason
  `unverified_schema_change`, and sets `tables.exclusion_widened`: every later run starts
  with every non-key column excluded and holds again, until the owner's "Change excluded
  columns" action clears it. A later change at the same position as another (activation
  and a failed check at a unit's first frame) replaces it.

Every command that opens the change log reads both formats:
- **Version checks** accept a store at format 2 or 3 with `min_reader` up to 5 (`format3.READABLE`,
  `format3.READER`): 4 once an exclusion has activated, 5 once a table keeps deleted rows
  ([apply.md](apply.md#soft-deletes)). A stored binding and unit configuration are read back as format 3's
  when their cell mapping revision is 2, and the registered identity must name the same
  format as `protocol_v2`.
- **Frames** are read from day tables by column name (`UNION ALL BY NAME`), so a day begun
  in format 2 (without `exclusion_hash`) and a format-3 day share a page. A day begun in
  format 2 gains the column before its first format-3 row.
- **Chunks** of cell mapping revision 2 are validated as format 3's (schema, header size,
  descriptors). Until column exclusion stores exclusion sets, a chunk with one is refused.
- **EXCLUDED cells** are still malformed to apply (both folds), so a table whose frames
  hold one is held, until column exclusion defines how they fold (its own release level).
- **Release level:** every command that opens the log records `FORMAT3` (5)
  (`releases.LOG_READERS`: the stamped commands plus ingest, compact, epoch and
  delete-source), on each Flight run and at deploy, for the cutover's gate.

## Pipeline, feedback and resources

One destination worker uploads while the main thread reads/spools the next batch
and sends keepalives. The order is collect → fence → acknowledge → submit; no
main-thread destination SQL may run while the append worker owns that connection.
Restart begins explicitly at the durable complete END, even if the slot's feedback
lags after a crash. Every status update repeats only the fenced durable END. The
run drains only when the unit containing its own heartbeat marker is complete.
Slot loss, a slot ahead of the checkpoint or source identity drift fail closed.

Upload admission charges max(chunk charged bytes, Arrow table.nbytes) plus descriptor
bytes, with bounded terminal overhead; it never changes protocol chunk/unit
identity. A loop iteration can emit both feed and poll items before its full check.
Pending plus in-flight payload is bounded by twice (batch budget plus the greatest
per-iteration Arrow payload), in addition to the chunk builder/conversion state.
This bounds buffered payload, not DuckDB working memory or process RSS. Wide
nested chunks can make smaller, more numerous appends; that effect is unmeasured.
Wire-message and transaction limits remain resource limits, not throughput promises.

The source lease defaults to 900 seconds. Appends extend it; idle renewals use the
same changing guard column. Shutdown settles the worker before status/lease work.
Only rolled-back tagged guard conflicts become retryable: busy without own durable
progress, conflict with progress. Reports retain this run's OWN collected boundary,
not a later writer's checkpoint. Four total conflict-only release attempts (three
retries) precede the lease-expiry fallback. Repeated conflicts are visible in ops.

## Upgrade and Phase 2 entry requirements

Encoding, digests, schema, cell mapping and chunk boundaries are versioned
persisted protocols. Format 2 is frozen by its golden; format 1 survives only in
independent test references. Changing CELL_MAPPING_REVISION requires an approved
version/cutover plan and golden/recovery evidence; a binary cannot extend an open
unit with another mapping. The runtime reason is
`needs_action:mapping_revision_changed`.

The transition from format 1 to format 2 requires recreation and re-backfill. Current
entry points refuse format-1 stores. The separate format-2 to format-3 cutover is described
in the format-3 contract above. Old bundles must be
fenced/replaced before a new format-2 store exists. Database/share/slot drops and
Flight updates are operational actions requiring a separately approved, exact
cutover plan; changing code does not authorize them. Rollback after store deletion
requires another approved recreation and backfill, not an in-place downgrade.
