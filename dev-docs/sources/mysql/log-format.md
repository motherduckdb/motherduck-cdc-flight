# MySQL's change-log format: mysql format 1

**Status: draft, not yet frozen.** No MySQL store exists and no entry point selects this format. The
region below freezes, with a pin in `tests/test_docs.py`, when the golden is complete: the records (now), the
chunks and units from the spool, and the cell text forms and type ids. After the first MySQL store exists,
any change to it is a new format version, and any change to a cell's text form is a new cell mapping
revision, each with its own cutover.

## The contract (draft)

mysql format 1 is format 3 ([log-format.md](../../log-format.md)) with its own digest domain, binding, cell
mapping and digest payload, and one more frame column. Everything not stated here is format 3's: the EVENT and
COMMIT headers, frame ordinals, chunk and unit rules, the transaction, chunk, chain and unit digests, TRUNCATE
frames, key projection, and column exclusion and redaction.

- **Identity:** the store records `source_kind = 'mysql'` and `format_version = 1`. FORMAT_VERSION is 1 in
  every EVENT and COMMIT header, and every digest domain is `cdc-flight:mysql1:`. The cell mapping revision is
  1, within the mysql line.
- **The binding** (`core/log/mysql1.py`, `Binding`) records `binlog_format=ROW`, `binlog_row_image=FULL`,
  `binlog_row_metadata=FULL`, `binlog_row_value_options` empty, `binlog_transaction_compression=OFF`,
  `gtid_mode=ON`, `enforce_gtid_consistency=ON`, `time_zone=+00:00` and `zero_date_policy=hold`, which must
  hold exactly, and the observed
  `character_set_server` and `lower_case_table_names`. It has no extensions.
- **The digest payload is a canonical record** that the core encodes from the neutral message
  (`core.adapter`). It's never the binlog event. It is a byte grammar borrowed from pgoutput v1, with no
  pgoutput semantics:
  - Insert, Update and Delete: a tag `I`, `U` or `D`, the core-assigned relation id (Int32 on the wire, a
    uint32, never 0: TRUNCATE frames use 0), then the old tuple (`K` or `O`, then TupleData) when there is one, and the new tuple (`N`, then
    TupleData). TupleData is an Int16 column count, then per cell `t` with an Int32 length and UTF-8 bytes,
    `n`, or `u`. No `b`.
  - FULL row images only: every relation's identity is `f`, an update or delete always carries its full old
    image (`O`), and no cell is `u`. The encoder refuses anything else, more than 32767 columns, and a value over
    2^31−1 bytes.
  - Truncate: `T`, an Int32 count, an Int8 options (always 0), then each Int32 relation id.
  - Commit: `C`, flags 0, the Int64 commit and end positions, the Int64 commit time, then the transaction's
    GTID as an Int32 length and its UTF-8 bytes (`uuid:gno`, or `uuid:tag:gno`).
  - No streaming, Type or Origin records.
- **Positions** are an ordered uint64, `(binlog file index << 32) | offset`, for one server identity: an
  ordered position, not an offset. A transaction's commit position is its GTID event's position plus one; its
  end is the position after its XID event.
- **Frames** are format 3's plus `source_txn` (VARCHAR, nullable): the transaction's GTID on every COMMIT frame,
  NULL on EVENT frames. It is the GTID the commit record binds, so every digest is recomputable from the stored
  frames and descriptors alone. A GTID is the server's identity and a sequence number, not row data: column
  exclusion doesn't apply to it. Frame tables carry the schema metadata `format: mysql1`.
- **The spool reads the neutral message** (`Spool.feed_message`) and encodes each record itself; PostgreSQL's
  spool keeps reading the pgoutput-shaped dict (`Spool.feed_decoded`). Both share one event path.
- **A rename** (`Rename`) produces no frame. It takes effect at its transaction's end: the Commit, which is
  always written even with no row change, releases it as (relation id, namespace, name, from_end, seq), `seq`
  ordering the pairs of a multi-pair rename. The name history is recorded with the unit that makes it durable.
- **An `invalid` cell** (`zero_date`, `undecodable_text`: a value the source can't represent exactly) is never
  encoded. In an excluded column it's stored as EXCLUDED, like any excluded value. In any other column, keys and
  old images included, the change is omitted: the log is the wire with that change deleted, and the spool
  records a hold event past the durable prefix only. Ingest writes it as the table's hold in the append whose
  chunks reach past the change's ordinal: a `key_changes` row with the code as `reason`, the first invalid
  column's name as `detail`, `cut_lsn` the unit start and `new_from_lsn` the change's commit (keyed tables: the
  next key version, with the current key). Apply holds the table `needs_resync`; a resync clears it, and so
  does start-from-log on an insert-only table (accepting the missing change).
- **Descriptors** are `descriptor_json` of the neutral Relation (the format-2/3 shape, with `oid` the
  core-assigned relation id), and type ids are in MySQL's namespace.

The golden is `tests/fixtures/mysql1-protocol.json` (`tests/test_mysql1_protocol.py`).
