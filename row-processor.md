# Spec: move the row logic out of CsvToAvroFunction

Refactor, no behaviour change. **Prerequisite:** `country-lookup.md` implemented. Prepares
`country-reload.md`; nothing visible changes on its own.

## Goal

`CsvToAvroFunction` becomes a thin Flink wrapper. All per-line work (parse, map, emit/drop/reject,
metrics, DLQ entries, logging) moves to a plain-Java class with no Flink types. Flink-side changes
(e.g. a second input) then don't touch row logic, and row logic is tested without `Context` or
`Collector`.

## Changes

- New `runtime/RowProcessor<T extends SpecificRecordBase>`: final, not `Serializable`, built in
  `open()`.
  - Constructor `(String streamId, LineParser parser, RowMapper<T> mapper, StreamMetrics metrics)`.
  - `void process(Line line, Lookups lookups, Output<T> out)`: today's `processElement` body, every
    branch, metric call, log message and comment copied as is, including `default -> throw` and its
    comment. `rejected(...)` and `dlqEntry(...)` move along.
  - Nested `interface Output<T> { void record(T record); void dlq(DlqEntry entry); }`.
  - Class javadoc takes over the "every line ends in exactly one place and increments exactly one
    counter" contract.
- `runtime/CsvToAvroFunction`: constructor and serializable fields unchanged. `open()` and
  `initialize(MetricGroup, Lookups)` also build the `RowProcessor` (transient field).
  `processElement` is one call, `processor.process(line, lookups, new RowProcessor.Output<>() {…})`:
  `record` → `out.collect`, `dlq` → `ctx.output(dlqTag, …)`. A new adapter per call is fine. Javadoc:
  the Flink wrapper; contract is on `RowProcessor`.

If `id-normalization.md` is implemented, its removal counting and `map-…` DLQ entries move to
`RowProcessor` unchanged.

## Rules

- Only move code: no branch, metric, log message, DLQ field or exception changes.
- `RowProcessor` imports nothing from `org.apache.flink`, only `StreamMetrics`.
- No new operator, no `Job` or uid change.

## Steps

Each is done when its tests and `mvn test` pass.

1. `RowProcessor` + `RowProcessorTest`: move every `CsvToAvroFunctionTest` case with its assertions;
   a recording `Output` replaces `Collector` and `Context`; metrics still via
   `RecordingMetricGroup`. `CsvToAvroFunction` is untouched, both test classes pass.
2. `CsvToAvroFunction` becomes the wrapper. `CsvToAvroFunctionTest` keeps two wrapper cases: a valid
   line reaches the `Collector`; a rejected line reaches `ctx.output(dlqTag, …)`.
