# Spec: reload the country file while running

Fill in every `FILL IN` first. **Prerequisites:** Flink 2.3 upgrade done (`OwnFileSource` reads
via Flink's native S3 filesystem, no `withFileSystem(...)`); `country-lookup.md` and
`row-processor.md` implemented. `country-lookup.md` applies unless overridden here.

## Goal

A new file uploaded **to the same path** takes effect within one monitor interval: no restart,
rebuild or rename. `OwnFileSource` detects files by modification time, so an overwrite counts as new.

| Event | Result |
|---|---|
| Job start (fresh or restore) | `open()` loads the current file, as in `country-lookup.md` |
| Upload to the same path | source sends a ref; each TaskManager loads the file once |
| Ref for the already-loaded file | no load |
| Load fails while running | keep current lookup, count, log, keep running |
| Load fails in `open()` | job fails |

## Design

```
country-source (OwnFileSource, parallelism 1)
    │  CountryFileRef(path, modificationTime), never file contents
    ▼  .broadcast()   (no state descriptors)
lines ──connect──► CsvToAvroFunction (BroadcastProcessFunction<Line, CountryFileRef, T>)
                       open():                   lookups = new Lookups(CountryLoader.current(uri))
                       processBroadcastElement:  same call; swap lookups if the instance changed
                       processElement:           processor.process(line, lookups, …), unchanged
```

- **Refs are only triggers.** Each TaskManager reads the file via `FileSystem`; polygons never cross
  the network or enter a checkpoint.
- **`CountryLoader.current(uri)` is the only loading logic.** `synchronized`: stat the file; same
  modification time as the cache → return the cached `Country`, else load, cache, return. First
  subtask per TaskManager loads, the rest get the cache. Old refs, repeated refs, restores and
  rollbacks (a restored S3 version gets a new modification time) need no version comparison.
- **No broadcast state.** `open()` always loads the current file. `.broadcast()` takes no
  descriptors (verified on 2.3.0: only a null check from `DataStream.broadcast` to
  `CoBroadcastWithNonKeyedOperator`). Never call `ctx.getBroadcastState(...)`, it throws.
- **The swap is one field.** `processElement` and `processBroadcastElement` run one at a time on the
  same thread, so a row sees the old or the new `Lookups`, never a mix.

## Changes

- Every `profiles/<env>.conf`: `country.monitor-interval = FILL IN` (suggested `10 min`; don't reuse
  the CSVs' per-minute `monitor-interval`). `country.geojson` stays at its fixed path.
- FILL IN: can `OwnFileSource` watch a single object or only a prefix? If only a prefix, give the file
  its own (`s3://…/reference/countries/countries.geojson`): the source watches the prefix,
  `country.geojson` names the file.
- New `runtime/CountryFileRef`: `record CountryFileRef(String path, long modificationTime)`, for logs
  only.
- New `runtime/CountryRefFormat`: non-splittable `BulkFormat<CountryFileRef, FileSourceSplit>`. Its
  reader returns **one** record from the split's `path()` and `fileModificationTime()` and never
  opens the file (`SingletonResultIterator`, like `CorruptTolerantBulkFormat`).
- `runtime/CountryLoader`: `get(uri)` → `current(uri)` as above; add
  `static synchronized long loadedModificationTime()` (0 before the first load). A different URI
  still throws.
- `runtime/Sources`: `forCountry(Configuration)` builds the `OwnFileSource` over `CountryRefFormat`
  with `country.monitor-interval`.
- `runtime/Profile`: `COUNTRY_MONITOR_INTERVAL` + accessor.
- `Job.assemble`, for every stream including snapshot-1: country source with
  `.uid("country-source")`, parallelism 1, `.broadcast()`, `lines.connect(refs).process(...)`.
  Parse-map keeps `uid(id + "-parse-map")`; it has no state, so existing savepoints still restore.
  The new source starts empty.
- `runtime/CsvToAvroFunction`: becomes `BroadcastProcessFunction<Line, CountryFileRef, T>`.
  `processElement` changes only its `Context` type. `processBroadcastElement` calls
  `CountryLoader.current(...)` and replaces `lookups` if the instance differs; it catches load
  failures, counts them, logs them with the ref's path. `RowProcessor` unchanged.
- `runtime/StreamMetrics`: gauge `countryFileModificationTime` (reads
  `CountryLoader.loadedModificationTime()`); counter `countryLoadFailures`, method
  `countryLoadFailed()`.

## Rules

These replace "no new operator, no broadcast state, no reload while running":
- The country source sends refs, never file contents.
- No broadcast or other checkpointed state for the lookup; `open()` is the recovery.
- A load failure while running never fails the job; one in `open()` always does. Otherwise a bad
  upload means a crash loop on the next restart with no good file to fall back on.
- `RowProcessor` and `api/` don't change; reloading lives only in the wrapper.

All other rules of `country-lookup.md` apply.

## Steps

Each is done when its tests and `mvn test` pass.

1. `CountryLoader.current` + `loadedModificationTime`. `CountryLoaderTest` with a temp-dir `file://`
   fixture: unchanged file → same instance; rewritten with new modification time → new instance;
   broken rewrite → throws, old instance still cached; two threads, one change → one load.
2. `CountryFileRef`, `CountryRefFormat` + test: one record per split with its path and time; use a
   split whose file doesn't exist, proving the file is never opened.
3. `CsvToAvroFunction` → `BroadcastProcessFunction`, plus both metrics. Test
   `processBroadcastElement`: changed file → next row gets the new country; broken file → old lookup
   kept, `countryLoadFailures` up.
4. `Sources.forCountry`, `Profile` key + `ProfileTest`, `Job.assemble` wiring. `JobGraphTest` covers
   it once `Sources.forStream` is wired.

## Outside the job

- S3: bucket versioning on.
- Grafana: `countryFileModificationTime` per TaskManager; alert on `countryLoadFailures > 0`.

Yearly update: check the file locally with the library, upload to the same path, watch the gauge
change on every TaskManager. No restart.

Out of scope: reloading anything else, the ClickHouse dictionary alternative.
