# Spec: country lookup

Fill in every `FILL IN` first. **Prerequisite:** Flink 2.3 upgrade done (all S3 access via Flink's
native filesystem).

## Goal

If `Geo.classify` is `VALID`, add the position's ISO country code as `country`. Polygons come from a
world GeoJSON in S3, read once per TaskManager at job start and parsed with the user's own
point-in-polygon library. The file changes about yearly: upload + restart, no rebuild. The other
team's job reads `country` and drops its own lookup.

| Position | `country` |
|---|---|
| `VALID`, inside a country | ISO code |
| `VALID`, sea | `null` |
| `MISSING` (ts3/ts4 keep the row) | `null` |
| anything else | already dropped by `Geo` |

Mappers get the lookup as an argument, `map(row, lookups)`. No static or global holder.

Library coordinates: FILL IN. Before planning, answer: is one instance thread-safe (shared by all
subtasks of a TaskManager)? Dependencies (Jackson?)? Java version? Coordinates read as `(lon, lat)`?
Result for no match and for overlapping polygons?

## Changes

- `pom.xml`: add the library to the shaded jar.
- Every `profiles/<env>.conf`: `country.geojson = s3://FILL IN/reference/countries.geojson`. Fixed
  path: profiles are in the jar, a versioned name means a rebuild. Flink's `s3.*` credentials need
  read access.
- New `api/Country`, final and immutable, wraps the parsed polygons:
  `static Country parse(InputStream)` (throws on a bad file); `String of(Geo.Position)`: ISO code,
  or `null` if not `VALID` or no match.
- New `api/Lookups`: `record Lookups(Country country)`, rejects `null`. The only way startup data
  reaches mappers; future lookups become fields here.
- `api/RowMapper`: `Mapped<T> map(CsvRow row, Lookups lookups) throws RowRejectedException`.
  Javadoc: `lookups` is read-only; never store it, or anything from it, in a field.
- New `runtime/CountryLoader`, static only: `static synchronized Country get(String uri)`. The first
  call does `FileSystem.get(uri).open(path)` + `Country.parse` and caches the result; the same URI
  returns the cache (one load per TaskManager). A different URI throws `IllegalStateException`. A
  load failure is thrown, failing the job.
- `runtime/Profile`: `COUNTRY_GEOJSON` + `countryGeojson(Configuration)`, like `objectPrefix`.
- `runtime/CsvToAvroFunction`: new constructor argument `String countryGeojson`; field
  `transient Lookups lookups`, set in `open()` to `new Lookups(CountryLoader.get(countryGeojson))`;
  test seam becomes `initialize(MetricGroup, Lookups)`; call `mapper.map(o.row(), lookups)`.
- `Job.assemble`: pass `Profile.countryGeojson(conf)`.
- `ts-1` … `ts-4.avdl`: `union { null, string } country = null;` (BACKWARD-compatible).
- `Ts1Mapper` … `Ts4Mapper`: `.setCountry(lookups.country().of(pos))`. `Snapshot1Mapper`: signature
  only.
- Tests: a tiny GeoJSON fixture (2–3 simple polygons) in `src/test/resources/`;
  `testing/TestLookups.of()` parses it once. Every test that calls a mapper uses it.

## Rules

- No new operator, no broadcast state, no reload while running.
- No static mutable state in `api/`; the only per-TaskManager cache is `CountryLoader`.
- `api/` and `streams/` never import `runtime/`.
- Sea is not a drop: no new metrics.
- Fresh Avro builder per row. `.avdl`: `//` comments only.

## Steps

Each is done when its tests and `mvn test` pass.

1. `Country`, fixture, `TestLookups`. `CountryTest`: inside → code, outside → `null`, not `VALID` →
   `null`, broken file → `parse` throws.
2. `Lookups` + new `RowMapper` signature, no behaviour change: five mappers (signature only),
   `CsvToAvroFunction` (field, seam, call; `open()` doesn't set `lookups` yet, tests use the seam),
   every test call site (`TestRows.MAPPER`, lambdas in `CsvToAvroFunctionTest`, `ConformanceTest`,
   `Snapshot1MapperTest`). No test changes what it checks.
3. `Profile` key + `ProfileTest`. `CountryLoader` + `CountryLoaderTest` on a `file://` fixture:
   loads, same instance twice, different URI throws, missing file throws. Then `open()` and
   `Job.assemble`.
4. `ts-1` schema + mapper, `Ts1MapperTest`.
5. `ts-2` … `ts-4`, like 4.

If `id-normalization.md` is already implemented, leave the mappers' `Ids` calls alone; only the
signature and the `country` line change.

## Outside the job

- S3: upload the file, turn on bucket versioning for rollback.
- ClickHouse: `country LowCardinality(Nullable(String))` on the ts1–ts4 tables.
- Other team: read `country`, remove their lookup.

Yearly update: check the file locally with the library, upload to the same path, restart every job
with a savepoint by changing `spec.restartNonce` in its FlinkDeployment (the operator recreates all
TaskManagers). Deleting only some pods isn't enough: survivors keep the old file cached.

Out of scope: `country` for snapshot-1, reload while running (`country-reload.md`), the ClickHouse
dictionary alternative.
