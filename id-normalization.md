# Spec: id normalization

Fill in every `FILL IN` before handing this out.

## Goal

`k1` is an id type, `k2` its value. Map columns hold more ids: key = type, value = value. The rule
table maps each type to targets in priority order; the first target the library accepts wins, and
both type and value are replaced by the result. All logic lives in `api/Ids.java`; mappers only
call it. Main pair and map columns are normalized independently.

| Case | Main pair | Map entry (row is still written) |
|---|---|---|
| a target is accepted | replace type and value | replace key and value |
| type has empty list | drop row, `id-type-excluded` | remove entry, count |
| type not in table | reject row (DLQ), `id-type-unknown` | remove entry, count, DLQ reason `map-id-type-unknown` |
| no target accepted | reject row (DLQ), `id-no-match` | remove entry, count |
| entries collide on a target | — | remove all of them, count |

Library call (already in `pom.xml`): FILL IN — signature, and what "not possible" returns.

## Changes

New in `api/`:
- `IdRules`: `Map<String, List<String>> TARGETS`; `List.of()` = excluded. Contents: FILL IN.
- `IdRemoval`: enum `ID_TYPE_EXCLUDED, ID_TYPE_UNKNOWN, ID_NO_MATCH, ID_COLLISION`, `label()` as in `DropReason`.
- `Ids` (static only): records `Id(type, value)`, `Removal(IdRemoval reason, String type)`,
  `CleanMap(Map<String,String> map, List<Removal> removals)`, and
  - `Optional<Id> resolve(CsvRow row, String typeCol, String valueCol) throws RowRejectedException`:
    reads via `Cols.reqString`; empty = excluded; rejects with `ID_TYPE_UNKNOWN` / `ID_NO_MATCH`.
  - `CleanMap normalize(Map<String,String> entries)`: null → empty; keeps order; never throws.

Changed:
- `RejectReason` + `ID_TYPE_UNKNOWN`, `ID_NO_MATCH`; `DropReason` + `ID_TYPE_EXCLUDED`.
- `Mapped.Record` gets `List<Ids.Removal> removals`; `Mapped.of(record)` = empty list; add `Mapped.of(record, removals)`.
- `StreamMetrics`: counter `mapEntriesRemoved{reason}` per `IdRemoval` via `byReason`, method `mapEntryRemoved(reason)`.
- `CsvToAvroFunction`: after emitting a record, count each removal; for `ID_TYPE_UNKNOWN` also
  write a DLQ entry with reason `"map-" + label()` via `dlqEntry`.
- All five `.avdl`: add map columns as `map<string> <name> = {};`. Columns per stream: FILL IN.
- All five mappers:

```java
Optional<Ids.Id> id = Ids.resolve(row, "k1", "k2");
if (id.isEmpty()) return Mapped.drop(DropReason.ID_TYPE_EXCLUDED);
Ids.CleanMap attrs = Ids.normalize(/* FILL IN: map parser call */);
// builder: .setK1(id.get().type()).setK2(id.get().value()).setAttrs(attrs.map())
return Mapped.of(record, attrs.removals());   // several map columns: concatenate removals
```

## Rules

- Every line still increments exactly one row counter; `mapEntriesRemoved` is extra.
- Fresh Avro builder per row, never cached.
- `.avdl`: `//` comments only.
- `api/` and `streams/` never import `runtime/`.
- Don't touch `pom.xml`, `k8s/`, `profiles/`, `dlq.avdl`, `RowHash`; `row_hash` excludes ids and maps.

## Steps

Each is done when its tests and `mvn test` pass.

1. `IdRules`, `IdRemoval`, `Ids.resolve`, reasons. `IdsTest`: each main-pair case, plus "second
   target wins". Example values: FILL IN.
2. `ts-1` schema + mapper, `Ts1MapperTest`.
3. Maps: `Ids.normalize`, `Mapped`, `StreamMetrics`, `CsvToAvroFunction`. Tests: each map case
   incl. a three-way collision (`IdsTest`); unknown key → record + one DLQ entry + counter, other
   reasons no DLQ (`CsvToAvroFunctionTest`); four counters at zero (`StreamMetricsTest`).
4. Remaining four streams, like step 2.

Out of scope: new operators, config keys, DLQ schema changes, id values as metric labels.
