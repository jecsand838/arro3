# Avro

## Object Container Files

Avro Object Container Files (OCF) include the writer schema in the header. Use
`read_avro` to iterate over Arrow batches or call `read_all()` to build a table.
Both OCF and framed I/O accept paths and binary file objects without seeking.
The readers also accept contiguous byte buffers such as `bytes` and `memoryview`.
Keep the buffer unchanged until iteration ends.

```python
from io import BytesIO

from arro3.core import Array, DataType, Table
from arro3.io import read_avro, write_avro

table = Table({"x": Array([1, None, 3], DataType.int64())})
output = BytesIO()
write_avro(table, output, compression="zstd")
reader = read_avro(output.getvalue(), batch_size=2)
assert reader.read_all()["x"].to_pylist() == [1, None, 3]
```

The OCF writer passes the Arrow schema's `avro.schema` metadata to `arrow-avro`
when present. Otherwise it derives the schema from the Arrow fields. Use unique
Avro field names and give all-null columns a concrete type such as
`DataType.int64()`. A round trip can widen a numeric type.

**OCF data integrity warning for arrow-avro 60.2.** The native writer uses
embedded JSON for the data but derives the file header from the Arrow fields.
Differences in field order or nullability can silently swap values or make the
file unreadable. A reader can stall on a mismatched header. The writer accepts
records with no fields, but the native reader skips blocks with zero data bytes.

::: arro3.io.read_avro
::: arro3.io.write_avro

## Framed streams

Each frame carries a schema fingerprint or ID. Supply the corresponding Avro
record schema JSON in a `SchemaStore`. Your application looks up any registry IDs
and schemas it needs before creating the reader. The store checks that the
native reader can resolve each record before saving it.

| Format | Store | Register a schema | Writer strategy |
| --- | --- | --- | --- |
| Single-object encoding (SOE) | `SchemaStore.rabin()` | `store.register(schema)` | `fingerprint.rabin()` |
| Confluent | `SchemaStore.confluent()` | `store.set(7, schema)` | `fingerprint.confluent(7)` |
| Apicurio | `SchemaStore.apicurio()` | `store.set(7_000_000_000_001, schema)` | `fingerprint.apicurio(7_000_000_000_001)` |

A registry ID sets the prefix on each record. Pass the registered JSON as
`writer_schema` so that the encoding matches the schema stored under that ID.
For SOE, pass the same JSON to `store.register` and `write_avro_stream` so
the record name and fingerprint agree. For unions, keep branches in the same
order and use the full Avro names of named branches as Arrow child names.
Arrow fields can be nullable even when Avro requires a value. The writer checks
the values that are present, including nested fields of non-null parents.
Null values in a dense union must select the null branch.
The example uses a Confluent ID of 7.

```python
from io import BytesIO

from arro3.core import Array, DataType, Table
from arro3.io import read_avro_stream, write_avro_stream
from arro3.io.avro import SchemaStore, fingerprint

schema = """{
    "type": "record", "name": "Event",
    "fields": [{"name": "x", "type": ["null", "long"]}]
}"""
store = SchemaStore.confluent()
store.set(7, schema)
output = BytesIO()
write_avro_stream(
    Table({"x": Array([1, None, 3], DataType.int64())}),
    output,
    fingerprint_strategy=fingerprint.confluent(7),
    writer_schema=schema,
)
frames = output.getvalue()
reader = read_avro_stream(frames, schema_store=store)
assert reader.read_all()["x"].to_pylist() == [1, None, 3]
```

The stream reader uses one writer fingerprint or ID throughout. Use
`reader_schema` to select fields or supply defaults for new fields.
For example, the same frames can be read with an added field.

```python
import json

updated = json.loads(schema)
updated["fields"].append({"name": "source", "type": "string", "default": "web"})
reader = read_avro_stream(frames, schema_store=store, reader_schema=json.dumps(updated))
assert reader.read_all()["source"].to_pylist() == ["web"] * 3
```

::: arro3.io.read_avro_stream
::: arro3.io.write_avro_stream
::: arro3.io.avro.SchemaStore
::: arro3.io.avro.FingerprintStrategy

## Incremental decoding

Use `AvroPushDecoder` when chunks arrive over time or the writer schema can
change. The decoder retains unconsumed bytes between calls. Here the first
chunk contains just three bytes of the Confluent header from the previous example.

```python
from arro3.io.avro import AvroPushDecoder

decoder = AvroPushDecoder(schema_store=store)
for chunk in (frames[:3], frames[3:]):
    decoder.push(chunk)
    while (batch := decoder.flush()) is not None:
        print(batch)
while (batch := decoder.finish()) is not None:
    print(batch)
```

::: arro3.io.avro.AvroPushDecoder

## Known limitations in `arrow-avro` 60.2

- Splitting a frame across file reads or calls to `push` can silently duplicate
  array elements or map entries. Other splits can cause decoding errors.
  Pass whole frames or a contiguous input buffer when available.
- A trailing frame prefix with no body or an incomplete final OCF block
  can appear to be a clean end of input. Records whose entire encoding
  occupies zero bytes can be lost.
- Sliced run-end encoded arrays and sliced Boolean children of lists and maps
  can be written with incorrect values. Nested nullable run-end encoded values
  can acquire an extra union tag.
- An Arrow field tagged `logicalType=uuid` can produce a string even under a
  fixed UUID schema. Quoted UUID metadata can produce a string header with a
  binary payload. Avoid custom Avro properties named `avro.name` because
  the reader uses that key to identify named types such as fixed UUIDs.
- Avro writes can discard submicrosecond precision in Arrow `time64[ns]`
  values and return Arrow durations as integers.
- An explicit empty namespace can change an SOE fingerprint. Generated
  record names can be invalid or repeated when derived from Arrow metadata.
- Use `strings="owned"` for schema evolution from Avro bytes to strings.
  The native reader can return a type mismatch with `strings="view"`.
