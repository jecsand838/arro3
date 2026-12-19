from pathlib import Path
from typing import IO, Literal

import arro3.core as core
import arro3.core.types as types
from typing_extensions import Buffer

from .avro import FingerprintStrategy, SchemaStore

def read_avro(
    file: IO[bytes] | Path | str | Buffer,
    *,
    reader_schema: str | None = None,
    batch_size: int | None = None,
    strings: Literal["owned", "view"] = "owned",
    strict: bool = False,
) -> core.RecordBatchReader:
    """Read an Avro Object Container File (OCF) as Arrow record batches.

    Args:
        file: Input path, binary file object or buffer.
        reader_schema: Optional Avro schema JSON for projection or schema evolution.
            By default, use the writer schema in the file header.
        batch_size: Maximum rows per batch. Defaults to 1024.
        strings: Decode strings as Arrow UTF-8 (`"owned"`) or UTF-8 views (`"view"`).
        strict: Enable stricter checks on Avro unions.
    """

def write_avro(
    data: types.ArrowStreamExportable | types.ArrowArrayExportable,
    file: IO[bytes] | Path | str,
    *,
    compression: Literal["none", "deflate", "snappy", "zstd"] | None = "deflate",
) -> None:
    """Write an Avro Object Container File.

    Uses the Arrow schema's `avro.schema` metadata when present, otherwise
    derives the schema from Arrow. With arrow-avro 60.2 the header is always
    derived. Different field orders or nullability can corrupt the output.

    Args:
        data: Arrow table, record batch or record batch reader to write.
        file: Output path or binary file object.
        compression: Block compression codec. Use `None` or `"none"` for uncompressed data.
    """

def read_avro_stream(
    file: IO[bytes] | Path | str | Buffer,
    *,
    schema_store: SchemaStore,
    reader_schema: str | None = None,
    batch_size: int | None = None,
    strings: Literal["owned", "view"] = "owned",
    strict: bool = False,
    active_fingerprint: int | str | bytes | None = None,
) -> core.RecordBatchReader:
    """Read framed Avro records with one writer fingerprint or ID.

    The reader raises an error if the key changes. For streams with multiple keys,
    use [AvroPushDecoder][arro3.io.avro.AvroPushDecoder]. With arrow-avro
    60.2 a record split across file reads can fail to decode or silently
    duplicate array elements or map entries. Keep input buffers unchanged
    until the reader is exhausted.

    Args:
        file: Input path, binary file object or buffer.
        schema_store: Writer schemas and framing format for the stream.
        reader_schema: Optional Avro schema JSON for projection or schema evolution.
        batch_size: Maximum rows per batch. Defaults to 1024.
        strings: Decode strings as Arrow UTF-8 (`"owned"`) or UTF-8 views (`"view"`).
        strict: Enable stricter checks on Avro unions.
        active_fingerprint: Require this key on every frame. Otherwise the first
            frame selects the key. For an empty stream, supply a key or a store
            containing exactly one schema.
    """

def write_avro_stream(
    data: types.ArrowStreamExportable | types.ArrowArrayExportable,
    file: IO[bytes] | Path | str,
    *,
    fingerprint_strategy: FingerprintStrategy,
    writer_schema: str | None = None,
) -> None:
    """Write an Avro frame for each Arrow row.

    Args:
        data: Arrow table, record batch or record batch reader to write.
        file: Output path or binary file object.
        fingerprint_strategy: Choose `fingerprint.rabin()`, `fingerprint.confluent(id)`
            or `fingerprint.apicurio(id64)` from `arro3.io.avro`.
        writer_schema: Avro record schema JSON matching the input fields.
            If omitted, use the Arrow schema's `avro.schema` metadata or derive
            a schema from Arrow. Required fields must have no nulls. Declare
            nullable nested fields in both schemas. Named union branches must
            use their full Avro names in the same order. For string UUIDs, use a
            16-byte fixed binary field with `logicalType` metadata set to `uuid`.
    """
