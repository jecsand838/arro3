from os import PathLike
from typing import Literal, Protocol

import arro3.core as core
import arro3.core.types as types
from typing_extensions import Buffer

from .avro import FingerprintStrategy, SchemaStore

class _Reader(Protocol):
    def read(self, size: int, /) -> bytes: ...

class _Writer(Protocol):
    def write(self, data: bytes, /) -> int: ...
    def flush(self) -> None: ...

def read_avro(
    file: _Reader | PathLike[str] | str | Buffer,
    *,
    reader_schema: str | None = None,
    batch_size: int | None = None,
    strings: Literal["owned", "view"] = "owned",
    strict: bool = False,
) -> core.RecordBatchReader:
    """Read an Avro Object Container File (OCF) as Arrow record batches.

    Args:
        file: Input path, binary file object or contiguous byte buffer.
            Keep the buffer unchanged until the reader is exhausted.
        reader_schema: Optional Avro schema JSON for projection or schema evolution.
            By default, use the writer schema in the file header.
        batch_size: Maximum rows per batch. Defaults to 1024.
        strings: Decode strings as Arrow UTF-8 (`"owned"`) or UTF-8 views (`"view"`).
        strict: Enable stricter checks on Avro unions.
    """

def write_avro(
    data: types.ArrowStreamExportable | types.ArrowArrayExportable,
    file: _Writer | PathLike[str] | str,
    *,
    compression: Literal["none", "deflate", "snappy", "zstd"] | None = "deflate",
) -> None:
    """Write an Avro Object Container File.

    Uses the Arrow schema's `avro.schema` metadata when present, otherwise
    derives the schema from Arrow. With arrow-avro 60.2 the header is always
    derived. Different field orders, nullability or encodings can corrupt the output.

    Args:
        data: Arrow table, record batch or record batch reader to write.
        file: Output path or binary file object.
        compression: Block compression codec. Use `None` or `"none"` for uncompressed data.
    """

def read_avro_stream(
    file: _Reader | PathLike[str] | str | Buffer,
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
        file: Input path, binary file object or contiguous byte buffer.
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
    file: _Writer | PathLike[str] | str,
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
            a schema from Arrow. An Avro `long` accepts narrower Arrow integers.
            Required fields may be nullable in Arrow if their values are present.
            Named union branches must use their full Avro names in the same
            order. For string UUIDs, use a 16-byte fixed binary field with
            `logicalType` metadata set to `uuid`.
    """
