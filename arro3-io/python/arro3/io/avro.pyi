from typing import Literal, Never, Self

import arro3.core as core
from typing_extensions import Buffer

class SchemaStore:
    """Map fingerprints or registry IDs to Avro writer schema JSON.

    Choose a store for the stream's framing format. Supply keys as unsigned
    integers, decimal or `0x` strings, or bytes in wire order. Rabin fingerprints
    use little-endian bytes and registry IDs use big-endian bytes.

    Schemas must describe records that the Avro reader can resolve. A failed
    registration leaves the store unchanged. Readers and push decoders take
    a snapshot of the store when created.
    """

    def __new__(cls, _: Never, /) -> Self: ...
    @staticmethod
    def rabin() -> SchemaStore:
        """Create a store for single-object encoding with 64-bit Rabin fingerprints."""
    @staticmethod
    def confluent() -> SchemaStore:
        """Create a store for Confluent frames with 32-bit schema IDs."""
    @staticmethod
    def apicurio() -> SchemaStore:
        """Create a store for Apicurio frames with 64-bit schema IDs."""
    def set(self, key: int | str | bytes, schema_json: str) -> None:
        """Store a writer schema. An existing key cannot be assigned a different schema."""
    def register(self, schema_json: str) -> int:
        """Compute and store the Rabin fingerprint of a schema and return it.

        For registry IDs, use `set` with the ID assigned by the registry.
        """
    def lookup(self, key: int | str | bytes) -> str | None:
        """Return the writer schema JSON or `None` for an unknown key."""
    def fingerprints(self) -> list[int]:
        """Return all registered fingerprints or IDs in unspecified order."""
    @property
    def key_type(self) -> Literal["rabin", "id", "id64"]:
        """The key type used by this store."""

class FingerprintStrategy:
    """Choose the prefix for each record in [write_avro_stream][arro3.io.write_avro_stream].

    Also available as `arro3.io.avro.fingerprint`.
    """

    def __new__(cls, _: Never, /) -> Self: ...
    @staticmethod
    def rabin() -> FingerprintStrategy:
        """Use single-object encoding with the writer schema's Rabin fingerprint."""
    @staticmethod
    def confluent(id: int) -> FingerprintStrategy:
        """Use a Confluent prefix with the given unsigned 32-bit ID."""
    @staticmethod
    def apicurio(id64: int) -> FingerprintStrategy:
        """Use an Apicurio prefix with the given unsigned 64-bit ID."""

fingerprint = FingerprintStrategy

class AvroPushDecoder:
    """Decode chunks of framed Avro data, allowing schema changes between records.

    Call `flush()` until it returns `None` after each push to drain buffered
    input. Each batch contains records with one writer fingerprint or ID.
    At the end of the stream, call `finish()` until it returns `None`.
    Create a new decoder after a decoding error.

    With arrow-avro 60.2, pass whole frames when possible. Splitting a
    record body across calls can cause a decoding error or silently duplicate
    array elements or map entries. A final prefix with no body can go undetected.
    """

    def __init__(
        self,
        *,
        schema_store: SchemaStore,
        reader_schema: str | None = None,
        batch_size: int | None = None,
        strings: Literal["owned", "view"] = "owned",
        strict: bool = False,
        active_fingerprint: int | str | bytes | None = None,
    ) -> None:
        """Configure decoding as for [read_avro_stream][arro3.io.read_avro_stream].

        Here `active_fingerprint` selects the initial schema. Any frame can select
        a different schema in the store. If supplied, `reader_schema` must
        resolve against every writer schema in the store.
        """
    def push(self, data: Buffer) -> int:
        """Accept a chunk and return its byte length. You can reuse the input buffer."""
    def flush(self) -> core.RecordBatch | None:
        """Return up to one batch of complete records, or `None` if more input is needed."""
    def finish(self) -> core.RecordBatch | None:
        """Drain one batch at end of input. Unconsumed trailing bytes raise an error."""
    @property
    def schema(self) -> core.Schema | None:
        """The current Arrow schema or `None` until a writer schema is selected."""
    @property
    def batch_size(self) -> int:
        """The maximum number of rows in a batch."""
    @property
    def capacity(self) -> int:
        """The number of rows that still fit in the current batch."""
    def batch_is_full(self) -> bool:
        """Return whether the batch reached its row limit or a schema change."""
    def batch_is_empty(self) -> bool:
        """Return whether the current batch has no complete records."""
