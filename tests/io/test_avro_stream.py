from io import BytesIO

import pyarrow as pa
import pytest
from arro3.core import RecordBatch, RecordBatchReader
from arro3.io import read_avro_stream, write_avro_stream
from arro3.io.avro import AvroPushDecoder, SchemaStore, fingerprint

LONG = '{"type":"record","name":"Event","fields":[{"name":"x","type":"long"}]}'
PAIR = '{"type":"record","name":"Event","fields":[{"name":"x","type":"long"},{"name":"s","type":"string"}]}'
HEADER = b"\x00\x00\x00\x00\x07"
# Confluent ID 7, long 300 and the UTF-8 string "abc".
ROW = HEADER + b"\xd8\x04\x06abc"


def store_for_pair():
    store = SchemaStore.confluent()
    store.set(7, PAIR)
    return store


@pytest.mark.parametrize(
    "mode, key",
    [("rabin", None), ("confluent", 7), ("apicurio", 7_000_000_000_001)],
)
def test_framed_round_trip(mode, key):
    store = getattr(SchemaStore, mode)()
    if key is None:
        key = store.register(LONG)
        strategy = fingerprint.rabin()
    else:
        store.set(key, LONG)
        strategy = getattr(fingerprint, mode)(key)
    data = pa.table(
        {"x": [0, -1, 300, 4, 5]},
        schema=pa.schema([pa.field("x", pa.int64(), nullable=False)]),
    )
    file = BytesIO()
    write_avro_stream(
        data.to_reader(2), file, fingerprint_strategy=strategy, writer_schema=LONG
    )
    frames = file.getvalue()

    reader = read_avro_stream(frames, schema_store=store, batch_size=2)
    assert isinstance(reader, RecordBatchReader)
    assert pa.schema(reader.schema) == data.schema
    batches = [pa.record_batch(b) for b in reader]
    assert [len(b) for b in batches] == [2, 2, 1]
    assert pa.Table.from_batches(batches) == data

    decoder = AvroPushDecoder(schema_store=store, batch_size=2)
    assert decoder.batch_is_empty()
    assert decoder.capacity == decoder.batch_size == 2
    assert decoder.push(memoryview(frames)) == len(frames)
    assert decoder.batch_is_full()
    assert decoder.capacity == 0
    assert [pa.record_batch(b) for b in iter(decoder.flush, None)] == batches
    assert decoder.finish() is None


def test_push_every_split():
    frames = ROW * 2
    for i in range(len(frames) + 1):
        decoder = AvroPushDecoder(schema_store=store_for_pair())
        rows = []
        for chunk in (frames[:i], frames[i:]):
            assert decoder.push(chunk) == len(chunk)
            while (batch := decoder.flush()) is not None:
                assert isinstance(batch, RecordBatch)
                rows.extend(pa.record_batch(batch).to_pylist())
        assert decoder.finish() is None
        assert rows == [{"x": 300, "s": "abc"}] * 2


def test_schema_changes():
    store = store_for_pair()
    store.set(8, LONG)
    frames = ROW + b"\x00\x00\x00\x00\x08\x02" + ROW
    decoder = AvroPushDecoder(schema_store=store)
    assert decoder.schema is None
    decoder.push(frames)
    assert decoder.batch_is_full()
    assert decoder.capacity == 0
    assert pa.schema(decoder.schema).names == ["x", "s"]
    batches = [pa.record_batch(b).to_pylist() for b in iter(decoder.finish, None)]
    assert batches == [[{"x": 300, "s": "abc"}], [{"x": 1}], [{"x": 300, "s": "abc"}]]

    reader = read_avro_stream(frames, schema_store=store)
    assert pa.schema(reader.schema).names == ["x", "s"]
    with pytest.raises(Exception, match="AvroPushDecoder"):
        reader.read_all()


def test_change_id_same_schema():
    store = store_for_pair()
    store.set(8, PAIR)
    frames = ROW + ROW.replace(HEADER, b"\x00\x00\x00\x00\x08")
    reader = read_avro_stream(frames, schema_store=store, batch_size=1)
    assert reader.read_next_batch().num_rows == 1
    with pytest.raises(Exception, match="AvroPushDecoder"):
        reader.read_next_batch()


def test_short_reads_and_view():
    class SlowFile(BytesIO):
        def read(self, n=-1):
            return super().read(1)

    file = SlowFile(ROW * 3)
    reader = read_avro_stream(
        file, schema_store=store_for_pair(), strings="view", batch_size=2
    )
    assert file.tell() < len(ROW) * 3
    batch = pa.record_batch(reader.read_next_batch())
    assert file.tell() == len(ROW) * 2
    assert batch.column("s").type == pa.string_view()
    assert batch.to_pylist() == [{"x": 300, "s": "abc"}] * 2
    assert reader.read_next_batch().num_rows == 1


def test_reader_schema_and_snapshot():
    store = store_for_pair()
    reader = read_avro_stream(ROW, schema_store=store, reader_schema=LONG, strict=True)
    assert pa.table(reader).to_pydict() == {"x": [300]}
    decoder = AvroPushDecoder(schema_store=store)
    store.set(8, LONG)
    with pytest.raises(Exception, match="8"):
        decoder.push(b"\x00\x00\x00\x00\x08\x02")


@pytest.mark.parametrize("size", range(1, len(ROW)))
def test_truncated_frame(size):
    frames = ROW + ROW[:size]
    store = store_for_pair()
    with pytest.raises(Exception, match="[Tt]runcated"):
        read_avro_stream(frames, schema_store=store).read_all()
    decoder = AvroPushDecoder(schema_store=store)
    decoder.push(frames)
    assert decoder.flush().num_rows == 1
    with pytest.raises(Exception, match="[Tt]runcated"):
        decoder.finish()


def test_empty_stream_and_bad_keys():
    store = store_for_pair()
    assert read_avro_stream(b"", schema_store=store).read_all().num_rows == 0
    store.set(8, LONG)
    with pytest.raises(Exception, match="active_fingerprint"):
        read_avro_stream(b"", schema_store=store)
    reader = read_avro_stream(b"", schema_store=store, active_fingerprint=8)
    assert pa.schema(reader.schema).names == ["x"]
    with pytest.raises(Exception, match="fingerprint"):
        read_avro_stream(ROW, schema_store=store, active_fingerprint=8).read_all()
    with pytest.raises(Exception, match="magic"):
        read_avro_stream(b"bad framing", schema_store=store).read_all()
    with pytest.raises(Exception, match="9"):
        read_avro_stream(b"\x00\x00\x00\x00\x09\x02", schema_store=store).read_all()
    with pytest.raises(ValueError, match="batch_size"):
        AvroPushDecoder(schema_store=store, batch_size=0)


def test_unknown_key_terminates_reader():
    reader = read_avro_stream(
        b"\x00\x00\x00\x00\x09\x00", schema_store=store_for_pair()
    )
    with pytest.raises(Exception, match="9"):
        reader.read_next_batch()
    with pytest.raises(StopIteration):
        reader.read_next_batch()


def test_large_record():
    text = "🦀" * 20_000
    table = pa.table({"x": [-826], "s": [text]})
    file = BytesIO()
    write_avro_stream(
        table, file, fingerprint_strategy=fingerprint.confluent(7), writer_schema=PAIR
    )
    frames = file.getvalue()
    assert (
        pa.table(read_avro_stream(frames, schema_store=store_for_pair())).to_pylist()
        == table.to_pylist()
    )
    decoder = AvroPushDecoder(schema_store=store_for_pair())
    for pos in range(0, len(frames), 5000):
        decoder.push(frames[pos : pos + 5000])
    assert pa.record_batch(decoder.finish()).to_pylist() == table.to_pylist()


def test_decoder_after_bad_datum():
    decoder = AvroPushDecoder(schema_store=store_for_pair())
    # A negative string length after a complete row and the next row's first field.
    with pytest.raises(Exception, match="offset overflow"):
        decoder.push(ROW + HEADER + b"\x02\x01")
    with pytest.raises(Exception, match="failed"):
        decoder.flush()


def test_derived_stream_schema():
    store = SchemaStore.confluent()
    store.set(7, LONG.replace('"long"', '["null","long"]'))
    table = pa.table({"x": [1, None]})
    file = BytesIO()
    write_avro_stream(table, file, fingerprint_strategy=fingerprint.confluent(7))
    assert pa.table(read_avro_stream(file.getvalue(), schema_store=store)) == table


def test_invalid_utf8_during_flush():
    decoder = AvroPushDecoder(schema_store=store_for_pair())
    decoder.push(HEADER + b"\x02\x02\xff")
    with pytest.raises(Exception, match="(?i)utf"):
        decoder.flush()
    with pytest.raises(Exception, match="failed"):
        decoder.finish()


def test_nested_record_names_and_field_order():
    schema = """{"type":"record","name":"Outer","fields":[
        {"name":"items","type":{"type":"array","items":["null",
            {"type":"record","name":"Item","fields":[
                {"name":"b","type":["null","string"]},
                {"name":"a","type":["null","long"]}
            ]}
        ]}}
    ]}"""
    store = SchemaStore.rabin()
    store.register(schema)
    table = pa.table({"items": [[{"a": 42, "b": "text"}, None]]})
    file = BytesIO()
    write_avro_stream(
        table, file, fingerprint_strategy=fingerprint.rabin(), writer_schema=schema
    )
    assert (
        pa.table(read_avro_stream(file.getvalue(), schema_store=store)).to_pylist()
        == table.to_pylist()
    )
