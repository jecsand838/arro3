import pytest
from arro3.io.avro import SchemaStore, fingerprint

from .avro_helpers import KnownAvroFailure, assert_avro_result

SCHEMA = '{"type":"record","name":"Event","fields":[{"name":"x","type":"long"}]}'


def test_rabin_registration():
    store = SchemaStore.rabin()
    assert store.key_type == "rabin"
    # CRC-64-AVRO of the parsing canonical form of SCHEMA.
    key = store.register(SCHEMA)
    assert key == 0x456D753DC726C698
    assert store.register(SCHEMA) == key
    assert store.fingerprints() == [key]
    assert store.lookup(key.to_bytes(8, "little")) == SCHEMA


@pytest.mark.parametrize(
    "factory,key_type,key,width",
    [
        (SchemaStore.confluent, "id", 0xFEDCBA98, 4),
        (SchemaStore.apicurio, "id64", 0xFEDCBA9876543210, 8),
    ],
)
def test_registry_keys(factory, key_type, key, width):
    store = factory()
    assert store.key_type == key_type
    assert store.lookup(key) is None
    store.set(key.to_bytes(width, "big"), SCHEMA)
    assert store.lookup(str(key)) == SCHEMA
    assert store.lookup(hex(key)) == SCHEMA
    assert store.fingerprints() == [key]
    with pytest.raises(ValueError, match="set"):
        store.register(SCHEMA)
    with pytest.raises(ValueError, match="collision"):
        store.set(key, SCHEMA.replace("long", "int"))
    assert store.lookup(key) == SCHEMA


@pytest.mark.parametrize(
    "factory,strategy,width",
    [
        (SchemaStore.confluent, fingerprint.confluent, 4),
        (SchemaStore.apicurio, fingerprint.apicurio, 8),
    ],
)
def test_registry_key_bounds(factory, strategy, width):
    store = factory()
    for key in (-1, 1 << (width * 8)):
        with pytest.raises(OverflowError):
            store.set(key, SCHEMA)
        with pytest.raises(OverflowError):
            strategy(key)
    with pytest.raises(ValueError):
        store.lookup(bytes(width - 1))
    with pytest.raises(ValueError):
        store.lookup("0xz")


def test_invalid_schema_does_not_populate_store():
    store = SchemaStore.confluent()
    with pytest.raises(ValueError, match="JSON"):
        store.set(1, "{")
    assert store.fingerprints() == []
    with pytest.raises(ValueError, match="JSON"):
        SchemaStore.rabin().register("{")


def test_unresolved_type_does_not_reserve_key():
    invalid = SCHEMA.replace('"long"', '"Missing"')
    store = SchemaStore.confluent()
    with pytest.raises(ValueError, match="Missing"):
        store.set(7, invalid)
    store.set(7, SCHEMA)
    assert store.lookup(7) == SCHEMA

    store = SchemaStore.rabin()
    with pytest.raises(ValueError, match="Missing"):
        store.register(invalid)
    assert store.fingerprints() == []


@pytest.mark.xfail(
    strict=True,
    raises=KnownAvroFailure,
    reason="arrow-avro 60.2 fingerprints the empty namespace differently",
)
def test_empty_namespace_fingerprint():
    explicit = SCHEMA.replace('"name":"Event"', '"name":"Event","namespace":""')
    assert_avro_result(
        SchemaStore.rabin().register(explicit),
        0x456D753DC726C698,
        known_failure=0x5D8BE649ACE391B7,
    )
