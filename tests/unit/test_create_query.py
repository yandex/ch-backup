"""Operations on ClickHouse-generated schema headers."""

import pytest

from ch_backup.clickhouse.ddl import CreateQuery

UUID = "223b4576-76f0-4ed3-976f-46db82af82a9"
INNER_UUID = "fa8ff291-1922-4b7f-afa7-06633d5e16ae"


@pytest.mark.parametrize("old_target", [r"`db\\path`.`a\`b`", '"a""b"."c d"', "_"])
def test_edit_header_preserves_definition(old_target):
    target = r"`new\\db`.`new\`table`"
    body = f" AS SELECT * FROM {old_target} WHERE n = {{n:UInt64}}"
    statement = f"CREATE MATERIALIZED VIEW IF NOT EXISTS {old_target}{body}"
    original = CreateQuery(statement)
    edited = original.with_command("ATTACH").with_uuid_if_missing(UUID)
    assert edited.sql(target=target) == (
        f"ATTACH MATERIALIZED VIEW IF NOT EXISTS {target} UUID '{UUID}'{body}"
    )
    assert original.sql() == statement


def test_existing_uuid_is_preserved():
    statement = f"ATTACH TABLE db.t UUID '{UUID}' (n UInt8) ENGINE = Memory"
    assert CreateQuery(statement).with_uuid_if_missing(INNER_UUID).sql() == statement


def test_inner_uuid_is_distinct_from_view_uuid():
    body = f" TO INNER UUID '{INNER_UUID}' AS SELECT 1"
    query = CreateQuery("CREATE MATERIALIZED VIEW db.v" + body)
    assert query.with_uuid_if_missing(UUID, inner_uuid=UUID).sql() == (
        f"CREATE MATERIALIZED VIEW db.v UUID '{UUID}'" + body
    )


def test_insert_both_uuids_without_changing_select():
    body = f" AS SELECT 'UUID' AS label, toUUID('{INNER_UUID}') AS id"
    query = CreateQuery("CREATE MATERIALIZED VIEW db.v" + body)
    assert query.with_uuid_if_missing(UUID, inner_uuid=INNER_UUID).sql() == (
        f"CREATE MATERIALIZED VIEW db.v UUID '{UUID}' TO INNER UUID '{INNER_UUID}'"
        + body
    )
