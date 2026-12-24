"""Merge a Spark DataFrame into an Iceberg table using its table definition."""

from __future__ import annotations

from dataclasses import replace
from uuid import uuid4

from commons.datamodel.definitions import TableDefinition
from pyspark.sql import DataFrame

SPARK_CATALOG = "iceberg_catalog"
DEFAULT_NAMESPACE = "modeled"


def _quote_identifier(identifier: str) -> str:
    """Quote one Spark SQL identifier."""
    return f"`{identifier.replace('`', '``')}`"


def _qualified_table(namespace: str, table_name: str, catalog: str) -> str:
    if not namespace or any(not part for part in namespace.split(".")):
        raise ValueError("namespace must contain non-empty identifier parts")
    qualified_namespace = ".".join(
        _quote_identifier(part) for part in namespace.split(".")
    )
    return (
        f"{_quote_identifier(catalog)}."
        f"{qualified_namespace}.{_quote_identifier(table_name)}"
    )


def build_merge_sql(
    definition: TableDefinition,
    source_view: str,
    namespace: str = DEFAULT_NAMESPACE,
    catalog: str = SPARK_CATALOG,
) -> str:
    """Build a MERGE statement using the definition's business key and columns."""
    if not definition.business_key:
        raise ValueError(f"Table {definition.name!r} needs a business key for MERGE")

    column_names = tuple(column.name for column in definition.columns)
    unknown_keys = set(definition.business_key) - set(column_names)
    if unknown_keys:
        raise ValueError(
            "Business key contains unknown columns: " + ", ".join(sorted(unknown_keys))
        )

    match_condition = " AND ".join(
        f"{_quote_identifier('target')}.{_quote_identifier(name)} = "
        f"{_quote_identifier('source')}.{_quote_identifier(name)}"
        for name in definition.business_key
    )

    non_key_columns = [
        name for name in column_names if name not in definition.business_key
    ]
    matched_clause = ""
    if non_key_columns:
        assignments = ", ".join(
            f"{_quote_identifier('target')}.{_quote_identifier(name)} = "
            f"{_quote_identifier('source')}.{_quote_identifier(name)}"
            for name in non_key_columns
        )
        matched_clause = f" WHEN MATCHED THEN UPDATE SET {assignments}"

    insert_columns = ", ".join(_quote_identifier(name) for name in column_names)
    insert_values = ", ".join(
        f"{_quote_identifier('source')}.{_quote_identifier(name)}"
        for name in column_names
    )

    return (
        f"MERGE INTO {_qualified_table(namespace, definition.name, catalog)} "
        f"AS {_quote_identifier('target')} "
        f"USING {_quote_identifier(source_view)} AS {_quote_identifier('source')} "
        f"ON {match_condition}"
        f"{matched_clause} "
        f"WHEN NOT MATCHED THEN INSERT ({insert_columns}) "
        f"VALUES ({insert_values})"
    )


def _build_replace_groups_sql(
    definition: TableDefinition,
    source_view: str,
    namespace: str,
    catalog: str,
) -> tuple[str, str]:
    """Build statements that replace every target row for source business keys."""
    if not definition.business_key:
        raise ValueError(f"Table {definition.name!r} needs a business key for MERGE")
    column_names = tuple(column.name for column in definition.columns)
    unknown_keys = set(definition.business_key) - set(column_names)
    if unknown_keys:
        raise ValueError(
            "Business key contains unknown columns: " + ", ".join(sorted(unknown_keys))
        )

    target = _qualified_table(namespace, definition.name, catalog)
    source = _quote_identifier(source_view)
    key_columns = ", ".join(_quote_identifier(name) for name in definition.business_key)
    match_condition = " AND ".join(
        f"{_quote_identifier('target')}.{_quote_identifier(name)} <=> "
        f"{_quote_identifier('source')}.{_quote_identifier(name)}"
        for name in definition.business_key
    )
    delete_statement = (
        f"MERGE INTO {target} AS {_quote_identifier('target')} "
        f"USING (SELECT DISTINCT {key_columns} FROM {source}) "
        f"AS {_quote_identifier('source')} "
        f"ON {match_condition} WHEN MATCHED THEN DELETE"
    )
    quoted_columns = ", ".join(_quote_identifier(name) for name in column_names)
    insert_statement = (
        f"INSERT INTO {target} ({quoted_columns}) SELECT {quoted_columns} FROM {source}"
    )
    return delete_statement, insert_statement


def _build_matching_rows_sql(
    definition: TableDefinition,
    source_view: str,
    namespace: str,
    catalog: str,
) -> str:
    """Check whether any source business key currently exists in the target."""
    target = _qualified_table(namespace, definition.name, catalog)
    source = _quote_identifier(source_view)
    match_condition = " AND ".join(
        f"{_quote_identifier('target')}.{_quote_identifier(name)} <=> "
        f"{_quote_identifier('source')}.{_quote_identifier(name)}"
        for name in definition.business_key
    )
    key_columns = ", ".join(_quote_identifier(name) for name in definition.business_key)
    return (
        f"SELECT 1 FROM {target} AS {_quote_identifier('target')} "
        f"INNER JOIN (SELECT DISTINCT {key_columns} FROM {source}) "
        f"AS {_quote_identifier('source')} ON {match_condition} LIMIT 1"
    )


def _latest_snapshot(spark, table: str) -> tuple[int, int] | None:
    """Return the latest Iceberg snapshot ID and its added delete-file count."""
    rows = spark.sql(
        f"SELECT snapshot_id, "
        "summary['added-delete-files'] AS added_delete_files "
        f"FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    if not rows:
        return None
    snapshot = rows[0].asDict()
    delete_files = snapshot.get("added_delete_files")
    return (
        snapshot["snapshot_id"],
        int(delete_files) if delete_files is not None else 0,
    )


def _build_merge_on_read_sql(table: str) -> str:
    """Configure Iceberg to retain row-level deletes as delete files."""
    return (
        f"ALTER TABLE {table} SET TBLPROPERTIES ("
        "'write.merge.mode' = 'merge-on-read', "
        "'write.delete.mode' = 'merge-on-read')"
    )


def merge_dataframe(
    dataframe: DataFrame,
    definition: TableDefinition,
    namespace: str = DEFAULT_NAMESPACE,
    catalog: str = SPARK_CATALOG,
    *,
    replace_keys: DataFrame | None = None,
) -> DataFrame:
    """Replace target business-key groups and insert the supplied rows.

    ``replace_keys`` may include groups with no output rows, so reruns can remove
    stale data. Its columns define a non-empty subset of the table business key;
    source groups are always included in the replacement scope.
    """
    missing_columns = {column.name for column in definition.columns} - set(
        dataframe.columns
    )
    if missing_columns:
        raise ValueError(
            "DataFrame is missing table columns: " + ", ".join(sorted(missing_columns))
        )

    source_view = f"__etl_merge_source_{uuid4().hex}"
    delete_statement, insert_statement = _build_replace_groups_sql(
        definition, source_view, namespace, catalog
    )
    key_definition = definition
    keys_view = source_view
    if replace_keys is not None:
        key_columns = tuple(replace_keys.columns)
        if not key_columns or not set(key_columns).issubset(definition.business_key):
            raise ValueError(
                "replace_keys columns must be a non-empty subset of the business key"
            )
        key_definition = replace(definition, business_key=key_columns)
        keys_view = f"__etl_merge_keys_{uuid4().hex}"
        delete_statement, _ = _build_replace_groups_sql(
            key_definition, keys_view, namespace, catalog
        )
    spark = dataframe.sparkSession
    qualified_table = _qualified_table(namespace, definition.name, catalog)
    matching_rows_statement = _build_matching_rows_sql(
        key_definition, keys_view, namespace, catalog
    )
    merge_mode_statement = _build_merge_on_read_sql(qualified_table)
    checkpointed_dataframe = dataframe.localCheckpoint(eager=True)
    checkpointed_keys = None
    view_registered = False
    keys_registered = False
    try:
        # Iceberg's MERGE rewrite can reference the source more than once.
        # A checkpoint removes generated nondeterministic expressions
        # (such as seeded rand()) from the source plan.
        checkpointed_dataframe.createOrReplaceTempView(source_view)
        view_registered = True
        if replace_keys is not None:
            checkpointed_keys = (
                replace_keys.unionByName(
                    checkpointed_dataframe.select(*key_definition.business_key)
                )
                .distinct()
                .localCheckpoint(eager=True)
            )
            checkpointed_keys.createOrReplaceTempView(keys_view)
            keys_registered = True
        # The registered key can identify a group of records rather than a
        # single row. Delete those complete groups with distinct source keys,
        # then insert every staged source row without collapsing duplicates.
        spark.sql(merge_mode_statement).collect()
        has_matching_rows = bool(spark.sql(matching_rows_statement).collect())
        previous_snapshot = (
            _latest_snapshot(spark, qualified_table) if has_matching_rows else None
        )
        spark.sql(delete_statement).collect()
        delete_snapshot = (
            _latest_snapshot(spark, qualified_table) if has_matching_rows else None
        )
        result = spark.sql(insert_statement)
        result.collect()

        # A delete-file commit is expected only when the target contained rows
        # for these keys. With no matches, Iceberg correctly emits no delete
        # file; fabricating one would risk deleting future rows.
        if has_matching_rows and (
            delete_snapshot is None
            or delete_snapshot == previous_snapshot
            or delete_snapshot[1] < 1
        ):
            raise RuntimeError(
                f"MERGE into {namespace}.{definition.name} matched target rows "
                "but did not commit an Iceberg delete file"
            )
        return result
    finally:
        if keys_registered:
            spark.catalog.dropTempView(keys_view)
        if view_registered:
            spark.catalog.dropTempView(source_view)
        if checkpointed_keys is not None:
            checkpointed_keys.unpersist()
        checkpointed_dataframe.unpersist()


__all__ = ("build_merge_sql", "merge_dataframe")
