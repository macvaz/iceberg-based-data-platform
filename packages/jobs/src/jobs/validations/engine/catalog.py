"""Spark catalog identifiers used by validation jobs."""

SPARK_CATALOG = "iceberg_catalog"


def _quote_identifier(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def _table_identifier(schema: str, table: str) -> str:
    namespace = ".".join(_quote_identifier(part) for part in schema.split("."))
    return f"{_quote_identifier(SPARK_CATALOG)}.{namespace}.{_quote_identifier(table)}"
