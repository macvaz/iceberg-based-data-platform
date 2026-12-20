"""Build table definitions from fixed-width file field metadata."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping

from commons.datamodel.definitions import ColumnDefinition, FileField, TableDefinition
from commons.datamodel.pic import mainframe_type_to_data_type


def tables_from_file(
    fields: Iterable[FileField],
    *,
    table_description_prefix: str,
    record_type_descriptions: Mapping[str, str] | None = None,
) -> tuple[TableDefinition, ...]:
    """Create one table definition per record type in fixed-width file fields.

    Fields and resulting tables preserve their input order. Column names,
    lengths, and PIC-derived types are taken directly from each ``FileField``.
    """
    fields_by_record: dict[str, list[FileField]] = defaultdict(list)
    for field in fields:
        fields_by_record[field.record_type].append(field)

    descriptions = record_type_descriptions or {}
    return tuple(
        TableDefinition(
            name=record_type,
            description=_table_description(
                table_description_prefix,
                record_type,
                descriptions.get(record_type, ""),
            ),
            columns=tuple(
                ColumnDefinition(
                    name=field.field_name,
                    dtype=mainframe_type_to_data_type(field.field_format),
                    desc="",
                    length=field.length,
                )
                for field in record_fields
            ),
        )
        for record_type, record_fields in fields_by_record.items()
    )


def _table_description(
    prefix: str, record_type: str, record_description: str
) -> str:
    description = f"{prefix} {record_type}"
    if record_description:
        description = f"{description}: {record_description}"
    return description


__all__ = ("tables_from_file",)
