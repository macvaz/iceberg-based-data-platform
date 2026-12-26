"""Registry of consolidated file definitions provided by this package."""

import re
from dataclasses import dataclass
from importlib.resources import files
from typing import Any, Literal

import yaml


@dataclass(frozen=True, slots=True)
class FileDefinitionField:
    """One output field and the source used to populate it."""

    name: str
    source: Literal[
        "path", "line", "line_number", "reference", "header", "column"
    ]
    capture: str | None = None
    start: int | None = None
    length: int | None = None
    format: str | None = None
    reference: str | None = None
    domain_expr: str = ""


@dataclass(frozen=True, slots=True)
class FileDefinition:
    """Output-file metadata and its source-field rules."""

    application: str
    name: str
    format: str
    file_pattern: str | None
    fields: tuple[FileDefinitionField, ...]

    def __post_init__(self) -> None:
        if not self.name or not self.format:
            raise ValueError("File name and format must be non-empty")
        if not self.fields:
            raise ValueError("A file definition must declare at least one field")
        field_names = [field.name for field in self.fields]
        if len(field_names) != len(set(field_names)):
            raise ValueError("File definition field names must be unique")


def _mapping(value: object, context: str) -> dict[str, Any]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise ValueError(f"{context} must be a mapping with string keys")
    return dict(value)


def _load_file_definition(resource: Any) -> FileDefinition:
    try:
        data = _mapping(
            yaml.safe_load(resource.read_text(encoding="utf-8")), "File schema"
        )
        metadata = _mapping(data.pop("file"), "File metadata")
        if data:
            raise ValueError("Unexpected top-level fields: " + ", ".join(sorted(data)))

        name = metadata.pop("name")
        file_format = metadata.pop("format")
        file_pattern = metadata.pop("file_pattern", None)
        fields_data = _mapping(metadata.pop("fields"), "File fields")
        if metadata:
            raise ValueError(
                "Unexpected file metadata fields: " + ", ".join(sorted(metadata))
            )
        if not all(isinstance(value, str) and value for value in (name, file_format)):
            raise ValueError("File name and format must be non-empty strings")
        if file_pattern is not None and (
            not isinstance(file_pattern, str) or not file_pattern
        ):
            raise ValueError("File pattern must be a non-empty string when specified")

        pattern = re.compile(file_pattern) if file_pattern is not None else None
        fields = []
        for field_name, value in fields_data.items():
            field = _mapping(value, f"Field {field_name!r}")
            source = field.pop("source")
            if source not in {
                "path",
                "line",
                "line_number",
                "reference",
                "header",
                "column",
            }:
                raise ValueError(f"Field {field_name!r} has unsupported source {source!r}")
            definition_field = FileDefinitionField(
                name=field_name,
                source=source,
                **field,
            )
            if not isinstance(definition_field.domain_expr, str):
                raise ValueError(
                    f"Field {field_name!r} domain expression must be a string"
                )
            if source == "path":
                if pattern is None:
                    raise ValueError(
                        f"Path field {field_name!r} requires a file pattern"
                    )
                if not definition_field.capture:
                    raise ValueError(f"Path field {field_name!r} requires a capture")
                if definition_field.capture not in pattern.groupindex:
                    raise ValueError(
                        f"Path field {field_name!r} references unknown capture "
                        f"{definition_field.capture!r}"
                    )
                if definition_field.start is not None or definition_field.length is not None:
                    raise ValueError(
                        f"Path field {field_name!r} cannot define line positions"
                    )
            elif source == "line":
                if definition_field.start is None or definition_field.length is None:
                    raise ValueError(
                        f"Line field {field_name!r} requires start and length"
                    )
                if definition_field.start < 1 or definition_field.length < 1:
                    raise ValueError(
                        f"Line field {field_name!r} positions must be positive"
                    )
                if definition_field.capture is not None:
                    raise ValueError(
                        f"Line field {field_name!r} cannot define a path capture"
                    )
            elif source == "reference":
                if not definition_field.reference:
                    raise ValueError(
                        f"Reference field {field_name!r} requires a reference"
                    )
                if (
                    definition_field.capture is not None
                    or definition_field.start is not None
                    or definition_field.length is not None
                    or definition_field.format is not None
                ):
                    raise ValueError(
                        f"Reference field {field_name!r} cannot define extraction options"
                    )
            elif source in {"header", "column"}:
                if not definition_field.capture:
                    raise ValueError(
                        f"{source.title()} field {field_name!r} requires a capture"
                    )
                if (
                    definition_field.start is not None
                    or definition_field.length is not None
                    or definition_field.format is not None
                    or definition_field.reference is not None
                ):
                    raise ValueError(
                        f"{source.title()} field {field_name!r} cannot define "
                        "extraction options"
                    )
            elif (
                definition_field.capture is not None
                or definition_field.start is not None
                or definition_field.length is not None
                or definition_field.format is not None
                or definition_field.reference is not None
            ):
                raise ValueError(
                    f"Line-number field {field_name!r} cannot define extraction options"
                )
            fields.append(definition_field)

        return FileDefinition(
            application=resource.parent.name,
            name=name,
            format=file_format,
            file_pattern=file_pattern,
            fields=tuple(fields),
        )
    except (KeyError, TypeError, ValueError, yaml.YAMLError, re.error) as error:
        raise ValueError(f"Invalid file schema {resource}: {error}") from error


def _file_schemas(directory: Any) -> tuple[FileDefinition, ...]:
    definitions = []
    for resource in sorted(directory.iterdir(), key=lambda entry: entry.name):
        if resource.is_dir():
            definitions.extend(_file_schemas(resource))
        elif resource.is_file() and resource.name.endswith(".yml"):
            definitions.append(_load_file_definition(resource))
    return tuple(definitions)


FILE_DEFINITIONS = _file_schemas(files("datamodel.files"))
if not FILE_DEFINITIONS:
    raise ValueError("No YAML file definitions found in datamodel.files")

_DEFINITIONS_BY_APPLICATION_AND_NAME = {
    (definition.application, definition.name): definition
    for definition in FILE_DEFINITIONS
}
if len(_DEFINITIONS_BY_APPLICATION_AND_NAME) != len(FILE_DEFINITIONS):
    raise ValueError("Duplicate file definitions within an application")


def get_file_definition(application: str, name: str) -> FileDefinition:
    """Resolve a registered file definition by application and output filename."""
    try:
        return _DEFINITIONS_BY_APPLICATION_AND_NAME[(application.lower(), name)]
    except KeyError as error:
        raise KeyError(
            f"Unknown file definition for application {application!r}: {name}"
        ) from error


def list_file_definitions(application: str) -> tuple[FileDefinition, ...]:
    """Return the file definitions registered for one application."""
    normalized_application = application.lower()
    return tuple(
        definition
        for definition in FILE_DEFINITIONS
        if definition.application == normalized_application
    )


__all__ = (
    "FILE_DEFINITIONS",
    "FileDefinition",
    "FileDefinitionField",
    "get_file_definition",
    "list_file_definitions",
)
