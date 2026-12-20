import pytest
from commons.datamodel.pic import mainframe_type_to_data_type
from commons.datamodel.types import DataType


@pytest.mark.parametrize(
    ("file_type", "expected"),
    [
        ("X(05)", DataType("string")),
        ("x(1)", DataType("string")),
        ("9(02)", DataType("integer", bit_width=8)),
        ("9(03)", DataType("integer", bit_width=16)),
        ("9(08)", DataType("integer", bit_width=32)),
        ("9(12)", DataType("integer", bit_width=64)),
        ("9(19)", DataType("decimal", precision=19, scale=0)),
    ],
)
def test_mainframe_type_to_data_type(file_type, expected):
    assert mainframe_type_to_data_type(file_type) == expected


@pytest.mark.parametrize("file_type", ["X(0)", "9(0)", "9(8)V9(2)", "S9(8)", "X"])
def test_unsupported_or_zero_length_format_is_rejected(file_type):
    with pytest.raises(ValueError, match="(?i)mainframe"):
        mainframe_type_to_data_type(file_type)
