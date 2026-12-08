import polars as pl

from tests.helpers.polars_query import PolarsQuery


def test_query_filters_sorts_and_projects_columns() -> None:
    source = pl.DataFrame(
        {
            "month": [202604, 202603, 202603],
            "holder_id": ["holder-a", "holder-b", "holder-a"],
            "amount": [30, 20, 10],
            "unused": ["x", "y", "z"],
        }
    )

    result, elapsed = PolarsQuery().query(
        scanner=lambda _path: source.lazy(),
        dataset_path="unused",
        column_values={"month": 202603},
        indexes=["holder_id"],
        fields=["holder_id", "amount"],
    )

    assert result.to_dicts() == [
        {"holder_id": "holder-a", "amount": 10},
        {"holder_id": "holder-b", "amount": 20},
    ]
    assert result.columns == ["holder_id", "amount"]
    assert elapsed >= 0
