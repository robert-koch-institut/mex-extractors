from datetime import date  # noqa: TC003

import pytest

from mex.common.models import BaseModel, ExtractedContactPoint
from mex.common.types import MergedPrimarySourceIdentifier, Text, TextLanguage
from mex.extractors.utils import (
    collect_related_identifier_counts,
    get_dtypes_for_model,
    text_de,
    text_en,
    texts_de,
    texts_en,
)


class DummyModel(BaseModel):
    bool_: bool
    str_: str
    date_: date
    float_: float
    int_: int


def test_get_dtypes_for_model() -> None:
    assert get_dtypes_for_model(DummyModel) == {
        "bool_": "bool",
        "str_": "string",
        "date_": "string",
        "float_": "Float64",
        "int_": "Int64",
    }


def test_collect_related_identifier_counts_groups_duplicate_references() -> None:
    identifier1 = MergedPrimarySourceIdentifier.generate(1)
    identifier2 = MergedPrimarySourceIdentifier.generate(2)
    identifier3 = MergedPrimarySourceIdentifier.generate(3)

    items = [
        ExtractedContactPoint(
            email=["resource@a.com"],
            hadPrimarySource=identifier1,
            identifierInPrimarySource="1",
        ),
        ExtractedContactPoint(
            email=["resource@a.com"],
            hadPrimarySource=identifier2,
            identifierInPrimarySource="2",
        ),
        ExtractedContactPoint(
            email=["resource@b.com", "resource@b.com"],
            hadPrimarySource=identifier3,
            identifierInPrimarySource="3",
        ),
    ]

    assert collect_related_identifier_counts(items, "email") == {
        items[0].stableTargetId: 1,
        items[1].stableTargetId: 1,
        items[2].stableTargetId: 2,
    }


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Probe", Text(value="Probe", language=TextLanguage.DE)),
        ("", None),
        (None, None),
    ],
)
def test_text_de(value: str | None, expected: Text | None) -> None:
    assert text_de(value) == expected


def test_texts_de() -> None:
    assert texts_de(["Probe", "", "Serum"]) == [
        Text(value="Probe", language=TextLanguage.DE),
        Text(value="Serum", language=TextLanguage.DE),
    ]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("sample", Text(value="sample", language=TextLanguage.EN)),
        ("", None),
        (None, None),
    ],
)
def test_text_en(value: str | None, expected: Text | None) -> None:
    assert text_en(value) == expected


def test_texts_en() -> None:
    assert texts_en(["sample", "", "serum"]) == [
        Text(value="sample", language=TextLanguage.EN),
        Text(value="serum", language=TextLanguage.EN),
    ]
