import json
from datetime import date
from typing import TYPE_CHECKING

from mex.extractors.downloadable_files.models import CsvResource
from mex.extractors.downloadable_files.transform import (
    create_csv_resource,
    create_datapackage_content,
    get_resolved_names,
    transform_merged_bibliographic_resources_for_csv,
)

if TYPE_CHECKING:
    import pytest

    from mex.common.models import (
        ExtractedOrganizationalUnit,
        MergedBibliographicResource,
        MergedOrganizationalUnit,
    )


def test_get_resolved_names_returns_short_name(
    monkeypatch: pytest.MonkeyPatch,
    mocked_merged_organizational_units: list[MergedOrganizationalUnit],
) -> None:
    unit = mocked_merged_organizational_units[0]

    monkeypatch.setattr(
        "mex.extractors.downloadable_files.transform.get_publishable_merged_item",
        lambda identifier: unit,
    )

    result = get_resolved_names(unit.identifier, "shortName")

    assert result == "C1"


def test_transform_merged_bibliographic_resources_for_csv(
    monkeypatch: pytest.MonkeyPatch,
    merged_bibliographic_resource_list: list[MergedBibliographicResource],
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
) -> None:
    child_unit_id = mocked_units_by_identifier_in_primary_source[
        "child-unit"
    ].stableTargetId
    parent_unit_id = mocked_units_by_identifier_in_primary_source[
        "parent-unit"
    ].stableTargetId

    def fake_get_resolved_names(identifier: str, field_name: str) -> str:
        resolved_names = {
            (str(child_unit_id), "shortName"): "C1",
            (str(parent_unit_id), "shortName"): "parent",
            ("PersonIdentifier", "fullName"): "Dr. Test Person",
        }
        return resolved_names[(str(identifier), field_name)]

    monkeypatch.setattr(
        "mex.extractors.downloadable_files.transform.get_resolved_names",
        fake_get_resolved_names,
    )

    result = transform_merged_bibliographic_resources_for_csv(
        {
            parent_unit_id: merged_bibliographic_resource_list[0:2],
        }
    )

    assert result.keys() == {"parent"}
    assert len(result["parent"]) == 2
    assert result["parent"][0].model_dump(exclude_defaults=True, mode="json") == {
        "accessRestriction": "offen",
        "contributingUnit": ["C1"],
        "creator": ["Dr. Test Person"],
        "journal": [],
        "publisher": [],
        "title": ["title 1, Unit C1"],
    }
    assert result["parent"][1].model_dump(exclude_defaults=True, mode="json") == {
        "accessRestriction": "offen",
        "contributingUnit": ["parent"],
        "creator": ["Dr. Test Person"],
        "journal": [],
        "publicationYear": "2042",
        "publisher": [],
        "title": ["title 1, Unit Parent"],
    }


def test_create_csv_resource() -> None:
    resource = create_csv_resource(
        file_name_prefix="Publikationen",
        unit_name="Dept. 1",
        csv_file_name="Publikationen_Dept.1.csv",
    )

    assert resource == CsvResource(
        name="publikationen-dept.1",
        title="Publikationen Dept. 1",
        path="Publikationen_Dept.1.csv",
    )


def test_create_csv_datapackage() -> None:
    resources = [
        CsvResource(
            name="file-name-1",
            title="File Name 1",
            path="filename1.csv",
        ),
    ]

    datapackage = create_datapackage_content(
        resources,
        created=date(2026, 4, 27),
    )

    assert isinstance(datapackage, bytes)

    datapackage_dct = json.loads(datapackage.decode("utf-8"))
    assert datapackage_dct == {
        "name": "rki-mex-csv-publication-reports",
        "title": "RKI Publikationslisten",
        "created": "2026-04-27",
        "resources": [
            {
                "name": "file-name-1",
                "title": "File Name 1",
                "type": "table",
                "path": "filename1.csv",
                "scheme": "file",
                "format": "csv",
                "mediatype": "text/csv",
                "encoding": "utf-8",
            },
        ],
    }
