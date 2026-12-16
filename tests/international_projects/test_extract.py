from typing import TYPE_CHECKING

import pandas as pd
import pytest

from mex.common.types import TemporalEntity
from mex.extractors.international_projects.extract import (
    extract_international_projects_funding_sources,
    extract_international_projects_project_leaders,
    extract_international_projects_source,
    extract_international_projects_sources,
    get_clean_organizations_names,
)

if TYPE_CHECKING:
    from mex.common.models import ExtractedPerson


def test_extract_international_projects_sources() -> None:
    expected = [
        {
            "funding_type": "Third party funded",
            "project_lead_person": "Dr Frieda Ficticious",
            "end_date": TemporalEntity("2021-12-30"),
            "partner_organization": "",
            "funding_source": "Test-Institute",
            "funding_program": "",
            "rki_internal_project_number": "0000-1000",
            "additional_rki_units": "FG99",
            "project_lead_rki_unit": "FG99",
            "project_abbreviation": "testAAbr",
            "start_date": TemporalEntity("2021-07-26"),
            "activity1": "",
            "activity2": "bleeeh",
            "topic1": "Laboratory diagnostics",
            "topic2": "",
            "full_project_name": "This is a test project full title",
            "website": "",
        },
        {
            "funding_type": "Third party funded",
            "project_lead_person": "Dr Frieda Ficticious",
            "end_date": TemporalEntity("2025-12-30"),
            "partner_organization": "",
            "funding_source": "Test-Institute",
            "funding_program": "GHPP2",
            "rki_internal_project_number": "0000-1000",
            "additional_rki_units": "",
            "project_lead_rki_unit": "FG18",
            "project_abbreviation": "testAAbr2",
            "start_date": TemporalEntity("2022-12-31"),
            "activity1": "Infection prevention and control",
            "activity2": "Other",
            "topic1": "Laboratory diagnostics",
            "topic2": "Public health systems",
            "full_project_name": "This is a test project full title 2",
            "website": "does not exist yet",
        },
    ]

    international_projects_sources = extract_international_projects_sources()

    source_dicts = [
        s.model_dump(exclude_none=True) for s in international_projects_sources
    ]

    assert list(source_dicts[0]) == list(expected[0])
    assert list(source_dicts[1]) == list(expected[1])
    assert (
        source_dicts[0]["project_abbreviation"] == expected[0]["project_abbreviation"]
    )
    assert source_dicts[0]["funding_source"] == expected[0]["funding_source"]
    assert source_dicts[1]["full_project_name"] == expected[1]["full_project_name"]
    assert (
        source_dicts[1]["project_lead_rki_unit"] == expected[1]["project_lead_rki_unit"]
    )
    assert source_dicts[1]["funding_program"] == expected[1]["funding_program"]


def test_extract_international_projects_source_without_identifier() -> None:
    row = pd.Series(
        {
            "Full project name (as in application or officially amended later)": (
                "Project without identifier"
            ),
            "Project lead (RKI unit)": "FG99",
            "RKI internal project number (e.g. 1368-2022)": "",
            "Project Abbreviation": "",
        }
    )

    assert extract_international_projects_source(row) is None


@pytest.mark.usefixtures("mocked_ldap", "mocked_wikidata")
def test_extract_international_projects_project_leaders(
    roland_resolved: ExtractedPerson,
) -> None:
    international_projects_sources = extract_international_projects_sources()
    leaders = extract_international_projects_project_leaders(
        international_projects_sources
    )

    assert leaders == {"Roland Resolved": [roland_resolved.stableTargetId]}


@pytest.mark.usefixtures("mocked_wikidata")
def test_extract_international_projects_funding_sources() -> None:
    source = extract_international_projects_sources()[0].model_copy(
        update={"funding_source": "RKI\nTest-Institute, Berlin"}
    )

    funding_sources = extract_international_projects_funding_sources([source])

    assert list(funding_sources) == ["RKI"]


@pytest.mark.parametrize(
    ("organizations_str", "expected"),
    [
        ("WHO", ["WHO"]),
        ("Africa CDC, WHO\n\nUNICEF", ["Africa CDC", "WHO", "UNICEF"]),
        ("1. Foo University\n2. Bar Institute", ["Foo University", "Bar Institute"]),
    ],
    ids=["single", "separators", "numbered prefix"],
)
def test_get_clean_organizations_names(
    organizations_str: str, expected: list[str]
) -> None:
    assert get_clean_organizations_names(organizations_str) == expected
