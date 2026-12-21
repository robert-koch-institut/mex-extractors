from typing import TYPE_CHECKING

import pytest

from mex.extractors.blueant.extract import (
    extract_blueant_project_leaders,
    extract_blueant_sources,
    remove_prefixes_from_name,
)
from mex.extractors.blueant.models.source import BlueAntSource
from mex.extractors.utils import model_copy_validated
from tests.blueant.mocked_blueant import MOCKED_API_SOURCE, MOCKED_RESOLVED_ATTRIBUTES
from tests.ldap.mocked_ldap import ROLAND_RESOLVED_EMPLOYEE_ID

if TYPE_CHECKING:
    from mex.common.models import ExtractedPerson


@pytest.mark.integration
def test_extract_blueant_sources_from_api() -> None:
    sources = extract_blueant_sources()
    assert sources[0].model_fields_set == BlueAntSource.model_fields.keys()


@pytest.mark.usefixtures("mocked_blueant")
def test_extract_blueant_sources_from_api_mocked() -> None:
    expected_source = {
        k: v
        for k, v in MOCKED_API_SOURCE.items()
        if k not in ("clients", "departmentId", "projectLeaderId", "statusId", "typeId")
    } | MOCKED_RESOLVED_ATTRIBUTES
    sources = extract_blueant_sources()

    assert len(sources) == 1
    assert sources[0].model_dump() == expected_source


@pytest.mark.usefixtures("mocked_ldap", "mocked_wikidata")
def test_extract_blueant_project_leaders(
    blueant_source: BlueAntSource,
    roland_resolved: ExtractedPerson,
) -> None:
    blueant_sources = [blueant_source, blueant_source, blueant_source]
    persons = extract_blueant_project_leaders(blueant_sources)

    assert persons == {ROLAND_RESOLVED_EMPLOYEE_ID: roland_resolved.stableTargetId}


@pytest.mark.usefixtures("mocked_ldap")
def test_extract_blueant_project_leaders_from_source_without_leader(
    blueant_source: BlueAntSource,
) -> None:
    blueant_source = model_copy_validated(
        blueant_source, {"projectLeaderEmployeeId": None}
    )
    persons = extract_blueant_project_leaders([blueant_source])
    assert not persons


def test_remove_prefixes_from_name() -> None:
    assert (
        remove_prefixes_from_name("_Prototype Space Rocket") == "Prototype Space Rocket"
    )
