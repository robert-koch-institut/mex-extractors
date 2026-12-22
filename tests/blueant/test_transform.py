from typing import TYPE_CHECKING

import pytest

from mex.common.types import (
    MergedPersonIdentifier,
    TextLanguage,
)
from mex.extractors.blueant.transform import (
    transform_blueant_sources_to_extracted_activities,
)
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)

if TYPE_CHECKING:
    from mex.common.models import (
        ActivityMapping,
        ExtractedOrganizationalUnit,
        ExtractedPerson,
    )
    from mex.extractors.blueant.models.source import BlueAntSource


@pytest.mark.usefixtures("mocked_ldap", "mocked_wikidata")
def test_transform_blueant_sources_to_extracted_activities(
    blueant_source: BlueAntSource,
    blueant_source_without_leader: BlueAntSource,
    blueant_activity: ActivityMapping,
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
    roland_resolved: ExtractedPerson,
) -> None:
    stable_target_ids_by_employee_id = {
        "00000000-0000-4000-8000-000000000001": MergedPersonIdentifier.generate(
            seed=99
        ),
    }
    mex_sources = transform_blueant_sources_to_extracted_activities(
        [blueant_source, blueant_source_without_leader],
        stable_target_ids_by_employee_id,
        blueant_activity,
    )
    assert len(mex_sources) == 2
    assert mex_sources[0].model_dump(exclude_none=True, exclude_defaults=True) == {
        "activityType": ["https://mex.rki.de/item/activity-type-3"],
        "contact": roland_resolved.memberOf,
        "responsibleUnit": [
            mocked_units_by_identifier_in_primary_source["child-unit"].stableTargetId
        ],
        "identifier": "fnDJ6yQQGsKNs9ZRe1Z72C",
        "identifierInPrimarySource": "00123",
        "involvedPerson": ["bFQoRhcVH5DHV1"],
        "title": [{"value": "Prototype Space Rocket", "language": TextLanguage.EN}],
        "start": ["2019-01-07"],
        "hadPrimarySource": str(get_extracted_primary_source_id_by_name("blueant")),
        "stableTargetId": "bs7E1sZ9q1SSHwR53nBtpv",
    }
    # without project leader, the responsible unit is used as contact
    child_unit_id = mocked_units_by_identifier_in_primary_source[
        "child-unit"
    ].stableTargetId
    assert mex_sources[1].model_dump(exclude_none=True, exclude_defaults=True) == {
        "contact": [child_unit_id],
        "responsibleUnit": [child_unit_id],
        "identifier": "dGlJkj9dNjyb0uQD2zMbhQ",
        "identifierInPrimarySource": "00255",
        "title": [{"value": "Prototype Moon Lander", "language": TextLanguage.EN}],
        "start": ["2018-08-09"],
        "hadPrimarySource": str(get_extracted_primary_source_id_by_name("blueant")),
        "stableTargetId": "fZtJg7ySupMCanEymelhiO",
    }


@pytest.mark.usefixtures("mocked_ldap", "mocked_wikidata")
def test_transform_blueant_sources_to_extracted_activities_skips_title(
    blueant_source: BlueAntSource,
    blueant_activity: ActivityMapping,
) -> None:
    skipped_source = blueant_source.model_copy(update={"name": "Hochzeit"})
    mex_sources = transform_blueant_sources_to_extracted_activities(
        [skipped_source],
        {},
        blueant_activity,
    )
    assert mex_sources == []


@pytest.mark.parametrize(
    ("name", "expected_title"),
    [
        ("3_Prototype Space Rocket", "Prototype Space Rocket"),
        ("_FG12 - Prototype Space Rocket", "Prototype Space Rocket"),
        ("FG 99 Prototype Space Rocket", "Prototype Space Rocket"),
        ("COVID-19 Rocket Study 2024", "COVID-19 Rocket Study 2024"),
        ("Rocket FG12 - Phase 2_3", "Rocket FG12 - Phase 2_3"),
    ],
)
@pytest.mark.usefixtures("mocked_ldap", "mocked_wikidata")
def test_transform_blueant_sources_to_extracted_activities_strips_prefixes(
    blueant_source: BlueAntSource,
    blueant_activity: ActivityMapping,
    name: str,
    expected_title: str,
) -> None:
    source = blueant_source.model_copy(update={"name": name})
    mex_sources = transform_blueant_sources_to_extracted_activities(
        [source],
        {},
        blueant_activity,
    )
    assert [title.value for title in mex_sources[0].title] == [expected_title]
