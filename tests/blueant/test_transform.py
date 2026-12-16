from typing import TYPE_CHECKING

import pytest

from mex.common.types import (
    Identifier,
    MergedPersonIdentifier,
    TextLanguage,
)
from mex.extractors.blueant.transform import (
    transform_blueant_sources_to_extracted_activities,
)
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)
from tests.ldap.mocked_ldap import ROLAND_RESOLVED_EMPLOYEE_ID

if TYPE_CHECKING:
    from mex.common.models import ActivityMapping, ExtractedOrganizationalUnit
    from mex.extractors.blueant.models.source import BlueAntSource


@pytest.mark.usefixtures("mocked_wikidata")
def test_transform_blueant_sources_to_extracted_activities(
    blueant_source: BlueAntSource,
    blueant_source_without_leader: BlueAntSource,
    blueant_activity: ActivityMapping,
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
) -> None:
    stable_target_ids_by_employee_id = {
        ROLAND_RESOLVED_EMPLOYEE_ID: MergedPersonIdentifier.generate(seed=99),
    }
    mex_sources = transform_blueant_sources_to_extracted_activities(
        [blueant_source, blueant_source_without_leader],
        stable_target_ids_by_employee_id,
        blueant_activity,
    )
    assert len(mex_sources) == 2
    assert mex_sources[0].model_dump(exclude_none=True, exclude_defaults=True) == {
        "contact": [str(Identifier.generate(seed=99))],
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
