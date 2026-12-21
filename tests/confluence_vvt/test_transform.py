from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from mex.common.types import TextLanguage
from mex.extractors.confluence_vvt.connector import ConfluenceVvtConnector
from mex.extractors.confluence_vvt.extract import (
    extract_confluence_vvt_merged_person_ids_by_query,
    fetch_all_vvt_pages_ids,
    get_all_persons_from_all_pages,
    get_contact_from_page,
    get_involved_persons_from_page,
    get_page_data_by_id,
)
from mex.extractors.confluence_vvt.transform import (
    transform_confluence_vvt_activities_to_extracted_activities,
    transform_confluence_vvt_page_to_extracted_activity,
)
from mex.extractors.settings import ExtractorsSettings

if TYPE_CHECKING:
    from mex.common.models import (
        ActivityMapping,
        ExtractedOrganizationalUnit,
        ExtractedPerson,
    )
    from mex.common.types import MergedPrimarySourceIdentifier

TEST_DATA_DIR = Path(__file__).parent / "test_data"


@pytest.mark.integration
@pytest.mark.usefixtures("use_backend_identity_provider", "mocked_wikidata")
def test_transform_confluence_vvt_page_to_extracted_activity(
    confluence_vvt_activity_mapping: ActivityMapping,
    extracted_primary_source_ids: dict[str, MergedPrimarySourceIdentifier],
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
    roland_resolved: ExtractedPerson,
    juturna_felicitas: ExtractedPerson,
) -> None:
    units = mocked_units_by_identifier_in_primary_source
    settings = ExtractorsSettings.get()
    confluence_vvt_url = settings.confluence_vvt.url.rstrip("/")
    expected = {
        "hadPrimarySource": extracted_primary_source_ids["confluence-vvt"],
        "identifierInPrimarySource": "2024-002",
        "contact": [roland_resolved.stableTargetId],
        "responsibleUnit": [units["child-unit"].stableTargetId],
        "title": [{"value": "Test Title"}],
        "abstract": [
            {"value": "test description, test test test", "language": TextLanguage.DE}
        ],
        "activityType": ["https://mex.rki.de/item/activity-type-6"],
        "documentation": [
            {
                "title": "Eintrag im Verzeichnis der Verarbeitungstätigkeiten des RKI",
                "url": f"{confluence_vvt_url}/pages/viewpage.action?pageId=123457",
            }
        ],
        "involvedPerson": [
            roland_resolved.stableTargetId,
            juturna_felicitas.stableTargetId,
        ],
        "involvedUnit": [
            units["child-unit"].stableTargetId,
            units["fg99"].stableTargetId,
        ],
    }
    connector = ConfluenceVvtConnector.get()
    page_data = connector.get_page_by_id("123457")
    assert page_data is not None

    contacts = get_contact_from_page(page_data, confluence_vvt_activity_mapping)
    involved_persons = get_involved_persons_from_page(
        page_data, confluence_vvt_activity_mapping
    )

    merged_ids_by_query_string = extract_confluence_vvt_merged_person_ids_by_query(
        contacts + involved_persons
    )

    extracted_activity = transform_confluence_vvt_page_to_extracted_activity(
        page_data,
        confluence_vvt_activity_mapping,
        merged_ids_by_query_string,
    )
    assert extracted_activity
    # the backend hands out new random ids for the activity itself
    assert (
        extracted_activity.model_dump(
            exclude={"identifier", "stableTargetId"},
            exclude_none=True,
            exclude_defaults=True,
        )
        == expected
    )


@pytest.mark.integration
@pytest.mark.usefixtures("use_backend_identity_provider", "mocked_wikidata")
def test_transform_confluence_vvt_page_to_extracted_activities(
    confluence_vvt_activity_mapping: ActivityMapping,
) -> None:
    all_pages = get_page_data_by_id(fetch_all_vvt_pages_ids())

    all_persons = get_all_persons_from_all_pages(
        all_pages, confluence_vvt_activity_mapping
    )

    merged_ids_by_query_string = extract_confluence_vvt_merged_person_ids_by_query(
        all_persons
    )
    extracted_activities = transform_confluence_vvt_activities_to_extracted_activities(
        all_pages,
        confluence_vvt_activity_mapping,
        merged_ids_by_query_string,
    )

    assert len(extracted_activities) == 1
