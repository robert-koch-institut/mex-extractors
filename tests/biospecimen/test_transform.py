from typing import TYPE_CHECKING

import pytest
from pytest import MonkeyPatch

from mex.common.models import (
    ExtractedActivity,
    ExtractedLocation,
    ExtractedOrganization,
    ExtractedOrganizationalUnit,
    ExtractedPerson,
    ResourceMapping,
)
from mex.common.types import (
    Link,
    LinkLanguage,
    TextLanguage,
    Theme,
)
from mex.extractors.biospecimen import transform
from mex.extractors.biospecimen.transform import (
    transform_biospecimen_resource_to_mex_resource,
)
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)

if TYPE_CHECKING:
    from mex.extractors.biospecimen.models.source import BiospecimenResource


@pytest.fixture
def synopse_extracted_activities() -> list[ExtractedActivity]:
    return [
        ExtractedActivity(
            hadPrimarySource="bVro4tpIg0kIjZubkhTmtE",
            identifierInPrimarySource="12345",
            contact=["c3oRNA1BYGvbwmrev070IL"],
            responsibleUnit=["bFQoRhcVH5DHUD"],
            title="Studie zu Lorem und Ipsum",
            abstract="BBCCDD-Basiserhebung am RKI.",
            activityType=["https://mex.rki.de/item/activity-type-6"],
            alternativeTitle=[],
            documentation=[
                Link(
                    language=None,
                    title="- Fragebogen\n- Labor",
                    url="file:///Z:/Projekte/Dokumentation",
                )
            ],
            end="2000",
            involvedPerson=["bFQoRhcVH5DHUC"],
            shortName="BBCCDD_00",
            start="1999",
            succeeds=["b9P7Ta27MTQLx7VijuZ2yX"],
            theme=Theme("https://mex.rki.de/item/theme-36"),
        ),
        ExtractedActivity(
            hadPrimarySource="bVro4tpIg0kIjZubkhTmtE",
            identifierInPrimarySource="1234567",
            contact=["c3oRNA1BYGvbwmrev070IL"],
            responsibleUnit=["bFQoRhcVH5DHUD"],
            title="Studie zu Lorem und Ipsum",
            abstract="BBCCDD-Basiserhebung am RKI.",
            activityType=["https://mex.rki.de/item/activity-type-6"],
            documentation=[
                Link(
                    language=None,
                    title="- Fragebogen\n- Labor",
                    url="file:///Z:/Projekte/Dokumentation",
                )
            ],
            end="2000",
            involvedPerson=["bFQoRhcVH5DHUC"],
            shortName="BBCCDD",
            start="1999",
            theme=[Theme("https://mex.rki.de/item/theme-36")],
        ),
    ]


@pytest.mark.usefixtures("mocked_ldap", "mocked_wikidata")
def test_transform_biospecimen_resource_to_mex_resource(  # noqa: PLR0913, PLR0917
    biospecimen_resources: list[BiospecimenResource],
    roland_resolved: ExtractedPerson,
    frieda_fictitious: ExtractedPerson,
    extracted_organization_rki: ExtractedOrganization,
    synopse_extracted_activities: list[ExtractedActivity],
    resource_mapping: ResourceMapping,
    extracted_locations: list[ExtractedLocation],
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
    monkeypatch: MonkeyPatch,
) -> None:
    location_id_by_url = {
        str(url): location.stableTargetId
        for location in extracted_locations
        for url in location.wikidataId
    }
    monkeypatch.setattr(
        transform, "get_wikidata_location_id_by_qid_or_url", location_id_by_url.get
    )
    resources = transform_biospecimen_resource_to_mex_resource(
        biospecimen_resources,
        extracted_organization_rki,
        synopse_extracted_activities,
        resource_mapping,
        {},
    )
    external_partner = ExtractedOrganization(
        officialName="esterner Testpartner",
        identifierInPrimarySource="esterner Testpartner",
        hadPrimarySource=get_extracted_primary_source_id_by_name("biospecimen"),
    )

    assert len(resources) == 1
    expected = {
        "accessRestriction": "https://mex.rki.de/item/access-restriction-2",
        "alternativeTitle": [
            {"value": "alternativer Testitel", "language": TextLanguage.DE}
        ],
        "anonymizationPseudonymization": [
            "https://mex.rki.de/item/anonymization-pseudonymization-1"
        ],
        "contact": roland_resolved.memberOf,
        "contributor": [frieda_fictitious.stableTargetId],
        "description": [{"value": "Testbeschreibung", "language": TextLanguage.DE}],
        "documentation": [
            {
                "language": LinkLanguage.DE,
                "title": "Testdokutitel",
                "url": "Testdokupfad",
            }
        ],
        "end": ["2021-10"],
        "externalPartner": [external_partner.stableTargetId],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("biospecimen"),
        "hasCodeValues": [{"value": "12345-6"}],
        "hasCodingSystem": ["https://mex.rki.de/item/coding-system-5"],
        "hasLegalBasis": [
            {
                "language": LinkLanguage.DE,
                "title": "zehn dumm",
                "url": "https://smith.com/",
            }
        ],
        "hasPurpose": ["https://mex.rki.de/item/purpose-6"],
        "identifier": resources[0].identifier,
        "identifierInPrimarySource": "test_bioproben_Probe1",
        "instrumentToolOrApparatus": [
            {"value": "Testtool", "language": TextLanguage.DE}
        ],
        "keyword": [
            {"value": "Testschlagwort 1", "language": TextLanguage.DE},
            {"value": "Testschlagwort 2", "language": TextLanguage.DE},
            {
                "language": LinkLanguage.EN,
                "title": "Mures",
                "url": "http://id.nlm.nih.gov/mesh/D234",
            },
            {
                "language": LinkLanguage.EN,
                "title": "Serum",
                "url": "http://id.nlm.nih.gov/mesh/D123",
            },
        ],
        "language": ["https://mex.rki.de/item/language-22"],
        "method": [{"value": "Testmethode", "language": TextLanguage.DE}],
        "methodDescription": [
            {"value": "Testmethodenbeschreibung", "language": TextLanguage.DE}
        ],
        "numberOfRecords": 42,
        "publisher": [extracted_organization_rki.stableTargetId],
        "relatedActivity": [synopse_extracted_activities[1].stableTargetId],
        "resourceCreationMethod": [
            "https://mex.rki.de/item/resource-creation-method-4",
            "https://mex.rki.de/item/resource-creation-method-3",
        ],
        "resourceTypeGeneral": ["https://mex.rki.de/item/resource-type-general-17"],
        "resourceTypeSpecific": [
            {"value": "spezieller Testtyp", "language": TextLanguage.DE}
        ],
        "rights": [{"value": "Testrechte", "language": TextLanguage.DE}],
        "spatial": [extracted_locations[0].stableTargetId],
        "stableTargetId": resources[0].stableTargetId,
        "start": ["2021-09"],
        "theme": ["https://mex.rki.de/item/theme-11"],
        "title": [{"value": "test_titel", "language": TextLanguage.DE}],
        "unitInCharge": [
            mocked_units_by_identifier_in_primary_source["parent-unit"].stableTargetId
        ],
    }
    assert resources[0].model_dump(exclude_none=True, exclude_defaults=True) == expected
