import pytest

from mex.extractors.locations.extract import (
    extract_country_wikidata_ids_from_eu_vocabularies_json,
    extract_region_wikidata_ids,
    extract_wikidata_locations,
)


def test_extract_country_wikidata_ids_from_eu_vocabularies_json() -> None:
    assert extract_country_wikidata_ids_from_eu_vocabularies_json() == ["Q183", "Q954"]


@pytest.mark.usefixtures("mocked_wikidata_locations")
def test_extract_region_wikidata_ids() -> None:
    assert extract_region_wikidata_ids() == ["Q183", "Q42"]


@pytest.mark.integration
def test_extract_region_wikidata_ids_integration() -> None:
    assert extract_region_wikidata_ids() == ["Q64"]


@pytest.mark.integration
def test_extract_wikidata_locations_integration() -> None:
    wikidata_ids = [
        *extract_country_wikidata_ids_from_eu_vocabularies_json(),
        *extract_region_wikidata_ids(),
    ]
    geonames_ids = {
        location.identifier: claim.mainsnak.datavalue.value.text
        for location in extract_wikidata_locations(wikidata_ids)
        for claim in location.claims.geonames_id[:1]
    }
    assert geonames_ids == {"Q183": "2921044", "Q64": "2950159", "Q954": "878675"}
