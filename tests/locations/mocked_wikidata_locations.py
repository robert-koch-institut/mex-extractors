from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

import pytest

from mex.common.wikidata.connector import WikidataAPIConnector
from mex.common.wikidata.models import WikidataLocation
from mex.extractors.locations.connector import WikidataSPARQLConnector
from mex.extractors.wikidata import helpers

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pytest import MonkeyPatch


def create_raw_wikidata_location(item_id: str) -> dict[str, Any]:
    """Create a minimal raw Wikidata location, as returned by `wbgetentities`."""
    return {
        "id": item_id,
        "labels": {
            "de": {"language": "de", "value": f"Ort {item_id}"},
            "en": {"language": "en", "value": f"Place {item_id}"},
        },
        "claims": {"P1566": [{"mainsnak": {"datavalue": {"value": "7654321"}}}]},
        "aliases": {},
    }


@pytest.fixture
def mocked_wikidata_locations(monkeypatch: MonkeyPatch) -> None:
    """Mock the Wikidata SPARQL and the Wikidata API connector for locations.

    The SPARQL connector returns dummy region ids. The Wikidata API connector
    answers batch requests for locations with a dummy location per requested id.
    Use this together with `mocked_wikidata`, which replaces the API connector's
    session but only mocks the single-item request, not the batch request.
    The single location lookup in `get_wikidata_location_id_by_qid_or_url` also
    returns a dummy location for the requested id or url.
    """

    def __init__(self: WikidataSPARQLConnector) -> None:
        self.session = MagicMock()
        self.url = "https://mock-wikidata-sparql"

    monkeypatch.setattr(WikidataSPARQLConnector, "__init__", __init__)
    monkeypatch.setattr(
        WikidataSPARQLConnector,
        "extract_wikidata_location_ids",
        lambda _: ["Q183", "Q42"],
    )

    def get_wikidata_item_details_by_ids(
        _self: WikidataAPIConnector, item_ids: Sequence[str]
    ) -> dict[str, dict[str, Any]]:
        return {item_id: create_raw_wikidata_location(item_id) for item_id in item_ids}

    monkeypatch.setattr(
        WikidataAPIConnector,
        "get_wikidata_item_details_by_ids",
        get_wikidata_item_details_by_ids,
    )

    def get_wikidata_location(qid_or_url: str) -> WikidataLocation:
        item_id = qid_or_url.rsplit("/", 1)[-1]
        return WikidataLocation.model_validate(create_raw_wikidata_location(item_id))

    monkeypatch.setattr(helpers, "get_wikidata_location", get_wikidata_location)
