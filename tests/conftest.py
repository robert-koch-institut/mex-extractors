from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock

import pytest

from mex.common.ldap import connector as ldap_connector_module
from mex.common.merged.main import create_merged_item
from mex.common.models import (
    ExtractedLocation,
    ExtractedOrganization,
    ExtractedOrganizationalUnit,
    MergedOrganizationalUnit,
)
from mex.common.organigram.extract import extract_organigram_units
from mex.common.organigram.transform import (
    transform_organigram_units_to_organizational_units,
)
from mex.common.settings import MEX_ASSETS_DIR
from mex.common.types import (
    MergedPrimarySourceIdentifier,
    Text,
    Validation,
)
from mex.common.wikidata.extract import get_wikidata_location
from mex.common.wikidata.models import WikidataLocation
from mex.common.wikidata.transform import (
    transform_wikidata_location_to_extracted_location,
    transform_wikidata_organization_to_extracted_organization,
)
from mex.extractors.ldap.helpers import (
    get_ldap_extracted_person_by_query,
    get_ldap_merged_contact_id_by_mail,
)
from mex.extractors.organigram.helpers import (
    _cached_get_extracted_organizational_units,
    _get_cached_unit_merged_ids_by_synonyms,
)
from mex.extractors.primary_source.helpers import (
    cached_load_extracted_primary_source_by_name,
    get_extracted_primary_source_id_by_name,
)
from mex.extractors.settings import ExtractorsSettings
from mex.extractors.sinks.s3 import S3Base
from mex.extractors.wikidata.helpers import (
    get_wikidata_extracted_organization_id_by_name,
    get_wikidata_location_id_by_qid_or_url,
    get_wikidata_organization_mapping,
)

if TYPE_CHECKING:
    from pytest import MonkeyPatch

    from mex.common.wikidata.models import WikidataOrganization


pytest_plugins = (
    "mex.common.testing.plugin",
    "tests.blueant.mocked_blueant",
    "tests.confluence_vvt.mocked_confluence_vvt",
    "tests.drop.mocked_drop",
    "tests.grippeweb.mocked_grippeweb",
    "tests.ifsg.mocked_ifsg",
    "tests.igs.mocked_igs",
    "tests.kvis.mocked_kvis",
    "tests.ldap.mocked_ldap",
    "tests.open_data.mocked_open_data",
    "tests.system.mocked_dagster_instance",
    "tests.locations.mocked_wikidata_locations",
)

ASSETS_DIR = Path(__file__).parent.parent / "assets"


@pytest.fixture(autouse=True)
def isolate_assets_dir(monkeypatch: MonkeyPatch) -> None:
    """Point `MEX_ASSETS_DIR` at the repo assets for all tests, incl. integration.

    The mex-common plugin only unsets it for unit tests, so a locally configured
    value would leak into integration tests. Setting the env var (instead of
    deleting it) also takes precedence over any `.env` file.
    """
    monkeypatch.setenv(MEX_ASSETS_DIR, str(ASSETS_DIR))


@pytest.fixture(autouse=True)
def settings(isolate_assets_dir: None) -> ExtractorsSettings:  # noqa: ARG001
    """Load the settings for this pytest session."""
    return ExtractorsSettings.get()


@pytest.fixture(autouse=True)
def disable_ldap_tls(monkeypatch: MonkeyPatch) -> None:
    """Skip TLS setup, because the mock LDAP server uses a self-signed certificate."""
    # TODO(ND): Make this configurable in mex-common
    monkeypatch.setattr(ldap_connector_module, "Tls", lambda *_, **__: None)


@pytest.fixture(autouse=True)
def isolate_caches() -> None:
    # clear the cache to be able to test it.
    _cached_get_extracted_organizational_units.cache_clear()
    _get_cached_unit_merged_ids_by_synonyms.cache_clear()
    cached_load_extracted_primary_source_by_name.cache_clear()
    get_ldap_extracted_person_by_query.cache_clear()
    get_ldap_merged_contact_id_by_mail.cache_clear()
    get_wikidata_extracted_organization_id_by_name.cache_clear()
    get_wikidata_organization_mapping.cache_clear()
    get_wikidata_location_id_by_qid_or_url.cache_clear()
    get_wikidata_location.cache_clear()


@pytest.fixture
def extracted_organization_rki() -> ExtractedOrganization:
    return ExtractedOrganization(
        identifierInPrimarySource="Robert Koch-Institut",
        hadPrimarySource=MergedPrimarySourceIdentifier.generate(123),
        officialName=["Robert Koch-Institut"],
    )


@pytest.fixture
def wikidata_extracted_organization(
    wikidata_organization: WikidataOrganization,
) -> ExtractedOrganization:
    """Return the extracted organization for the mocked wikidata organization."""
    extracted_organization = transform_wikidata_organization_to_extracted_organization(
        wikidata_organization, get_extracted_primary_source_id_by_name("wikidata")
    )
    assert extracted_organization
    return extracted_organization


@pytest.fixture
def wikidata_extracted_location(
    wikidata_location_raw: dict[str, Any],
) -> ExtractedLocation:
    """Return the extracted location for the mocked wikidata location (Germany)."""
    extracted_location = transform_wikidata_location_to_extracted_location(
        WikidataLocation.model_validate(wikidata_location_raw),
        get_extracted_primary_source_id_by_name("wikidata"),
    )
    assert extracted_location
    return extracted_location


@pytest.fixture
def mocked_extracted_organizational_units(
    extracted_organization_rki: ExtractedOrganization,
) -> list[ExtractedOrganizationalUnit]:
    return transform_organigram_units_to_organizational_units(
        extract_organigram_units(),
        get_extracted_primary_source_id_by_name("organigram"),
        extracted_organization_rki.stableTargetId,
    )


@pytest.fixture
def mocked_merged_organizational_units(
    mocked_extracted_organizational_units: list[ExtractedOrganizationalUnit],
) -> list[MergedOrganizationalUnit]:
    return [
        cast(
            "MergedOrganizationalUnit",
            create_merged_item(
                identifier=extracted_unit.stableTargetId,
                extracted_items=[extracted_unit],
                rule_set=None,
                validation=Validation.STRICT,
            ),
        )
        for extracted_unit in mocked_extracted_organizational_units
    ]


@pytest.fixture
def extracted_locations() -> list[ExtractedLocation]:
    return [
        ExtractedLocation(
            hadPrimarySource=get_extracted_primary_source_id_by_name("wikidata"),
            identifierInPrimarySource="Q183",
            wikidataId="http://www.wikidata.org/entity/Q183",
            name=[Text(value="Deutschland", language="de")],
        )
    ]


@pytest.fixture
def mocked_units_by_identifier_in_primary_source(
    mocked_extracted_organizational_units: list[ExtractedOrganizationalUnit],
) -> dict[str, ExtractedOrganizationalUnit]:
    return {
        unit.identifierInPrimarySource: unit
        for unit in mocked_extracted_organizational_units
    }


@pytest.fixture
def mocked_s3sink_client(monkeypatch: MonkeyPatch) -> None:
    class MockedBoto:
        def __init__(self) -> None:
            self.put_object: MagicMock = MagicMock(side_effect=self._put_object)
            self.bodies: list[bytes] = []

        def _put_object(self, *_: Any, **kwargs: Any) -> None:  # noqa: ANN401
            body: Any = kwargs.get("Body")

            if isinstance(body, BytesIO):
                self.bodies.append(body.read())
            elif isinstance(body, bytes):
                self.bodies.append(body)
            else:
                msg = f"Unexpected Body type: {type(body)}"
                raise TypeError(msg)

        def close(self) -> None:
            pass

    mocked_client = MockedBoto()

    def mocked_init(self: S3Base) -> None:
        self.client = mocked_client

    monkeypatch.setattr(S3Base, "__init__", mocked_init)
