"""Table-driven fake of mex-backend's LDAP lookups for the extractor tests.

mex-backend owns the LDAP -> Extracted transform and tests it, so these fixtures are
plain `ExtractedPerson`/`ExtractedContactPoint` items, matching the actors seeded into
slapd from `assets/raw-data/ldap/data.ldif.TEMPLATE`. `LOOKUPS` maps the filters of
each lookup the tests make to the fixtures it returns; anything else returns nothing.
`tests/ldap/test_drift_guard.py` checks the same table against the real backend.
"""

from typing import TYPE_CHECKING, Any, NamedTuple

import pytest

from mex.common.backend_api.connector import BackendApiConnector
from mex.common.models import (
    ExtractedContactPoint,
    ExtractedPerson,
    PaginatedItemsContainer,
)
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)

if TYPE_CHECKING:
    from pytest import FixtureRequest, MonkeyPatch

    from mex.common.models import ExtractedOrganization, ExtractedOrganizationalUnit


# `ExtractedPerson` has no employee id, so tests cannot read it from the fixture
ROLAND_RESOLVED_EMPLOYEE_ID = "42"


class Lookup(NamedTuple):
    """One backend LDAP lookup and the fixtures it returns."""

    method: str  # `get_persons` or `get_functional_accounts`
    filters: dict[str, str]  # the lookup's kwargs that are not `"*"`
    fixtures: list[str]  # names of the fixtures returned, in order


LOOKUPS: list[Lookup] = [
    # persons
    Lookup("get_persons", {"display_name": "Resolved, Roland"}, ["roland_resolved"]),
    Lookup(
        "get_persons", {"employee_id": ROLAND_RESOLVED_EMPLOYEE_ID}, ["roland_resolved"]
    ),
    Lookup(
        "get_persons",
        {"given_name": "Roland", "surname": "Resolved"},
        ["roland_resolved"],
    ),
    Lookup("get_persons", {"mail": "resolvedr@rki.de"}, ["roland_resolved"]),
    Lookup("get_persons", {"sam_account_name": "ResolvedR"}, ["roland_resolved"]),
    Lookup(
        "get_persons", {"display_name": "Felicitás, Juturna"}, ["juturna_felicitas"]
    ),
    Lookup("get_persons", {"mail": "felicitasj@rki.de"}, ["juturna_felicitas"]),
    Lookup("get_persons", {"mail": "FelicitasJ@rki.de"}, ["juturna_felicitas"]),
    Lookup("get_persons", {"sam_account_name": "FelicitasJ"}, ["juturna_felicitas"]),
    Lookup("get_persons", {"mail": "FictitiousF@rki.de"}, ["frieda_fictitious"]),
    Lookup("get_persons", {"sam_account_name": "FictitiousF"}, ["frieda_fictitious"]),
    # functional accounts
    Lookup("get_functional_accounts", {"mail": "contactc@rki.de"}, ["contact_point"]),
    Lookup("get_functional_accounts", {"mail": "ContactC@rki.de"}, ["contact_point"]),
]


@pytest.fixture
def roland_resolved(
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
    wikidata_extracted_organization: ExtractedOrganization,
) -> ExtractedPerson:
    units = mocked_units_by_identifier_in_primary_source
    return ExtractedPerson(
        identifierInPrimarySource="00000000-0000-4000-8000-000000000001",
        hadPrimarySource=get_extracted_primary_source_id_by_name("ldap"),
        affiliation=[wikidata_extracted_organization.stableTargetId],
        email=["resolvedr@rki.de"],
        familyName=["Resolved"],
        fullName=["Resolved, Roland"],
        givenName=["Roland"],
        memberOf=[units["parent-unit"].stableTargetId, units["fg99"].stableTargetId],
    )


@pytest.fixture
def juturna_felicitas(
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
    wikidata_extracted_organization: ExtractedOrganization,
) -> ExtractedPerson:
    units = mocked_units_by_identifier_in_primary_source
    return ExtractedPerson(
        identifierInPrimarySource="00000000-0000-4000-8000-000000000002",
        hadPrimarySource=get_extracted_primary_source_id_by_name("ldap"),
        affiliation=[wikidata_extracted_organization.stableTargetId],
        email=["felicitasj@rki.de"],
        familyName=["Felicitás"],
        fullName=["Felicitás, Juturna"],
        givenName=["Juturna"],
        memberOf=[units["fg99"].stableTargetId],
    )


@pytest.fixture
def frieda_fictitious(
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
    wikidata_extracted_organization: ExtractedOrganization,
) -> ExtractedPerson:
    units = mocked_units_by_identifier_in_primary_source
    return ExtractedPerson(
        identifierInPrimarySource="00000000-0000-4000-8000-000000000003",
        hadPrimarySource=get_extracted_primary_source_id_by_name("ldap"),
        affiliation=[wikidata_extracted_organization.stableTargetId],
        email=["fictitiousf@rki.de"],
        familyName=["Fictitious"],
        fullName=["Fictitious, Frieda, Dr."],
        givenName=["Frieda"],
        memberOf=[units["fg99"].stableTargetId],
    )


@pytest.fixture
def contact_point() -> ExtractedContactPoint:
    return ExtractedContactPoint(
        identifierInPrimarySource="00000000-0000-4000-8000-000000000004",
        hadPrimarySource=get_extracted_primary_source_id_by_name("ldap"),
        email=["contactc@rki.de"],
    )


@pytest.fixture
def mocked_ldap(monkeypatch: MonkeyPatch, request: FixtureRequest) -> None:
    """Patch the backend LDAP lookups to answer from `LOOKUPS`."""

    def fake(method: str) -> Any:  # noqa: ANN401
        def lookup(
            _self: BackendApiConnector,
            *,
            limit: int = 10,
            offset: int = 0,
            **kwargs: str,
        ) -> PaginatedItemsContainer[Any]:
            filters = {key: value for key, value in kwargs.items() if value != "*"}
            for entry in LOOKUPS:
                if entry.method == method and entry.filters == filters:
                    items = [request.getfixturevalue(n) for n in entry.fixtures]
                    break
            else:
                items = []
            return PaginatedItemsContainer[Any](
                items=items[offset : offset + limit], total=len(items)
            )

        return lookup

    monkeypatch.setattr(BackendApiConnector, "_check_availability", lambda _: None)
    monkeypatch.setattr(BackendApiConnector, "get_persons", fake("get_persons"))
    monkeypatch.setattr(
        BackendApiConnector,
        "get_functional_accounts",
        fake("get_functional_accounts"),
    )
