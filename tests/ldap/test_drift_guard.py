from typing import TYPE_CHECKING, Any

import pytest

from mex.common.backend_api.connector import BackendApiConnector
from tests.ldap.mocked_ldap import LOOKUPS, Lookup

if TYPE_CHECKING:
    from pydantic import BaseModel
    from pytest import FixtureRequest

# The fixtures get their own identifiers, the backend's items keep the ones it handed out
NON_CONTENT_FIELDS = {"identifier", "stableTargetId"}


@pytest.mark.integration
@pytest.mark.usefixtures("use_backend_identity_provider")
@pytest.mark.parametrize(
    "lookup", LOOKUPS, ids=[f"{lu.method}-{lu.filters}" for lu in LOOKUPS]
)
def test_lookups_match_backend(lookup: Lookup, request: FixtureRequest) -> None:
    """Check the unit tests' fake LDAP lookups against the real mex-backend.

    The compose stack's mex-backend resolves against slapd, which is seeded from
    `assets/raw-data/ldap/data.ldif.TEMPLATE` with the same actors as the fixtures.
    """
    connector = BackendApiConnector.get()
    response = getattr(connector, lookup.method)(**lookup.filters)

    def content(item: BaseModel) -> dict[str, Any]:
        return item.model_dump(exclude=NON_CONTENT_FIELDS)

    expected = [content(request.getfixturevalue(n)) for n in lookup.fixtures]
    assert [content(item) for item in response.items] == expected
    assert response.total == len(expected)
