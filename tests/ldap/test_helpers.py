from typing import TYPE_CHECKING

import pytest
from pytest import MonkeyPatch

from mex.common.backend_api.connector import BackendApiConnector
from mex.common.exceptions import EmptySearchResultError, FoundMoreThanOneError
from mex.extractors.ldap.helpers import (
    get_ldap_merged_contact_id_by_mail,
    get_ldap_merged_person_id_by_query,
)

if TYPE_CHECKING:
    from mex.common.models import ExtractedContactPoint, ExtractedPerson


@pytest.mark.usefixtures("mocked_ldap", "mocked_wikidata")
def test_get_ldap_merged_person_id_by_query(
    roland_resolved: ExtractedPerson,
) -> None:
    merged_person_id = get_ldap_merged_person_id_by_query(
        display_name="Resolved, Roland",
    )
    assert merged_person_id == roland_resolved.stableTargetId


@pytest.mark.usefixtures("mocked_ldap")
def test_get_ldap_merged_contact_id_by_mail(
    contact_point: ExtractedContactPoint,
) -> None:
    merged_contact_point_id = get_ldap_merged_contact_id_by_mail(mail="contactc@rki.de")

    assert merged_contact_point_id == contact_point.stableTargetId


@pytest.mark.usefixtures("mocked_ldap")
def test_get_ldap_merged_person_id_by_query_missing(monkeypatch: MonkeyPatch) -> None:
    calls = []

    def get_person(_self: BackendApiConnector, **query: str) -> None:
        calls.append(query)
        msg = "no person"
        raise EmptySearchResultError(msg)

    monkeypatch.setattr(BackendApiConnector, "get_person", get_person)

    with pytest.raises(EmptySearchResultError, match="no person"):
        get_ldap_merged_person_id_by_query(surname="Nobody")
    assert get_ldap_merged_person_id_by_query(surname="Nobody", missing_ok=True) is None
    # the miss is cached, the backend is only asked once
    assert calls == [{"surname": "Nobody"}]


@pytest.mark.usefixtures("mocked_ldap")
def test_get_ldap_merged_contact_id_by_mail_ambiguous(monkeypatch: MonkeyPatch) -> None:
    def get_functional_account(_self: BackendApiConnector, **_: str) -> None:
        msg = "several accounts"
        raise FoundMoreThanOneError(msg)

    monkeypatch.setattr(
        BackendApiConnector, "get_functional_account", get_functional_account
    )

    with pytest.raises(FoundMoreThanOneError, match="several accounts"):
        get_ldap_merged_contact_id_by_mail(mail="shared@rki.de")
    assert (
        get_ldap_merged_contact_id_by_mail(mail="shared@rki.de", missing_ok=True)
        is None
    )
