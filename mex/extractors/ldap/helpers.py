from functools import lru_cache
from typing import TYPE_CHECKING, Literal, TypedDict, Unpack, overload

from mex.common.exceptions import (
    EmptySearchResultError,
    FoundMoreThanOneError,
)
from mex.common.ldap.connector import LDAPConnector
from mex.common.ldap.transform import (
    transform_ldap_functional_account_to_extracted_contact_point,
    transform_ldap_person_to_extracted_person,
)
from mex.extractors.organigram.helpers import (
    get_extracted_organizational_units,
)
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)
from mex.extractors.sinks import load
from mex.extractors.wikidata.helpers import (
    get_wikidata_extracted_organization_id_by_name,
)

if TYPE_CHECKING:
    from mex.common.models import ExtractedContactPoint, ExtractedPerson
    from mex.common.types import (
        MergedContactPointIdentifier,
        MergedPersonIdentifier,
    )

type LDAPLookupError = EmptySearchResultError | FoundMoreThanOneError


class LDAPPersonQuery(TypedDict, total=False):
    """Filters for an LDAP person lookup, omitted filters match anything."""

    display_name: str
    employee_id: str
    given_name: str
    mail: str
    object_guid: str
    sam_account_name: str
    surname: str


def _unwrap[ItemT](
    result: ItemT | LDAPLookupError,
    *,
    missing_ok: bool,
) -> ItemT | None:
    """Return the looked up item, or handle a lookup that found not exactly one."""
    if isinstance(result, EmptySearchResultError | FoundMoreThanOneError):
        if missing_ok:
            return None
        raise type(result)(*result.args)
    return result


@lru_cache(maxsize=1024)
def _cached_ldap_person(**query: str) -> ExtractedPerson | LDAPLookupError:
    """Look up, transform and load an LDAP person, or return why that failed."""
    connector = LDAPConnector.get()
    try:
        ldap_person = connector.get_person(**query)
    except (EmptySearchResultError, FoundMoreThanOneError) as error:
        return error

    extracted_organizational_units = {
        unit.identifierInPrimarySource: unit
        for unit in get_extracted_organizational_units()
    }
    rki_organization_id = get_wikidata_extracted_organization_id_by_name("RKI")
    if not rki_organization_id:
        msg = "RKI wikidata organization not found"
        raise EmptySearchResultError(msg)

    extracted_person = transform_ldap_person_to_extracted_person(
        ldap_person,
        get_extracted_primary_source_id_by_name("ldap"),
        extracted_organizational_units,
        rki_organization_id,
    )
    load([extracted_person])
    return extracted_person


@lru_cache(maxsize=1024)
def _cached_ldap_contact_point(mail: str) -> ExtractedContactPoint | LDAPLookupError:
    """Look up, transform and load an LDAP contact point, or return why that failed."""
    connector = LDAPConnector.get()
    try:
        functional_account = connector.get_functional_account(mail=mail)
    except (EmptySearchResultError, FoundMoreThanOneError) as error:
        return error
    extracted_contact_point = (
        transform_ldap_functional_account_to_extracted_contact_point(
            functional_account,
            get_extracted_primary_source_id_by_name("ldap"),
        )
    )
    load([extracted_contact_point])
    return extracted_contact_point


@overload
def get_ldap_extracted_person_by_query(
    *, missing_ok: Literal[False] = False, **query: Unpack[LDAPPersonQuery]
) -> ExtractedPerson: ...


@overload
def get_ldap_extracted_person_by_query(
    *, missing_ok: Literal[True], **query: Unpack[LDAPPersonQuery]
) -> ExtractedPerson | None: ...


def get_ldap_extracted_person_by_query(
    *, missing_ok: bool = False, **query: Unpack[LDAPPersonQuery]
) -> ExtractedPerson | None:
    """Look up an LDAP person, load it and return it.

    Args:
        missing_ok: Return None instead of raising, if not exactly one person matches
        query: Filters for the lookup, see `LDAPPersonQuery`

    Raises:
        EmptySearchResultError: If no person matches and `missing_ok` is False
        FoundMoreThanOneError: If several persons match and `missing_ok` is False

    Returns:
        Extracted person, or None if not exactly one matches and `missing_ok` is set
    """
    return _unwrap(_cached_ldap_person(**query), missing_ok=missing_ok)


@overload
def get_ldap_merged_person_id_by_query(
    *, missing_ok: Literal[False] = False, **query: Unpack[LDAPPersonQuery]
) -> MergedPersonIdentifier: ...


@overload
def get_ldap_merged_person_id_by_query(
    *, missing_ok: Literal[True], **query: Unpack[LDAPPersonQuery]
) -> MergedPersonIdentifier | None: ...


def get_ldap_merged_person_id_by_query(
    *, missing_ok: bool = False, **query: Unpack[LDAPPersonQuery]
) -> MergedPersonIdentifier | None:
    """Look up an LDAP person, load it and return its merged ID.

    Args:
        missing_ok: Return None instead of raising, if not exactly one person matches
        query: Filters for the lookup, see `LDAPPersonQuery`

    Raises:
        EmptySearchResultError: If no person matches and `missing_ok` is False
        FoundMoreThanOneError: If several persons match and `missing_ok` is False

    Returns:
        Merged person ID, or None if not exactly one matches and `missing_ok` is set
    """
    person = _unwrap(_cached_ldap_person(**query), missing_ok=missing_ok)
    return person.stableTargetId if person else None


@overload
def get_ldap_extracted_contact_point_by_mail(
    *, mail: str, missing_ok: Literal[False] = False
) -> ExtractedContactPoint: ...


@overload
def get_ldap_extracted_contact_point_by_mail(
    *, mail: str, missing_ok: Literal[True]
) -> ExtractedContactPoint | None: ...


def get_ldap_extracted_contact_point_by_mail(
    *, mail: str, missing_ok: bool = False
) -> ExtractedContactPoint | None:
    """Look up an LDAP contact point by mail, load it and return it.

    Args:
        mail: Functional account mail
        missing_ok: Return None instead of raising, if not exactly one account matches

    Raises:
        EmptySearchResultError: If no account matches and `missing_ok` is False
        FoundMoreThanOneError: If several accounts match and `missing_ok` is False

    Returns:
        Extracted contact point, or None if not exactly one matches and `missing_ok`
        is set
    """
    return _unwrap(_cached_ldap_contact_point(mail), missing_ok=missing_ok)


@overload
def get_ldap_merged_contact_id_by_mail(
    *, mail: str, missing_ok: Literal[False] = False
) -> MergedContactPointIdentifier: ...


@overload
def get_ldap_merged_contact_id_by_mail(
    *, mail: str, missing_ok: Literal[True]
) -> MergedContactPointIdentifier | None: ...


def get_ldap_merged_contact_id_by_mail(
    *, mail: str, missing_ok: bool = False
) -> MergedContactPointIdentifier | None:
    """Look up an LDAP contact point by mail, load it and return its merged ID.

    Args:
        mail: Functional account mail
        missing_ok: Return None instead of raising, if not exactly one account matches

    Raises:
        EmptySearchResultError: If no account matches and `missing_ok` is False
        FoundMoreThanOneError: If several accounts match and `missing_ok` is False

    Returns:
        Merged contact point ID, or None if not exactly one matches and `missing_ok`
        is set
    """
    contact_point = _unwrap(_cached_ldap_contact_point(mail), missing_ok=missing_ok)
    return contact_point.stableTargetId if contact_point else None
