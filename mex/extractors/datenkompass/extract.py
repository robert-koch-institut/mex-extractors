from typing import TYPE_CHECKING

from mex.common.backend_api.connector import BackendApiConnector, ReferenceFilter
from mex.common.exceptions import MExError
from mex.common.identity import get_provider
from mex.common.models import MEX_PRIMARY_SOURCE_STABLE_TARGET_ID

if TYPE_CHECKING:
    from mex.common.models import AnyMergedModel
    from mex.common.types import MergedIdentifier


def get_datenkompass_merged_items(
    *,
    query_string: str | None = None,
    entity_type: list[str] | None = None,
    reference_filters: list[ReferenceFilter] | None = None,
) -> list[AnyMergedModel]:
    """Fetch merged items from backend.

    Args:
        query_string: Query string.
        entity_type: List of entity types.
        reference_filters: Advanced reference filters to search for

    Returns:
        List of merged items.
    """
    connector = BackendApiConnector.get()

    response = connector.fetch_all_publishable_merged_items(
        publishing_target="datenkompass",
        query_string=query_string,
        entity_type=entity_type,
        reference_filters=reference_filters,
    )

    return list(response)


def get_extracted_item_stable_target_ids(
    entity_type: list[str],
    reference_filters: list[ReferenceFilter] | None = None,
) -> list[MergedIdentifier]:
    """Fetch extracted items from backend and return their stableTargetId.

    Args:
        entity_type: List of entity types.
        reference_filters: Advanced reference filters to search for

    Returns:
        List of stableTargetIds of extracted items of the given entity type(s).
    """
    connector = BackendApiConnector.get()

    response = connector.fetch_extracted_items(
        entity_type=entity_type,
        reference_filters=reference_filters,
        skip=0,
        limit=1,
    )
    total_item_number = response.total
    item_number_limit = 100  # 100 is the maximum possible number per get-request

    extracted_items = []
    for item_counter in range(0, total_item_number, item_number_limit):
        extracted_items.extend(
            connector.fetch_extracted_items(
                entity_type=entity_type,
                reference_filters=reference_filters,
                skip=item_counter,
                limit=item_number_limit,
            ).items
        )

    return [item.stableTargetId for item in extracted_items]


def get_filtered_primary_source_ids(
    filtered_primary_sources: list[str] | str | None,
) -> list[str]:
    """Get a list of MergedIdentifier of filtered primary sources.

    Args:
        filtered_primary_sources: List of primary sources.

    Returns:
        List of IDs of the filtered relevant primary sources.

    Raises:
        MExError: If no primary sources are given or one cannot be found.
    """
    if not filtered_primary_sources:
        msg = "Primary sources not found."
        raise MExError(msg)

    if isinstance(filtered_primary_sources, str):
        filtered_primary_sources = [filtered_primary_sources]

    provider = get_provider()

    primary_source_ids: list[str] = []
    for fps in filtered_primary_sources:
        identities = provider.fetch(
            identifier_in_primary_source=fps,
            had_primary_source=MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
        )
        if not identities:
            msg = f"Primary source not found: {fps}"
            raise MExError(msg)
        primary_source_ids.append(identities[0].stableTargetId)
    return primary_source_ids
