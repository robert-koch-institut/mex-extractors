from typing import Protocol, runtime_checkable

from mex.common.models import AnyMergedModel


@runtime_checkable
class InvenioItemsLike(Protocol):
    """Structural invenio items type to conform to Dagster asset boundaries."""

    items: list[AnyMergedModel]
