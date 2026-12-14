from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock, call

import pytest

from mex.common.models import (
    ExtractedOrganization,
    ItemsContainer,
    MergedBibliographicResource,
)
from mex.common.types import (
    MergedContactPointIdentifier,
    MergedOrganizationalUnitIdentifier,
    MergedPersonIdentifier,
)
from mex.extractors.invenio.main import (
    invenio_contact_points_and_units,
    invenio_fallback_contact_identifiers,
    invenio_items,
    invenio_items_without_actors,
    invenio_persons,
    invenio_sink_load,
)
from mex.extractors.pipeline import run_job_in_process
from mex.extractors.settings import ExtractorsSettings
from mex.extractors.sinks.ndjson import NdjsonSink
from mex.extractors.sinks.s3 import S3Sink
from mex.extractors.utils import model_copy_validated

if TYPE_CHECKING:
    from mex.extractors.invenio.models import InvenioItemsLike


@pytest.mark.usefixtures(
    "mocked_backend_invenio",
    "mocked_s3sink_client",
)
def test_run() -> None:
    assert run_job_in_process("invenio")


@pytest.mark.usefixtures("mocked_backend_invenio")
def test_invenio_items_without_actors(mocked_backend_invenio: MagicMock) -> None:
    container = cast("InvenioItemsLike", invenio_items_without_actors())
    assert len(container.items) == 1
    assert isinstance(container.items[0], MergedBibliographicResource)
    assert mocked_backend_invenio.fetch_all_publishable_merged_items.call_args_list == [
        call(
            publishing_target="invenio",
            query_string=None,
            entity_type=[
                "MergedAccessPlatform",
                "MergedActivity",
                "MergedBibliographicResource",
                "MergedDistribution",
                "MergedLocation",
                "MergedOrganization",
                "MergedResource",
                "MergedResourceSeries",
                "MergedVariable",
                "MergedVariableGroup",
            ],
            reference_filters=None,
        ),
    ]


@pytest.mark.usefixtures("mocked_backend_invenio")
def test_invenio_persons(mocked_backend_invenio: MagicMock) -> None:
    container = cast("InvenioItemsLike", invenio_persons())
    assert len(container.items) == 1
    assert mocked_backend_invenio.fetch_all_publishable_merged_items.call_args_list == [
        call(
            publishing_target="invenio",
            query_string=None,
            entity_type=["MergedPerson"],
            reference_filters=None,
        ),
        call(
            publishing_target="invenio",
            query_string=None,
            entity_type=["MergedConsent"],
            reference_filters=None,
        ),
    ]


def test_invenio_contact_points_and_units(
    mocked_backend_invenio: MagicMock,
) -> None:
    container = cast("InvenioItemsLike", invenio_contact_points_and_units())
    assert len(container.items) == 2
    assert mocked_backend_invenio.fetch_all_publishable_merged_items.call_args_list == [
        call(
            publishing_target="invenio",
            query_string=None,
            entity_type=["MergedContactPoint", "MergedOrganizationalUnit"],
            reference_filters=None,
        )
    ]


@pytest.mark.usefixtures("mocked_backend_invenio")
def test_invenio_fallback_contact_identifiers() -> None:
    identifiers = invenio_fallback_contact_identifiers()
    assert identifiers == [MergedContactPointIdentifier("fakeFakeContact")]


@pytest.mark.usefixtures("mocked_backend_invenio")
def test_invenio_items(
    mocked_invenio_fallback_unit_identifiers_by_person: dict[
        MergedPersonIdentifier, list[MergedOrganizationalUnitIdentifier]
    ],
) -> None:
    container = cast(
        "InvenioItemsLike",
        invenio_items(
            invenio_items_without_actors(),
            invenio_persons(),
            invenio_contact_points_and_units(),
            invenio_fallback_contact_identifiers(),
            mocked_invenio_fallback_unit_identifiers_by_person,
        ),
    )
    assert len(container.items) == 4


@pytest.mark.parametrize(
    ("sink_name", "sink_class"),
    [
        pytest.param("s3", S3Sink),
        pytest.param("ndjson", NdjsonSink),
    ],
)
def test_invenio_sink_load(
    extracted_organization_rki: ExtractedOrganization,
    monkeypatch: pytest.MonkeyPatch,
    sink_name: str,
    sink_class: type[Any],
) -> None:
    settings = ExtractorsSettings.get()
    monkeypatch.setattr(
        settings,
        "invenio",
        model_copy_validated(settings.invenio, {"sink": sink_name}),
    )

    sink = MagicMock()
    sink.load.return_value = iter(())

    get_mock = MagicMock(return_value=sink)
    monkeypatch.setattr(sink_class, "get", get_mock)

    invenio_sink_load(ItemsContainer(items=[extracted_organization_rki]))

    get_mock.assert_called_once_with()
    sink.load.assert_called_once_with([extracted_organization_rki])
