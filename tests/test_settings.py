from typing import TYPE_CHECKING

import pytest

from mex.common.settings import SETTINGS_STORE
from mex.extractors.settings import ExtractorsSettings

if TYPE_CHECKING:
    from pytest import MonkeyPatch


def test_settings(monkeypatch: MonkeyPatch) -> None:
    SETTINGS_STORE.reset()
    monkeypatch.setenv("MEX_ARTIFICIAL__SEED", "12")
    settings = ExtractorsSettings.get()
    assert settings.open_data.url == "https://zenodo"
    assert settings.open_data.community_rki == "robertkochinstitut"


@pytest.mark.parametrize(
    "prefix",
    ["MEX_EXTRACTORS_PUBLISHER__", "MEX_EXTRACTORS_INVENIO__"],
    ids=["bw-compat", "current"],
)
def test_invenio_settings_env(monkeypatch: MonkeyPatch, prefix: str) -> None:
    monkeypatch.setenv(f"{prefix}SINK", "ndjson")
    monkeypatch.setenv(f"{prefix}SKIP_ENTITY_TYPES", '["MergedConsent"]')
    settings = ExtractorsSettings()
    assert settings.invenio.sink == "ndjson"
    assert settings.invenio.skip_entity_types == ["MergedConsent"]


@pytest.mark.parametrize(
    "prefix",
    ["MEX_EXTRACTORS_PUBLISHER__", "MEX_EXTRACTORS_DOWNLOADABLE_FILES__"],
    ids=["bw-compat", "current"],
)
def test_downloadable_files_settings_env(monkeypatch: MonkeyPatch, prefix: str) -> None:
    monkeypatch.setenv(f"{prefix}DEPARTMENTS_FOR_PUBLICATIONS_CSV", '["FG1"]')
    settings = ExtractorsSettings()
    assert settings.downloadable_files.departments_for_publications_csv == ["FG1"]
