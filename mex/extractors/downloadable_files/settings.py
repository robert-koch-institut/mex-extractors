from pydantic import Field

from mex.common.models import BaseModel
from mex.common.types import AssetsPath


class DownloadableFilesSettings(BaseModel):
    """Settings submodel definition for the downloadable files publishing pipeline."""

    mapping_path: AssetsPath = Field(
        AssetsPath("mappings"),
        description=(
            "Path to the directory with the filter mapping files containing the "
            "default values, absolute path or relative to `assets_dir`."
        ),
    )
    departments_for_publications_csv: list[str] = Field(
        ["PRNT", "fg99"],
        description="list of departments for which to publish publications.",
    )
