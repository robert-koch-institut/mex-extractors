from pydantic import Field

from mex.common.models import BaseModel


class InvenioSettings(BaseModel):
    """Settings submodel definition for the invenio publishing pipeline."""

    skip_entity_types: list[str] = Field(
        ["MergedPrimarySource", "MergedConsent"],
        description="Skip publishing items with these types.",
    )
    sink: str = Field(
        "s3",
        description="Invenio publishing sink: 'ndjson' or 's3'",
    )
