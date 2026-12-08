from pydantic import Field

from mex.common.models import BaseModel


class InvenioSettings(BaseModel):
    """Settings submodel definition for the invenio publishing pipeline."""

    skip_entity_types: list[str] = Field(
        ["MergedPrimarySource", "MergedConsent"],
        description="Skip publishing items with these types.",
    )
    allowed_person_primary_sources: list[str] = Field(
        ["endnote"],
        description="Allow persons from these primary sources to be published.",
    )
    sink: str = Field(
        "s3",
        description="Invenio publishing sink: 'ndjson' or 's3'",
    )
