from typing import TYPE_CHECKING

import pytest

from mex.extractors.igs.extract import (
    extract_endpoint_counts,
    extract_igs_contact_points_by_mail,
    extract_igs_schemas,
    extract_seq_repo_resource_ids_by_pathogen,
)

if TYPE_CHECKING:
    from mex.common.models import (
        AccessPlatformMapping,
        ExtractedContactPoint,
        ExtractedResource,
        ResourceMapping,
    )
    from mex.extractors.igs.model import IGSSchema


@pytest.mark.usefixtures("mocked_igs")
def test_extract_igs_schemas() -> None:
    schemas = extract_igs_schemas()
    assert schemas["igsmodels__enums__Pathogen"].model_dump() == {
        "enum": ["PATHOGEN"],
        "type": "string",
    }
    assert schemas["SchemaCreation"].model_dump() == {
        "properties": {
            "schemas": {
                "type": "date",
                "items": {"$ref": "#/components/schemas/Pathogen"},
                "title": "test_title",
            },
        }
    }


@pytest.mark.usefixtures("mocked_igs")
def test_extract_endpoint_counts(
    igs_resource_mapping: ResourceMapping, igs_schemas: dict[str, IGSSchema]
) -> None:
    endpoint_counts = extract_endpoint_counts(igs_resource_mapping, igs_schemas)
    assert endpoint_counts == {
        "/test/count": "7",
        "pathogen_PATHOGEN": "4",
        "/uploads/count": "5",
    }


@pytest.mark.usefixtures("mocked_ldap")
def test_extract_igs_contact_points_by_mail(
    igs_resource_mapping: ResourceMapping,
    igs_access_platform_mapping: AccessPlatformMapping,
    contact_point: ExtractedContactPoint,
) -> None:
    contact_points = extract_igs_contact_points_by_mail(
        igs_resource_mapping, igs_access_platform_mapping
    )
    assert contact_points == {"contactc@rki.de": contact_point}


def test_extract_seq_repo_resource_ids_by_pathogen(
    seq_repo_resources: list[ExtractedResource], igs_schemas: dict[str, IGSSchema]
) -> None:
    ids_by_pathogen = extract_seq_repo_resource_ids_by_pathogen(
        seq_repo_resources, igs_schemas
    )

    assert ids_by_pathogen == {"PATHOGEN": [seq_repo_resources[0].stableTargetId]}
