import re
from typing import TYPE_CHECKING

from mex.common.models import (
    ActivityMapping,
    ExtractedActivity,
    ExtractedOrganization,
    MappingFieldList,
)
from mex.common.types import (
    Link,
    MergedOrganizationIdentifier,
    MergedPersonIdentifier,
    Text,
    TextLanguage,
    Theme,
)
from mex.extractors.logging import watch_progress
from mex.extractors.organigram.helpers import get_unit_merged_id_by_synonym
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)
from mex.extractors.sinks import load

if TYPE_CHECKING:
    from collections.abc import Iterable

    from mex.extractors.international_projects.models.source import (
        InternationalProjectsSource,
    )

# optional http(s) scheme, dot-separated domain whose last part (TLD) contains at
# least one letter, optional path without spaces, e.g. "www.example.org"
URL_PATTERN = re.compile(r"(https?://)?[\w-]+(\.[\w-]+)*\.[\w-]*[a-zA-Z][\w-]*(/\S*)?")


def transform_international_projects_source_to_extracted_activity(
    source: InternationalProjectsSource,
    international_projects_activity: ActivityMapping,
    person_stable_target_ids_by_query_string: dict[str, list[MergedPersonIdentifier]],
    funding_sources_stable_target_id_by_query: dict[str, MergedOrganizationIdentifier],
    partner_organizations_stable_target_id_by_query: dict[
        str, MergedOrganizationIdentifier
    ],
) -> ExtractedActivity | None:
    """Transform international projects source to extracted activity.

    Args:
        source: international projects sources
        international_projects_activity: activity mapping model with default values
        person_stable_target_ids_by_query_string: Mapping from author query
                                                  to person stable target ID
        funding_sources_stable_target_id_by_query: Mapping from funding sources
                                                   to organization stable target ID
        partner_organizations_stable_target_id_by_query: Mapping from partner orgs to
                                                         their stable target ID

    Returns:
        ExtractedActivity or None if it was filtered out
    """
    if not source.full_project_name and not source.project_abbreviation:
        return None

    project_lead = [
        person_id
        for query in source.get_project_lead_persons()
        if (found_person_ids := person_stable_target_ids_by_query_string.get(query))
        for person_id in found_person_ids
    ]

    project_lead_rki_unit = []
    for unit in source.get_project_lead_rki_units():
        if (
            transformed_units
            := international_projects_activity.responsibleUnit.get_transform_values(
                unit
            )
        ):
            unit = transformed_units[0]  # noqa: PLW2901
        if found_unit := get_unit_merged_id_by_synonym(unit):
            project_lead_rki_unit.extend(found_unit)

    if not project_lead_rki_unit:
        return None

    additional_rki_units = [
        unit_id
        for unit in source.get_additional_rki_units()
        if (found_unit_ids := get_unit_merged_id_by_synonym(unit))
        for unit_id in found_unit_ids
    ]

    activity_type_mapping = international_projects_activity.activityType
    activity_type = (
        activity_type_mapping.get_mapped_values(source.funding_type)
        or activity_type_mapping.get_static_values()
        or []
    )[0]

    theme = international_projects_activity.theme

    return ExtractedActivity(
        title=[Text(language=TextLanguage.EN, value=source.full_project_name)],
        activityType=activity_type,
        alternativeTitle=source.project_abbreviation or [],
        contact=project_lead_rki_unit,
        involvedPerson=project_lead,
        involvedUnit=additional_rki_units,
        start=source.start_date,
        end=source.end_date,
        responsibleUnit=project_lead_rki_unit,
        identifierInPrimarySource=(
            source.rki_internal_project_number.replace("\n", "/")
            or source.project_abbreviation
        ),
        funderOrCommissioner=get_or_create_partner_organization(
            source.get_funding_sources(),
            funding_sources_stable_target_id_by_query,
        ),
        externalAssociate=(
            get_or_create_partner_organization(
                source.partner_organization,
                partner_organizations_stable_target_id_by_query,
            )
            if source.partner_organization
            else []
        ),
        hadPrimarySource=get_extracted_primary_source_id_by_name(
            "international-projects"
        ),
        fundingProgram=source.funding_program or [],
        shortName=source.project_abbreviation or [],
        theme=get_theme_for_activity_or_topic(
            theme, source.activity1, source.activity2, source.topic1, source.topic2
        ),
        website=(
            [Link(url=source.website)] if URL_PATTERN.fullmatch(source.website) else []
        ),
    )


def transform_international_projects_sources_to_extracted_activities(
    international_projects_sources: Iterable[InternationalProjectsSource],
    international_projects_activity: ActivityMapping,
    person_stable_target_ids_by_query_string: dict[str, list[MergedPersonIdentifier]],
    funding_sources_stable_target_id_by_query: dict[str, MergedOrganizationIdentifier],
    partner_organizations_stable_target_id_by_query: dict[
        str, MergedOrganizationIdentifier
    ],
) -> list[ExtractedActivity]:
    """Transform international projects sources to extracted activity.

    Args:
        international_projects_sources: international projects sources
        international_projects_activity: activity mapping model with default values
        person_stable_target_ids_by_query_string: Mapping from author query
                                                  to person stable target ID
        funding_sources_stable_target_id_by_query: Mapping from funding sources
                                                   to organization stable target ID
        partner_organizations_stable_target_id_by_query: Mapping from partner orgs to
                                                         their stable target ID

    Returns:
        List of ExtractedActivity instances
    """
    return [
        activity
        for source in watch_progress(
            international_projects_sources,
            "transform_international_projects_sources_to_extracted_activities",
        )
        if (
            activity := transform_international_projects_source_to_extracted_activity(
                source,
                international_projects_activity,
                person_stable_target_ids_by_query_string,
                funding_sources_stable_target_id_by_query,
                partner_organizations_stable_target_id_by_query,
            )
        )
    ]


def get_theme_for_activity_or_topic(
    themes: MappingFieldList[list[Theme]],
    activity1: str,
    activity2: str,
    topic1: str,
    topic2: str,
) -> list[Theme]:
    """Get theme identifier for activities and topics.

    Args:
        themes: theme extracted from mapping
        activity1: activity 1 from the international-projects raw data file
        activity2: activity 2 from the international-projects raw data file
        topic1: topic 1 from the international-projects raw data file
        topic2: topic 2 from the international-projects raw data file

    Returns:
        Sorted list of Theme
    """
    theme_set = {
        *(themes[0].get_static_values() or []),
        *(themes[1].get_static_values() or []),
    }
    for activity in (activity1, activity2):
        theme_set.update(themes[0].get_mapped_values(activity))
    for topic in (topic1, topic2):
        theme_set.update(themes[1].get_mapped_values(topic))

    return sorted(theme_set, key=lambda x: x.name)


def get_or_create_partner_organization(
    partner_organization: list[str],
    extracted_organizations: dict[str, MergedOrganizationIdentifier],
) -> list[MergedOrganizationIdentifier]:
    """Get partner organizations merged ids.

    Args:
        partner_organization: partner organizations from the source
        extracted_organizations: merged organization identifier extracted from wikidata

    Returns:
        list of matched or created merged organization identifier
    """
    final_partner_organizations: list[MergedOrganizationIdentifier] = []
    for partner_org in partner_organization:
        if wpo := extracted_organizations.get(partner_org):
            final_partner_organizations.append(wpo)
        elif partner_org not in ("None", "Not applicable"):
            extracted_organization = ExtractedOrganization(
                officialName=[Text(value=partner_org)],
                identifierInPrimarySource=partner_org,
                hadPrimarySource=get_extracted_primary_source_id_by_name(
                    "international-projects"
                ),
            )
            load([extracted_organization])
            final_partner_organizations.append(
                MergedOrganizationIdentifier(extracted_organization.stableTargetId)
            )
    return final_partner_organizations
