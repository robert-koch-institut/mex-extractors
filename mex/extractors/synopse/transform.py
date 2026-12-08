import re
from itertools import groupby
from pathlib import PureWindowsPath
from types import NoneType
from typing import TYPE_CHECKING, get_args

from pydantic import TypeAdapter, ValidationError

from mex.common.models import (
    AccessPlatformMapping,
    ActivityMapping,
    ExtractedAccessPlatform,
    ExtractedActivity,
    ExtractedOrganization,
    ExtractedResource,
    ExtractedVariable,
    ExtractedVariableGroup,
    ResourceMapping,
)
from mex.common.types import (
    Link,
    MergedAccessPlatformIdentifier,
    MergedContactPointIdentifier,
    MergedOrganizationalUnitIdentifier,
    MergedOrganizationIdentifier,
    MergedPersonIdentifier,
    MergedVariableGroupIdentifier,
    TemporalEntity,
    Text,
    TextLanguage,
)
from mex.extractors.ldap.helpers import get_ldap_merged_contact_id_by_mail
from mex.extractors.logging import watch_progress
from mex.extractors.organigram.helpers import get_unit_merged_id_by_synonym
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)
from mex.extractors.settings import ExtractorsSettings
from mex.extractors.sinks import load
from mex.extractors.utils import text_de
from mex.extractors.wikidata.helpers import get_wikidata_location_id_by_qid_or_url

if TYPE_CHECKING:
    from collections.abc import Iterable

    from mex.extractors.synopse.models.project import ProjektUndStudienverwaltung
    from mex.extractors.synopse.models.study import MetadatenZuDatensaetzen
    from mex.extractors.synopse.models.study_overview import Datensatzuebersicht
    from mex.extractors.synopse.models.variable import Variablenuebersicht


def transform_synopse_studies_into_access_platforms(
    synopse_merged_contact_point_ids_by_query_string: dict[
        str, MergedContactPointIdentifier
    ],
    access_platform_mapping: AccessPlatformMapping,
) -> ExtractedAccessPlatform:
    """Transform synopse studies into access platforms.

    Args:
        synopse_merged_contact_point_ids_by_query_string: contact person lookup by email
        access_platform_mapping: mapping default values for access platform
    Returns:
        extracted access platform
    """
    if (
        unit_in_charge_synonym
        := access_platform_mapping.unitInCharge.get_mappable_values()
    ):
        unit_in_charge = get_unit_merged_id_by_synonym(unit_in_charge_synonym[0])
    return ExtractedAccessPlatform(
        alternativeTitle=access_platform_mapping.alternativeTitle.get_static_values(),
        contact=synopse_merged_contact_point_ids_by_query_string[
            access_platform_mapping.contact.get_mappable_values()[0]
        ],
        description=access_platform_mapping.description.get_static_values(),
        hadPrimarySource=get_extracted_primary_source_id_by_name("report-server"),
        identifierInPrimarySource=access_platform_mapping.identifierInPrimarySource.get_static_values(),
        landingPage=access_platform_mapping.landingPage.get_static_values(),
        technicalAccessibility=access_platform_mapping.technicalAccessibility.get_static_values(),
        title=access_platform_mapping.title.get_static_values(),
        unitInCharge=unit_in_charge,
    )


def transform_overviews_to_resource_lookup(
    study_overviews: list[Datensatzuebersicht],
    study_resources: list[ExtractedResource],
) -> dict[str, ExtractedResource]:
    """Transform overviews and resources into an identifier in primary source lookup.

    Args:
        study_overviews: list of Synopse Overviews
        study_resources: list of Study Resources

    Returns:
        Map from synopse variable ID to list of resource stable target IDs
    """
    resource_by_identifier_in_platform = {
        resource.identifierInPrimarySource: resource for resource in study_resources
    }
    synopse_extracted_resources_by_identifier_in_primary_source: dict[
        str, ExtractedResource
    ] = {}
    for study in study_overviews:
        if resource := resource_by_identifier_in_platform.get(
            f"{study.studien_id}-{study.titel_datenset}-{study.dstyp_id}"
        ):
            synopse_extracted_resources_by_identifier_in_primary_source[
                resource.identifierInPrimarySource
            ] = resource
        else:
            continue
    return synopse_extracted_resources_by_identifier_in_primary_source


def transform_synopse_variables_belonging_to_same_variable_group_to_mex_variables(
    variables: Iterable[Variablenuebersicht],
    synopse_variable_groups_by_identifier_in_primary_source: dict[
        str, ExtractedVariableGroup
    ],
    synopse_extracted_resources_by_identifier_in_primary_source: dict[
        str, ExtractedResource
    ],
    study_overviews: list[Datensatzuebersicht],
) -> list[ExtractedVariable]:
    """Transform Synopse variables to extracted variables.

    Args:
        variables: Iterable of Synopse Variables
        synopse_variable_groups_by_identifier_in_primary_source:
            extracted variable groups by identifier in primary source
        synopse_extracted_resources_by_identifier_in_primary_source:
            Map from synopse ID to study resource
        study_overviews: list of synopse study overviews

    Returns:
        List of ExtractedVariable
    """
    resource_identifiers_by_synopse_id: dict[str, list[str]] = {}
    for study in study_overviews:
        resource_identifiers_by_synopse_id.setdefault(study.synopse_id, []).append(
            f"{study.studien_id}-{study.titel_datenset}-{study.dstyp_id}"
        )
    # groupby requires sorted iterable
    variables = sorted(variables, key=lambda x: x.symopse_id)

    extracted_variables = []
    for symopse_id, levels_iter in watch_progress(
        groupby(variables, lambda x: x.symopse_id),
        "transform_synopse_variables_belonging_to_same_variable_group_to_mex_variables",
    ):
        levels = list(levels_iter)
        variable = levels[0]
        resource_identifiers = [
            resource_identifier
            for resource_identifier in resource_identifiers_by_synopse_id.get(
                symopse_id, []
            )
            if resource_identifier
            in synopse_extracted_resources_by_identifier_in_primary_source
        ]
        if not resource_identifiers:
            continue
        used_in = [
            synopse_extracted_resources_by_identifier_in_primary_source[
                resource_identifier
            ].stableTargetId
            for resource_identifier in resource_identifiers
        ]
        belongs_to: list[MergedVariableGroupIdentifier] = [
            synopse_variable_groups_by_identifier_in_primary_source[
                variable_group_identifier
            ].stableTargetId
            for resource_identifier in resource_identifiers
            if (
                variable_group_identifier
                := f"{variable.textbox5}-{resource_identifier}"
            )
            in synopse_variable_groups_by_identifier_in_primary_source
        ]

        extracted_variables.append(
            ExtractedVariable(
                belongsTo=belongs_to,
                codingSystem=variable.val_instrument,
                dataType=variable.textbox11,
                description=(
                    Text(value=variable.originalfrage, language=TextLanguage("de"))
                    if variable.originalfrage
                    else []
                ),
                hadPrimarySource=get_extracted_primary_source_id_by_name(
                    "report-server"
                ),
                identifierInPrimarySource=symopse_id,
                label=text_de(variable.textbox21 or variable.textbox24),
                usedIn=used_in,
                valueSet=sorted(
                    {level.textbox51 for level in levels if level.textbox51}
                ),
            )
        )
    return extracted_variables


def transform_synopse_variables_to_mex_variables(
    synopse_variables_by_thema: dict[str, list[Variablenuebersicht]],
    synopse_variable_groups_by_identifier_in_primary_source: dict[
        str, ExtractedVariableGroup
    ],
    synopse_extracted_resources_by_identifier_in_primary_source: dict[
        str, ExtractedResource
    ],
    study_overviews: list[Datensatzuebersicht],
) -> list[ExtractedVariable]:
    """Transform Synopse Variable Sets to MEx datums.

    Args:
        synopse_variables_by_thema: mapping from "Thema und Fragebogenausschnitt"
            to the variables having this value
        synopse_variable_groups_by_identifier_in_primary_source:
            extracted variable groups by identifier in primary source
        synopse_extracted_resources_by_identifier_in_primary_source:
            Map from identifier in primary source to study resource
        study_overviews: list of synopse study overviews


    Returns:
        List of ExtractedVariable
    """
    variable_group_by_thema = {
        group.identifierInPrimarySource.split("-")[0]: group
        for group in synopse_variable_groups_by_identifier_in_primary_source.values()
    }
    all_variables = []
    for thema, variables in watch_progress(
        synopse_variables_by_thema.items(),
        "transform_synopse_variables_to_mex_variables",
    ):
        if thema not in variable_group_by_thema:
            continue
        all_variables.extend(
            transform_synopse_variables_belonging_to_same_variable_group_to_mex_variables(
                variables,
                synopse_variable_groups_by_identifier_in_primary_source,
                synopse_extracted_resources_by_identifier_in_primary_source,
                study_overviews,
            )
        )
    return all_variables


def transform_synopse_variables_to_mex_variable_groups(
    synopse_variables_by_thema: dict[str, list[Variablenuebersicht]],
    synopse_extracted_resources_by_identifier_in_primary_source: dict[
        str, ExtractedResource
    ],
    study_overviews: list[Datensatzuebersicht],
) -> list[ExtractedVariableGroup]:
    """Transform Synopse Variable Sets to MEx Variable Groups.

    Args:
        synopse_variables_by_thema: mapping from "Thema und Fragebogenausschnitt"
            to the variables having this value
        synopse_extracted_resources_by_identifier_in_primary_source: Map from synopse ID
            to list of study resources
        study_overviews: list of Synopse Overviews

    Returns:
        list of extracted variable groups
    """
    study_by_studien_id = {study.studien_id: study for study in study_overviews}
    variable_groups: list[ExtractedVariableGroup] = []
    seen: list[str] = []
    for thema, variables in synopse_variables_by_thema.items():
        for variable in variables:
            if (studie_id2 := str(variable.studie_id2)) in study_by_studien_id:
                study = study_by_studien_id[studie_id2]
            else:
                continue
            resource_identifier = (
                f"{study.studien_id}-{study.titel_datenset}-{study.dstyp_id}"
            )
            identifier_in_primary_source = f"{thema}-{resource_identifier}"
            if identifier_in_primary_source in seen:
                continue
            seen.append(identifier_in_primary_source)
            if (
                resource_identifier
                in synopse_extracted_resources_by_identifier_in_primary_source
            ):
                contained_by = [
                    synopse_extracted_resources_by_identifier_in_primary_source[
                        resource_identifier
                    ].stableTargetId
                ]
            else:
                continue
            label = Text(
                value=re.sub(r"\s\(\d+\)", "", thema), language=TextLanguage("de")
            )
            if contained_by:
                variable_groups.append(
                    ExtractedVariableGroup(
                        containedBy=contained_by,
                        hadPrimarySource=get_extracted_primary_source_id_by_name(
                            "report-server"
                        ),
                        identifierInPrimarySource=identifier_in_primary_source,
                        label=label,
                    )
                )
    return variable_groups


def get_valid_typical_age(value: str | None) -> int | None:
    """Return the typical age as int, or None if the value does not validate.

    Args:
        value: raw typical age from the primary source

    Returns:
        typical age or None
    """
    if not value:
        return None
    try:
        return TypeAdapter(int).validate_python(value)
    except ValidationError:
        return None


def transform_synopse_data_to_mex_resources(  # noqa: C901, PLR0912, PLR0913, PLR0915, PLR0917
    synopse_studies: Iterable[MetadatenZuDatensaetzen],
    synopse_projects: Iterable[ProjektUndStudienverwaltung],
    extracted_activities: Iterable[ExtractedActivity],
    extracted_organization: ExtractedOrganization,
    synopse_resource: ResourceMapping,
    synopse_access_platform_id: MergedAccessPlatformIdentifier,
    synopse_merged_person_ids_by_str: dict[str, list[MergedPersonIdentifier]],
) -> list[ExtractedResource]:
    """Transform Synopse Studies to MEx resources.

    Args:
        synopse_studies: Iterable of Synopse Studies
        synopse_projects: Iterable of synopse projects
        extracted_activities: Iterable of extracted activities
        extracted_organization: extracted organization
        synopse_resource: resource default values
        synopse_merged_contact_point_ids_by_query_string: contact person lookup by email
        synopse_access_platform_id: synopse access platform id
        synopse_merged_person_ids_by_str: person ids by name

    Returns:
        list for extracted resources
    """
    settings = ExtractorsSettings.get()
    extracted_activities_by_study_ids = {
        a.identifierInPrimarySource: a for a in extracted_activities
    }
    contact_point = get_ldap_merged_contact_id_by_mail(
        mail=settings.synopse.contact_point_74
    )
    synopse_projects_by_study_ids = {p.studien_id: p for p in synopse_projects}
    description_by_study_id: dict[str, str | None] = {}
    identifier_in_primary_source_by_study_id: dict[str, str] = {}
    title_by_study_id: dict[str, Text] = {}
    extracted_resources: list[ExtractedResource] = []
    for study in synopse_studies:
        if study.studien_id in synopse_projects_by_study_ids:
            project = synopse_projects_by_study_ids[study.studien_id]
        else:
            continue
        if (
            project.verantwortliche_oe
            in synopse_resource.unitInCharge.get_mappable_values()
        ):
            continue
        access_platform: list[MergedAccessPlatformIdentifier] = []
        if str(study.dstyp_id) in synopse_resource.accessPlatform.get_mappable_values():
            access_platform.append(synopse_access_platform_id)
        if not (
            access_restrictions := synopse_resource.accessRestriction.get_mapped_values(
                study.zugangsbeschraenkung.split(":")[0]
            )
        ):
            continue
        access_restriction = access_restrictions[0]
        contact: list[
            MergedOrganizationalUnitIdentifier
            | MergedPersonIdentifier
            | MergedContactPointIdentifier
        ] = []
        if (
            contact_point
            and str(study.dstyp_id) in synopse_resource.contact.get_mappable_values()
        ):
            contact.append(contact_point)
        if project.verantwortliche_oe and (
            unit_merged_ids := get_unit_merged_id_by_synonym(project.verantwortliche_oe)
        ):
            contact.extend(unit_merged_ids)
        else:
            continue
        contributing_unit: list[MergedOrganizationalUnitIdentifier] = []
        if project.partner_intern:
            contributing_unit = [
                unit_id
                for unit in project.partner_intern.split(", ")
                if (unit_merged_ids := get_unit_merged_id_by_synonym(unit))
                for unit_id in unit_merged_ids
            ]
        contributor: list[MergedPersonIdentifier] = []
        if project.beitragende in synopse_merged_person_ids_by_str:
            contributor = synopse_merged_person_ids_by_str[project.beitragende]
        description_by_study_id[study.studien_id] = study.beschreibung
        keywords_plain = []
        if study.schlagworte_themen:
            keywords_plain += list(re.split(r"\s*,\s*", study.schlagworte_themen))
        keyword = [
            Text(value=word, language=TextLanguage.DE) for word in keywords_plain
        ]
        if not keyword:
            continue
        identifier_in_primary_source_by_study_id[study.studien_id] = (
            f"{study.studien_id}-{study.titel_datenset}-{study.dstyp_id}"
        )
        title_by_study_id[study.studien_id] = Text(
            value=study.titel_datenset, language=TextLanguage("de")
        )
        description = (
            [Text(value=study.beschreibung, language=TextLanguage.DE)]
            if study.beschreibung
            else []
        )
        if not description:
            continue
        end = TemporalEntity(study.feldende) if study.feldende else None
        has_legal_basis = (
            [Text(value=study.rechte, language=TextLanguage.DE)] if study.rechte else []
        )
        has_purpose_description = (
            [Text(value=study.zweck_der_datenverarbeitung, language=TextLanguage.DE)]
            if study.zweck_der_datenverarbeitung
            else []
        )
        related_activity = (
            [extracted_activity.stableTargetId]
            if (
                extracted_activity := extracted_activities_by_study_ids.get(
                    study.studien_id
                )
            )
            else []
        )
        modified = None
        for typ in get_args(ExtractedResource.model_fields["modified"].annotation):
            if study.datum_der_letzten_aenderung and typ is not NoneType:
                try:
                    modified = typ(study.datum_der_letzten_aenderung)
                    break
                except ValidationError, ValueError:
                    continue
        population_coverage = (
            [Text(value=study.bevoelkerungsabdeckung, language=TextLanguage.DE)]
            if study.bevoelkerungsabdeckung
            else []
        )
        provenance = (
            [Text(value=study.herkunft_der_daten, language=TextLanguage.DE)]
            if study.herkunft_der_daten
            else []
        )
        resource_creation_method = (
            synopse_resource.resourceCreationMethod.get_mapped_values(
                project.studien_art_typ or ""
            )
        )
        if not resource_creation_method:
            continue
        resource_type_specific = (
            [Text(value=project.studien_art_typ, language=TextLanguage.DE)]
            if project.studien_art_typ
            else []
        )
        rights = synopse_resource.rights.get_mapped_values(str(study.dstyp_id))

        spatial = (
            [
                location_id
                for url in study.raeumlicher_bezug.split(", ")
                if (location_id := get_wikidata_location_id_by_qid_or_url(url))
            ]
            if study.raeumlicher_bezug
            else []
        )
        start = TemporalEntity(study.feldstart) if study.feldstart else None

        theme = (
            synopse_resource.theme.get_mapped_values(study.studien_id)
            or synopse_resource.theme.get_static_values()
        )
        unit_in_charge = get_unit_merged_id_by_synonym(project.verantwortliche_oe)
        if not unit_in_charge:
            continue
        extracted_resources.append(
            ExtractedResource(
                accessPlatform=access_platform,
                accessRestriction=access_restriction,
                contact=contact,
                contributingUnit=contributing_unit,
                contributor=contributor,
                description=description,
                end=end,
                hasLegalBasis=has_legal_basis,
                hadPrimarySource=get_extracted_primary_source_id_by_name(
                    "report-server"
                ),
                hasPurpose=synopse_resource.hasPurpose.get_static_values(),
                hasPurposeDescription=has_purpose_description,
                healthCategory=synopse_resource.healthCategory.get_static_values(),
                identifierInPrimarySource=identifier_in_primary_source_by_study_id[
                    study.studien_id
                ],
                keyword=keyword,
                language=synopse_resource.language.get_static_values(),
                maxTypicalAge=get_valid_typical_age(study.typisches_alter_max),
                minTypicalAge=get_valid_typical_age(study.typisches_alter_min),
                modified=modified,
                populationCoverage=population_coverage,
                provenance=provenance,
                publisher=[extracted_organization.stableTargetId],
                relatedActivity=related_activity,
                resourceCreationMethod=resource_creation_method,
                resourceTypeGeneral=synopse_resource.resourceTypeGeneral.get_static_values(),
                resourceTypeSpecific=resource_type_specific,
                rights=rights,
                spatial=spatial,
                start=start,
                theme=theme,
                title=title_by_study_id[study.studien_id],
                unitInCharge=unit_in_charge,
            )
        )
    return extracted_resources


def transform_synopse_projects_to_mex_activities(
    synopse_projects: Iterable[ProjektUndStudienverwaltung],
    contributor_merged_ids_by_name: dict[str, list[MergedPersonIdentifier]],
    synopse_activity: ActivityMapping,
    synopse_merged_organization_ids_by_query_string: dict[
        str, MergedOrganizationIdentifier
    ],
) -> list[ExtractedActivity]:
    """Transform synopse projects into MEx activities.

    Args:
        synopse_projects: Iterable of synopse projects
        contributor_merged_ids_by_name: Mapping from person names to contributor IDs
        synopse_activity: synopse activity default values
        synopse_merged_organization_ids_by_query_string: merged organization ids by org
                                                         name

    Returns:
        list of extracted activities
    """
    return [
        activity
        for project in synopse_projects
        if (
            activity := transform_synopse_project_to_activity(
                project,
                contributor_merged_ids_by_name,
                synopse_activity,
                synopse_merged_organization_ids_by_query_string,
            )
        )
    ]


def transform_synopse_project_to_activity(  # noqa: C901, PLR0912
    synopse_project: ProjektUndStudienverwaltung,
    contributor_merged_ids_by_name: dict[str, list[MergedPersonIdentifier]],
    synopse_activity: ActivityMapping,
    synopse_merged_organization_ids_by_query_string: dict[
        str, MergedOrganizationIdentifier
    ],
) -> ExtractedActivity | None:
    """Transform a synopse project into a MEx activity.

    Args:
        synopse_project: a synopse project
        contact_merged_ids_by_emails: Mapping from LDAP emails to contact IDs
        contributor_merged_ids_by_name: Mapping from person names to contributor IDs
        synopse_activity: synopse activity default values
        synopse_merged_organization_ids_by_query_string: merged organization ids by org
                                                         name

    Returns:
        extracted activity
    """
    contact = None
    if synopse_project.verantwortliche_oe is not None:
        contact = get_unit_merged_id_by_synonym(synopse_project.verantwortliche_oe)
    if contact is None:
        return None
    documentation = None
    if projektdokumentation := synopse_project.projektdokumentation:
        try:
            path_line, *remaining_lines = projektdokumentation.strip().splitlines()
            title_lines = [line for line in remaining_lines if line.startswith("-")]
            documentation = Link(
                url=PureWindowsPath(path_line).as_uri(), title="\n".join(title_lines)
            )
        except ValueError:
            pass  # TODO(HS): handle relative paths

    involved_units = [
        merged_id
        for unit in (synopse_project.partner_intern or "").split(", ")
        if (merged_ids := get_unit_merged_id_by_synonym(unit.strip()))
        for merged_id in merged_ids
    ]

    if synopse_project.verantwortliche_oe and any(
        get_unit_merged_id_by_synonym(synonym)
        for synonym in synopse_project.verantwortliche_oe.split(" ,")
    ):
        responsible_unit = [
            unit_id
            for synonym in synopse_project.verantwortliche_oe.split(" ,")
            if (unit_ids := get_unit_merged_id_by_synonym(synonym))
            for unit_id in unit_ids
        ]
    else:
        fg21_ids = get_unit_merged_id_by_synonym("FG21")
        responsible_unit = fg21_ids or []
    external_associate = []
    if synopse_project.partner_extern:
        for org in synopse_project.partner_extern.split(", "):
            if org in synopse_merged_organization_ids_by_query_string:
                external_associate.append(
                    synopse_merged_organization_ids_by_query_string[org]
                )
            else:
                extracted_organization = ExtractedOrganization(
                    officialName=org,
                    identifierInPrimarySource=org,
                    hadPrimarySource=get_extracted_primary_source_id_by_name(
                        "report-server"
                    ),
                )
                load([extracted_organization])
                external_associate.append(
                    MergedOrganizationIdentifier(extracted_organization.stableTargetId)
                )

    funder_or_commissioner = []
    if synopse_project.auftraggeber:
        for org in synopse_project.auftraggeber.split(", "):
            if org in synopse_merged_organization_ids_by_query_string:
                funder_or_commissioner.append(
                    synopse_merged_organization_ids_by_query_string[org]
                )
            else:
                extracted_organization = ExtractedOrganization(
                    officialName=org,
                    identifierInPrimarySource=org,
                    hadPrimarySource=get_extracted_primary_source_id_by_name(
                        "report-server"
                    ),
                )
                load([extracted_organization])
                funder_or_commissioner.append(
                    MergedOrganizationIdentifier(extracted_organization.stableTargetId)
                )
    involved_person = []
    if synopse_project.beitragende:
        involved_person = (
            contributor_merged_ids_by_name.get(synopse_project.beitragende) or []
        )
    theme = (
        synopse_activity.theme.get_mapped_values(synopse_project.studien_id)
        or synopse_activity.theme.get_static_values()
    )

    return ExtractedActivity(
        abstract=text_de(synopse_project.beschreibung_studie),
        activityType=synopse_activity.activityType.get_static_values(),
        contact=contact,
        documentation=documentation,
        end=(
            TemporalEntity(synopse_project.projektende)
            if synopse_project.projektende
            else None
        ),
        externalAssociate=external_associate,
        funderOrCommissioner=funder_or_commissioner,
        hadPrimarySource=get_extracted_primary_source_id_by_name("report-server"),
        identifierInPrimarySource=synopse_project.studien_id,
        involvedPerson=involved_person,
        involvedUnit=involved_units,
        responsibleUnit=responsible_unit,
        shortName=Text(value=synopse_project.studie, language=TextLanguage.DE),
        start=(
            TemporalEntity(synopse_project.projektbeginn)
            if synopse_project.projektbeginn
            else None
        ),
        theme=theme,
        title=text_de(synopse_project.projekt_studientitel or synopse_project.studie),
    )
