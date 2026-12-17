from typing import TYPE_CHECKING

from mex.common.models import (
    ExtractedActivity,
    ExtractedOrganization,
    ExtractedResource,
    ResourceMapping,
)
from mex.common.types import (
    Link,
    LinkLanguage,
    MergedContactPointIdentifier,
    MergedOrganizationalUnitIdentifier,
    MergedOrganizationIdentifier,
    Text,
    Theme,
)
from mex.extractors.ldap.helpers import (
    get_ldap_extracted_person_by_query,
    get_ldap_merged_contact_id_by_mail,
    get_ldap_merged_person_id_by_query,
)
from mex.extractors.logging import watch_progress
from mex.extractors.organigram.helpers import get_unit_merged_id_by_synonym
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)
from mex.extractors.sinks import load
from mex.extractors.utils import text_de, texts_de
from mex.extractors.wikidata.helpers import get_wikidata_location_id_by_qid_or_url

if TYPE_CHECKING:
    from collections.abc import Iterable

    from mex.extractors.biospecimen.models.source import BiospecimenResource

MESH_URL_PREFIX = "http://id.nlm.nih.gov/mesh/"


def resolve_biospecimen_contacts(
    kontakte: Iterable[str],
) -> list[MergedOrganizationalUnitIdentifier | MergedContactPointIdentifier]:
    """Resolve biospecimen contacts to units or contact points.

    For email addresses of persons, the units the person is a member of are used.
    For email addresses of functional accounts, the contact point is used.
    For any other value, the unit is matched with the organigram.

    Args:
        kontakte: raw contact values

    Returns:
        list of resolved contact identifiers
    """
    contacts: list[
        MergedOrganizationalUnitIdentifier | MergedContactPointIdentifier
    ] = []
    for kontakt in kontakte:
        if "@" in kontakt:
            if person := get_ldap_extracted_person_by_query(mail=kontakt):
                contacts.extend(person.memberOf)
            elif contact_point_id := get_ldap_merged_contact_id_by_mail(mail=kontakt):
                contacts.append(contact_point_id)
        elif unit_ids := get_unit_merged_id_by_synonym(kontakt):
            contacts.extend(unit_ids)
    return list(dict.fromkeys(contacts))


def transform_biospecimen_resource_to_mex_resource(
    biospecimen_resources: Iterable[BiospecimenResource],
    extracted_organization_rki: ExtractedOrganization,
    synopse_extracted_activities: Iterable[ExtractedActivity],
    resource_mapping: ResourceMapping,
    extracted_organizations: dict[str, MergedOrganizationIdentifier],
) -> list[ExtractedResource]:
    """Transform Biospecimen resources to extracted resources.

    Args:
        biospecimen_resources: Biospecimen resources
        extracted_organization_rki: extracted organization
        synopse_extracted_activities: extracted synopse activities
        resource_mapping: resource mapping model with default values
        extracted_organizations: extracted organizations by label

    Returns:
        List of ExtractedResource instances
    """
    synopse_stable_target_id_by_studien_id = {
        activity.identifierInPrimarySource: activity.stableTargetId
        for activity in synopse_extracted_activities
    }
    resources = []
    for resource in watch_progress(
        biospecimen_resources, "transform_biospecimen_resource_to_mex_resource"
    ):
        identifier_in_primary_source = (
            f"{resource.file_name.split('.')[0]}_{resource.sheet_name}"
        )
        contact = resolve_biospecimen_contacts(resource.kontakt)
        access_restrictions = resource_mapping.accessRestriction.get_mapped_values(
            resource.zugriffsbeschraenkung
        )
        if not access_restrictions:
            raise KeyError(resource.zugriffsbeschraenkung)
        anonymization_pseudonymization = (
            resource_mapping.anonymizationPseudonymization.get_mapped_values(
                resource.anonymisiert_pseudonymisiert
            )
            if resource.anonymisiert_pseudonymisiert
            else []
        )
        contributor = [
            person_id
            for mail in dict.fromkeys(resource.mitwirkende_personen)
            if (person_id := get_ldap_merged_person_id_by_query(mail=mail))
        ]
        external_partner = (
            [
                get_or_create_externe_partner(
                    resource.externe_partner, extracted_organizations
                )
            ]
            if resource.externe_partner
            else []
        )
        documentation = (
            Link(
                language=LinkLanguage.DE,
                title=resource.weiterfuehrende_dokumentation_titel,
                url=resource.weiterfuehrende_dokumentation_url_oder_dateipfad,
            )
            if resource.weiterfuehrende_dokumentation_url_oder_dateipfad
            else None
        )
        has_code_values = resource.id_loinc
        keyword: list[Text | Link] = [*texts_de(resource.schlagworte)]
        keyword.extend(
            Link(
                language=LinkLanguage.EN,
                title=term.label,
                url=f"{MESH_URL_PREFIX}{term.id}",
            )
            for term in resource.id_mesh_begriff
        )
        related_activity = [
            activity_id
            for studien_id in resource.studienbezug
            if (activity_id := synopse_stable_target_id_by_studien_id.get(studien_id))
        ]
        resource_type_general = (
            resource_mapping.resourceTypeGeneral.get_mapped_values(
                resource.ressourcentyp_allgemein
            )
            if resource.ressourcentyp_allgemein
            else []
        )
        spatial = [
            location_id
            for url in resource.raeumlicher_bezug
            if (location_id := get_wikidata_location_id_by_qid_or_url(url))
        ]
        start: str | None = None
        end: str | None = None
        if resource.zeitlicher_bezug and "bis" in resource.zeitlicher_bezug[0]:
            start, end = (
                value.strip() for value in resource.zeitlicher_bezug[0].split("bis", 1)
            )
        theme: list[Theme] = []
        for thema in resource.thema:
            theme.extend(resource_mapping.theme.get_mapped_values(thema))
        if not theme:
            theme = resource_mapping.theme.get_static_values() or []

        resources.append(
            ExtractedResource(
                accessRestriction=access_restrictions[0],
                alternativeTitle=text_de(resource.alternativer_titel),
                anonymizationPseudonymization=anonymization_pseudonymization,
                contact=contact,
                contributingUnit=get_unit_merged_id_by_synonym(
                    resource.mitwirkende_fachabteilung
                ),
                contributor=contributor,
                description=texts_de(resource.beschreibung),
                documentation=documentation,
                end=end,
                externalPartner=external_partner,
                hadPrimarySource=get_extracted_primary_source_id_by_name("biospecimen"),
                hasCodeValues=has_code_values,
                hasCodingSystem=resource_mapping.hasCodingSystem.get_static_values(),
                hasLegalBasis=resource_mapping.hasLegalBasis.get_static_values(),
                hasPurpose=resource_mapping.hasPurpose.get_static_values(),
                identifierInPrimarySource=identifier_in_primary_source,
                instrumentToolOrApparatus=text_de(
                    resource.tools_instrumente_oder_apparate
                ),
                keyword=keyword,
                language=resource_mapping.language.get_static_values(),
                method=texts_de(resource.methoden),
                methodDescription=texts_de(resource.methodenbeschreibung),
                numberOfRecords=resource.vorhandene_anzahl_der_proben,
                publisher=extracted_organization_rki.stableTargetId,
                relatedActivity=related_activity,
                resourceCreationMethod=resource_mapping.resourceCreationMethod.get_static_values(),
                resourceTypeGeneral=resource_type_general,
                resourceTypeSpecific=texts_de(resource.ressourcentyp_speziell),
                rights=text_de(resource.rechte),
                spatial=spatial,
                start=start,
                theme=theme,
                title=texts_de(resource.offizieller_titel_der_probensammlung),
                unitInCharge=get_unit_merged_id_by_synonym(
                    resource.verantwortliche_fachabteilung
                ),
            )
        )
    return resources


def get_or_create_externe_partner(
    externe_partner: str,
    extracted_organizations: dict[str, MergedOrganizationIdentifier],
) -> MergedOrganizationIdentifier:
    """Get extracted organization for label or create new organization.

    Args:
        externe_partner: externe partner label
        extracted_organizations: merged organization identifier extracted from wikidata
    Returns:
        matched or created merged organization identifier
    """
    if externe_partner in extracted_organizations:
        return extracted_organizations[externe_partner]
    extracted_organization = ExtractedOrganization(
        officialName=externe_partner,
        identifierInPrimarySource=externe_partner,
        hadPrimarySource=get_extracted_primary_source_id_by_name("biospecimen"),
    )
    load([extracted_organization])
    return extracted_organization.stableTargetId
