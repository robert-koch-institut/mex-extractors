import re
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pandas import DataFrame, ExcelFile, Series, isnull

from mex.extractors.assets import glob_files, read_bytes
from mex.extractors.biospecimen.models.source import (
    BiospecimenMeshTerm,
    BiospecimenResource,
)
from mex.extractors.logging import watch_progress
from mex.extractors.settings import ExtractorsSettings
from mex.extractors.wikidata.helpers import (
    get_wikidata_extracted_organization_id_by_name,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

    from mex.common.types import MergedOrganizationIdentifier


def extract_biospecimen_organizations(
    biospecimen_resources: Iterable[BiospecimenResource],
) -> dict[str, MergedOrganizationIdentifier]:
    """Search and extract organization from wikidata.

    Args:
        biospecimen_resources: Iterable of biospecimen resources

    Returns:
        dict with WikidataOrganization ID by externe partner
    """
    return {
        resource.externe_partner: org_id
        for resource in biospecimen_resources
        if resource.externe_partner
        and (
            org_id := get_wikidata_extracted_organization_id_by_name(
                resource.externe_partner
            )
        )
    }


def extract_biospecimen_resources() -> list[BiospecimenResource]:
    """Extract Biospecimen resources by loading data from MS-Excel file.

    Settings:
        dir_path: Path to the biospecimen directory,
                relative to `assets_dir`

    Returns:
        List of Biospecimen resources
    """
    settings = ExtractorsSettings.get()
    resources = []
    file_path_list = glob_files(settings.biospecimen.raw_data_path, "*.xlsx")
    for file_path in watch_progress(
        file_path_list,
        "extract_biospecimen_resources",
    ):
        raw_bytes = read_bytes(file_path)
        xls = ExcelFile(BytesIO(raw_bytes))
        sheets = xls.book.worksheets
        for sheet in sheets:
            if sheet.sheet_state == "visible":
                sheet_df = xls.parse(sheet_name=sheet.title, header=1)
                if resource := extract_biospecimen_resource(
                    sheet_df, str(sheet.title), file_path
                ):
                    resources.append(resource)
    return resources


def clean_series(series: Series[Any]) -> Series[Any]:
    """Drop empty values, replace line breaks and collapse whitespace.

    Args:
        series: series of related field

    Returns:
        cleaned series of strings
    """
    series = series.dropna()
    series = series.astype("str")
    series = series.str.replace("\\n", ", ", regex=True)
    series = series.str.replace(" +", " ", regex=True)
    return series.str.strip(", ")


def get_clean_string(series: Series[Any]) -> str:
    """Clean string DataFrame and concatenate to one string.

    Args:
        series: series of related field

    Returns:
        string of extracted field
    """
    return str(clean_series(series).str.cat(sep=", "))


def get_values(
    resource: DataFrame | None, key_col: str, val_col: str, field_name: str
) -> str | None:
    """Extract values of resource corresponding to Feldname.

    Args:
        resource: Biospecimen resource
        key_col: column in the file with keys
        val_col: column in the file with values
        field_name: column name of extracted field

    Returns:
        string of extracted field
    """
    if resource is not None:
        field_values = resource.loc[resource[key_col] == field_name][val_col]
        if all(field_values.isnull()):  # noqa: PD003
            return None
        return get_clean_string(field_values)
    return None


def get_value_list(
    resource: DataFrame, key_col: str, val_col: str, field_name: str
) -> list[str]:
    """Extract all non-empty values of resource corresponding to Feldname.

    Every row with the given Feldname results in one list item.

    Args:
        resource: Biospecimen resource
        key_col: column in the file with keys
        val_col: column in the file with values
        field_name: column name of extracted field

    Returns:
        list of cleaned string values, one per row
    """
    field_values = resource.loc[resource[key_col] == field_name][val_col]
    return [value for value in clean_series(field_values) if value]


def get_mesh_terms(
    resource: DataFrame, key_col: str, val_col: str, comment_col: str
) -> list[BiospecimenMeshTerm]:
    """Extract MeSH ids together with their editorial comment as label.

    Args:
        resource: Biospecimen resource
        key_col: column in the file with keys
        val_col: column in the file with values
        comment_col: column in the file with editorial comments

    Returns:
        list of MeSH terms
    """
    rows = resource.loc[resource[key_col] == "ID MeSH-Begriff"]
    terms = []
    for _, row in rows.iterrows():
        if isnull(row[val_col]) or not (mesh_id := str(row[val_col]).strip()):
            continue
        comment = row.get(comment_col)
        label = None if isnull(comment) else str(comment).strip() or None
        terms.append(BiospecimenMeshTerm(id=mesh_id, label=label))
    return terms


def get_clean_file_name(file_name: str) -> str:
    """Clean file name string.

    Args:
        file_name: file_name string

    Returns:
        cleaned file name string
    """
    return re.sub(r"[_\-\.]", "", file_name)


def extract_biospecimen_resource(
    resource: DataFrame, sheet_name: str, file_name: str
) -> BiospecimenResource | None:
    """Extract one Biospecimen resource from an xlsx file.

    Args:
        resource: DataFrame containing resource information
        sheet_name: Name of the Excel sheet the data came from
        file_name: Name of the Excel file

    Settings:
        key_col: column in the file with keys
        val_col: column in the file with values

    Returns:
        Biospecimen resource
    """
    settings = ExtractorsSettings.get()
    key_col = settings.biospecimen.key_col
    val_col = settings.biospecimen.val_col
    comment_col = settings.biospecimen.comment_col

    zugriffsbeschraenkung = get_values(
        resource, key_col, val_col, "Zugriffsbeschränkung"
    )
    alternativer_titel = get_values(resource, key_col, val_col, "alternativer Titel")
    anonymisiert_pseudonymisiert = get_values(
        resource, key_col, val_col, "anonymisiert / pseudonymisiert"
    )
    kontakt = get_value_list(resource, key_col, val_col, "Kontakt")
    mitwirkende_fachabteilung = get_values(
        resource, key_col, val_col, "mitwirkende Fachabteilung"
    )
    mitwirkende_personen = get_value_list(
        resource, key_col, val_col, "Mitwirkende Personen"
    )
    beschreibung = get_value_list(resource, key_col, val_col, "Beschreibung")
    weiterfuehrende_dokumentation_titel = get_values(
        resource, key_col, val_col, "weiterführende Dokumentation, Titel"
    )
    weiterfuehrende_dokumentation_url_oder_dateipfad = get_values(
        resource,
        key_col,
        val_col,
        "weiterführende Dokumentation, URL oder Dateipfad",
    )
    externe_partner = get_values(resource, key_col, val_col, "externe Partner")
    tools_instrumente_oder_apparate = get_values(
        resource, key_col, val_col, "Tools, Instrumente oder Apparate"
    )
    schlagworte = get_value_list(resource, key_col, val_col, "Schlagworte")
    id_loinc = get_value_list(resource, key_col, val_col, "ID LOINC")
    id_mesh_begriff = get_mesh_terms(resource, key_col, val_col, comment_col)
    methoden = get_value_list(resource, key_col, val_col, "Methode(n)")
    methodenbeschreibung = get_value_list(
        resource, key_col, val_col, "Methodenbeschreibung"
    )
    ressourcentyp_allgemein = get_values(
        resource, key_col, val_col, "Ressourcentyp, allgemein"
    )
    ressourcentyp_speziell = get_value_list(
        resource, key_col, val_col, "Ressourcentyp, speziell"
    )
    rechte = get_values(resource, key_col, val_col, "Rechte")
    vorhandene_anzahl_der_proben = get_values(
        resource, key_col, val_col, "Vorhandene Anzahl der Proben"
    )
    raeumlicher_bezug = get_value_list(resource, key_col, val_col, "räumlicher Bezug")
    zeitlicher_bezug = get_value_list(resource, key_col, val_col, "zeitlicher Bezug")
    thema = get_value_list(resource, key_col, val_col, "Thema")
    offizieller_titel_der_probensammlung = get_value_list(
        resource, key_col, val_col, "offizieller Titel der Probensammlung"
    )
    verantwortliche_fachabteilung = get_values(
        resource, key_col, val_col, "verantwortliche Fachabteilung"
    )
    studienbezug = get_value_list(resource, key_col, val_col, "Studienbezug")
    sheet_name = get_clean_file_name(str(sheet_name))

    return BiospecimenResource(
        file_name=Path(file_name).name,
        sheet_name=sheet_name,
        zugriffsbeschraenkung=zugriffsbeschraenkung,
        alternativer_titel=alternativer_titel,
        anonymisiert_pseudonymisiert=anonymisiert_pseudonymisiert,
        kontakt=kontakt,
        mitwirkende_fachabteilung=mitwirkende_fachabteilung,
        mitwirkende_personen=mitwirkende_personen,
        beschreibung=beschreibung,
        weiterfuehrende_dokumentation_titel=weiterfuehrende_dokumentation_titel,
        weiterfuehrende_dokumentation_url_oder_dateipfad=weiterfuehrende_dokumentation_url_oder_dateipfad,
        externe_partner=externe_partner,
        tools_instrumente_oder_apparate=tools_instrumente_oder_apparate,
        schlagworte=schlagworte,
        id_loinc=id_loinc,
        id_mesh_begriff=id_mesh_begriff,
        methoden=methoden,
        methodenbeschreibung=methodenbeschreibung,
        ressourcentyp_allgemein=ressourcentyp_allgemein,
        ressourcentyp_speziell=ressourcentyp_speziell,
        rechte=rechte,
        vorhandene_anzahl_der_proben=vorhandene_anzahl_der_proben,
        raeumlicher_bezug=raeumlicher_bezug,
        zeitlicher_bezug=zeitlicher_bezug,
        thema=thema,
        offizieller_titel_der_probensammlung=offizieller_titel_der_probensammlung,
        verantwortliche_fachabteilung=verantwortliche_fachabteilung,
        studienbezug=studienbezug,
    )
