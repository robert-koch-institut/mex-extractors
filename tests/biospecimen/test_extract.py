import pandas as pd
import pytest
from pandas import Series

from mex.extractors.biospecimen.extract import (
    extract_biospecimen_resources,
    get_clean_file_name,
    get_clean_string,
)


def test_extract_biospecimen_resources() -> None:
    resources = extract_biospecimen_resources()
    assert len(resources) == 2

    assert resources[0].model_dump(exclude_none=True) == {
        "file_name": "test_bioproben.xlsx",
        "sheet_name": "Probe1",
        "zugriffsbeschraenkung": "restriktiv",
        "alternativer_titel": "alternativer Testitel",
        "anonymisiert_pseudonymisiert": "pseudonymisiert",
        "kontakt": ["resolvedr@rki.de"],
        "mitwirkende_fachabteilung": "C1",
        "mitwirkende_personen": ["fictitiousf@rki.de"],
        "beschreibung": ["Testbeschreibung"],
        "weiterfuehrende_dokumentation_titel": "Testdokutitel",
        "weiterfuehrende_dokumentation_url_oder_dateipfad": "Testdokupfad",
        "externe_partner": "esterner Testpartner",
        "tools_instrumente_oder_apparate": "Testtool",
        "schlagworte": ["Testschlagwort 1", "Testschlagwort 2"],
        "id_loinc": ["12345-6"],
        "id_mesh_begriff": [
            {"id": "D234", "label": "Mures"},
            {"id": "D123", "label": "Serum"},
        ],
        "methoden": ["Testmethode", "Testmethode 2"],
        "methodenbeschreibung": [
            "Testmethodenbeschreibung",
            "Testmethodenbeschreibung 2",
        ],
        "ressourcentyp_allgemein": "Bioproben",
        "ressourcentyp_speziell": ["Serum"],
        "rechte": "Testrechte",
        "vorhandene_anzahl_der_proben": 42,
        "raeumlicher_bezug": ["http://www.wikidata.org/entity/Q183"],
        "zeitlicher_bezug": ["2021-09 bis 2021-10"],
        "thema": ["Testthema"],
        "offizieller_titel_der_probensammlung": ["test_titel"],
        "verantwortliche_fachabteilung": "PARENT Dept.",
        "studienbezug": ["1234567"],
    }
    assert resources[1].model_dump(
        include={
            "kontakt",
            "mitwirkende_personen",
            "ressourcentyp_allgemein",
            "thema",
            "raeumlicher_bezug",
            "anonymisiert_pseudonymisiert",
            "schlagworte",
        }
    ) == {
        "kontakt": ["FG 99"],
        "mitwirkende_personen": ["resolvedr@rki.de"],
        "ressourcentyp_allgemein": "Bioproben",
        "thema": ["Infektionskrankheiten"],
        "raeumlicher_bezug": ["http://www.wikidata.org/entity/Q954"],
        "anonymisiert_pseudonymisiert": "anonymisiert",
        "schlagworte": ["Testschlagwort2 1", "Testschlagwort2 2"],
    }


@pytest.mark.parametrize(
    ("file_name", "expected_clean_file_name"),
    [
        ("bioproben.xlsx", "bioprobenxlsx"),
        ("test_data", "testdata"),
        ("bioproben-data", "bioprobendata"),
    ],
)
def test_get_clean_file_name(file_name: str, expected_clean_file_name: str) -> None:
    clean_name = get_clean_file_name(file_name)

    assert clean_name == expected_clean_file_name


@pytest.mark.parametrize(
    ("series", "expected_clean_string"),
    [
        (
            pd.Series("Schlagwort b\n weiteres Schlagwort"),
            "Schlagwort b, weiteres Schlagwort",
        ),
        (
            pd.Series("Schlagwort b,   weiteres Schlagwort"),
            "Schlagwort b, weiteres Schlagwort",
        ),
        (
            pd.Series("Schlagwort b, weiteres Schlagwort,"),
            "Schlagwort b, weiteres Schlagwort",
        ),
    ],
)
def test_get_clean_string(series: Series, expected_clean_string: str) -> None:
    clean_string = get_clean_string(series)

    assert clean_string == expected_clean_string
