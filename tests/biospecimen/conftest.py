from typing import TYPE_CHECKING

import pytest

from mex.common.models import ResourceMapping
from mex.extractors.assets import load_yaml
from mex.extractors.biospecimen.models.source import (
    BiospecimenMeshTerm,
    BiospecimenResource,
)

if TYPE_CHECKING:
    from mex.extractors.settings import ExtractorsSettings


@pytest.fixture
def biospecimen_resources() -> list[BiospecimenResource]:
    """Return a dummy biospecimen resource for testing."""
    return [
        BiospecimenResource(
            file_name="test_bioproben",
            offizieller_titel_der_probensammlung=["test_titel"],
            beschreibung=["Testbeschreibung"],
            schlagworte=["Testschlagwort 1", "Testschlagwort 2"],
            methoden=["Testmethode"],
            zeitlicher_bezug=["2021-09 bis 2021-10"],
            rechte="Testrechte",
            studienbezug=["1234567"],
            alternativer_titel="alternativer Testitel",
            anonymisiert_pseudonymisiert="pseudonymisiert",
            externe_partner="esterner Testpartner",
            id_loinc=["12345-6"],
            id_mesh_begriff=[
                BiospecimenMeshTerm(id="D234", label="Mures"),
                BiospecimenMeshTerm(id="D123", label="Serum"),
            ],
            kontakt=["resolvedr@rki.de"],
            methodenbeschreibung=["Testmethodenbeschreibung"],
            mitwirkende_fachabteilung="mitwirkende Testabteilung",
            mitwirkende_personen=["fictitiousf@rki.de"],
            raeumlicher_bezug=["http://www.wikidata.org/entity/Q183"],
            ressourcentyp_allgemein="Bioproben",
            ressourcentyp_speziell=["spezieller Testtyp"],
            sheet_name="Probe1",
            thema=["Testthema"],
            tools_instrumente_oder_apparate="Testtool",
            verantwortliche_fachabteilung="PARENT Dept.",
            vorhandene_anzahl_der_proben=42,
            weiterfuehrende_dokumentation_titel="Testdokutitel",
            weiterfuehrende_dokumentation_url_oder_dateipfad="Testdokupfad",
            zugriffsbeschraenkung="restriktiv",
        )
    ]


@pytest.fixture
def resource_mapping(settings: ExtractorsSettings) -> ResourceMapping:
    """Mock resource mapping."""
    return ResourceMapping.model_validate(
        load_yaml(f"{settings.biospecimen.mapping_path}/resource.yaml")
    )
