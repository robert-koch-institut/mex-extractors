from typing import TYPE_CHECKING

import pytest

from mex.common.types import MergedResourceIdentifier, TextLanguage
from mex.extractors.kvis.transform import (
    transform_kvis_fieldvalues_table_entries_to_setvalues,
    transform_kvis_resource_to_extracted_resource,
    transform_kvis_table_entries_to_extracted_variables,
    transform_kvis_variables_to_extracted_variable_groups,
)
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)

if TYPE_CHECKING:
    from mex.common.models import (
        ExtractedContactPoint,
        ExtractedLocation,
        ExtractedOrganization,
        ExtractedOrganizationalUnit,
        ExtractedPerson,
        ExtractedVariableGroup,
    )
    from mex.extractors.kvis.models.table_models import KVISFieldValues, KVISVariables


@pytest.mark.usefixtures("mocked_wikidata", "mocked_wikidata_locations", "mocked_ldap")
def test_transform_kvis_resource_to_extracted_resource(  # noqa: PLR0913, PLR0917
    contact_point: ExtractedContactPoint,
    frieda_fictitious: ExtractedPerson,
    roland_resolved: ExtractedPerson,
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
    wikidata_extracted_organization: ExtractedOrganization,
    extracted_locations: list[ExtractedLocation],
) -> None:
    extracted_resource = transform_kvis_resource_to_extracted_resource()
    assert extracted_resource.model_dump(
        exclude_defaults=True, exclude_none=True, exclude_computed_fields=True
    ) == {
        "accessRestriction": "https://mex.rki.de/item/access-restriction-1",
        "accrualPeriodicity": "https://mex.rki.de/item/frequency-17",
        "alternativeTitle": [{"value": "wie Geld", "language": TextLanguage.DE}],
        "contact": [contact_point.stableTargetId],
        "contributingUnit": [
            mocked_units_by_identifier_in_primary_source["fg99"].stableTargetId
        ],
        "contributor": [
            frieda_fictitious.stableTargetId,
            roland_resolved.stableTargetId,
        ],
        "description": [
            {
                "value": "unser halbe neun danach Kopf Fisch zehn dumm suchen viel "
                "gern schlafen schnell wie werfen noch kommen nimmt freuen tief Erde "
                "Minute Bein Platz Mama zu oder zu Name später Auge beißen ihm Zeit "
                "richtig weiter offen Ball schicken also Pferd endlich endlich Bruder "
                "für endlich klein sofort Wetter Tag müssen gern allein suchen wissen "
                "nächste glauben Junge nach Straße fehlen Minutenmir aus Stadt "
                "zusammen Monate Seite rechnen Geld verstehen Weg Essen nämlich zum "
                "ein man Mama man einige später Sache baden so leicht schwer sieben "
                "natürlich kochen",
                "language": TextLanguage.DE,
            },
            {
                "value": "zum weit andere Tier machen Leben merken sollen richtig "
                "setzen wird halbe sie Musik Tag müssen rechnen Frau Freude Bein "
                "schwimmen dauern Wohnung Baum weiß dumm Geschenk tun Bett Eltern "
                "Katze Wort Mensch unser Frage warm Ball Monat dich jeder Haare nun "
                "sehen warum wenig wir auf jung ganz sind Zug Ding bauen Papa krank "
                "gut heute Beispiel erzählen halbe rufen Schiff Rad nie Freude sehen "
                "Essen Eltern dein laut hinter nämlich jetzt Monat Frage doch fallen "
                "Schüler verkaufen",
                "language": TextLanguage.DE,
            },
        ],
        "documentation": [
            {
                "language": TextLanguage.DE,
                "title": "Schuh Opa gestern",
                "url": "https://www.noble.org/",
            },
            {
                "language": TextLanguage.DE,
                "title": "Geschenk stehen hören Wald hart",
                "url": "http://www.greene.net/",
            },
        ],
        "externalPartner": [wikidata_extracted_organization.stableTargetId],
        "geopoliticalResolution": ["https://mex.rki.de/item/geopolitical-resolution-7"],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("kvis"),
        "hasCodingSystem": ["https://mex.rki.de/item/coding-system-18"],
        "hasLegalBasis": [
            {
                "language": TextLanguage.DE,
                "title": "vergessen wird",
                "url": "https://www.tasche.com/",
            }
        ],
        "hasPurpose": [
            "https://mex.rki.de/item/purpose-11",
            "https://mex.rki.de/item/purpose-32",
            "https://mex.rki.de/item/purpose-13",
            "https://mex.rki.de/item/purpose-2",
            "https://mex.rki.de/item/purpose-1",
        ],
        "hasPurposeDescription": [
            {
                "value": "Lehrer Mama tun neun wenn hinein den Arzt Vogel Woche Leute "
                "nass Herz endlich plötzlich",
                "language": TextLanguage.DE,
            }
        ],
        "healthCategory": ["https://mex.rki.de/item/health-category-7"],
        "identifierInPrimarySource": "D4/x9/zz.final1",
        "keyword": [
            {"value": "Leute springen", "language": TextLanguage.DE},
            {"value": "nennen scheinen", "language": TextLanguage.DE},
            {"value": "Rad Auge", "language": TextLanguage.DE},
            {"value": "Polizei Mutter leise Geburtstag", "language": TextLanguage.DE},
        ],
        "language": ["https://mex.rki.de/item/language-5"],
        "method": [
            {"value": "können zurück Bild werfen", "language": TextLanguage.DE},
            {"value": "Wald reiten sicher oben legen", "language": TextLanguage.DE},
        ],
        "populationCoverage": [
            {
                "value": "sie sein am durch Straße Eltern dort fest Sohn",
                "language": TextLanguage.DE,
            },
            {
                "value": "Familie reich auf schön packen Tante",
                "language": TextLanguage.DE,
            },
        ],
        "provenance": [
            {
                "value": "krank Schüler Tier ich schenken Geld sollen gern andere "
                "schnell jeder halbe Stunde Opa Brot Stein drei Bild sehen als wenig "
                "gegen Opa ruhig Vogel",
                "language": TextLanguage.DE,
            }
        ],
        "publisher": [wikidata_extracted_organization.stableTargetId],
        "resourceCreationMethod": [
            "https://mex.rki.de/item/resource-creation-method-21"
        ],
        "resourceTypeGeneral": ["https://mex.rki.de/item/resource-type-general-16"],
        "resourceTypeSpecific": [
            {"value": "Name neun Finger", "language": TextLanguage.DE}
        ],
        "spatial": [extracted_locations[0].stableTargetId],
        "start": ["2010"],
        "theme": ["https://mex.rki.de/item/theme-23"],
        "title": [{"value": "lange sitzen Ende bekommen", "language": TextLanguage.DE}],
        "unitInCharge": [
            mocked_units_by_identifier_in_primary_source["child-unit"].stableTargetId
        ],
    }


def test_transform_kvis_variables_to_extracted_variable_groups(
    mocked_kvisvariables: list[KVISVariables],
    mocked_extracted_resource_id: MergedResourceIdentifier,
) -> None:
    extracted_variable_group = transform_kvis_variables_to_extracted_variable_groups(
        mocked_extracted_resource_id, mocked_kvisvariables
    )
    assert len(extracted_variable_group) == 2
    assert extracted_variable_group[1].model_dump(
        exclude_defaults=True, exclude_none=True, exclude_computed_fields=True
    ) == {
        "containedBy": [str(mocked_extracted_resource_id)],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("kvis"),
        "identifierInPrimarySource": "kvis_file with strings and bools",
        "label": [
            {"language": TextLanguage.DE, "value": "file with strings and bools"}
        ],
    }


def test_transform_kvis_fieldvalues_table_entries_to_setvalues(
    mocked_kvisfieldvalues: list[KVISFieldValues],
) -> None:
    valueset_dict = transform_kvis_fieldvalues_table_entries_to_setvalues(
        mocked_kvisfieldvalues
    )
    assert valueset_dict == {
        "KreisFV": ["one", "two", "three"],
        "SexFV": ["it is false", "it is true"],
    }


def test_transform_kvis_table_entries_to_extracted_variables(
    mocked_extracted_resource_id: MergedResourceIdentifier,
    mocked_extracted_variable_groups: list[ExtractedVariableGroup],
    mocked_kvisvariables: list[KVISVariables],
    mocked_valuesets_by_variable_name: dict[str, list[str]],
) -> None:
    extracted_variables = transform_kvis_table_entries_to_extracted_variables(
        mocked_extracted_resource_id,
        mocked_extracted_variable_groups,
        mocked_kvisvariables,
        mocked_valuesets_by_variable_name,
    )
    assert len(extracted_variables) == 3
    assert extracted_variables[0].model_dump(
        exclude_defaults=True, exclude_none=True, exclude_computed_fields=True
    ) == {
        "belongsTo": [mocked_extracted_variable_groups[0].stableTargetId],
        "dataType": "integer field",
        "description": [{"value": "some integer field", "language": TextLanguage.DE}],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("kvis"),
        "identifierInPrimarySource": "kvis_int",
        "label": [{"value": "Integer", "language": TextLanguage.DE}],
        "usedIn": ["bFQoRhcVH5DK7x"],
    }

    assert extracted_variables[2].model_dump(
        exclude_defaults=True, exclude_none=True, exclude_computed_fields=True
    ) == {
        "belongsTo": [mocked_extracted_variable_groups[1].stableTargetId],
        "dataType": "bool field",
        "description": [
            {"language": TextLanguage.DE, "value": "a boolean field for flagging"}
        ],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("kvis"),
        "identifierInPrimarySource": "kvis_bool",
        "label": [{"value": "boolean", "language": TextLanguage.DE}],
        "usedIn": ["bFQoRhcVH5DK7x"],
        "valueSet": ["it is false", "it is true"],
    }
