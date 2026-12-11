from typing import TYPE_CHECKING

import pytest

from mex.common.types import (
    Text,
    TextLanguage,
)
from mex.extractors.ifsg.transform import (
    get_instrument_tool_or_apparatus,
    transform_ifsg_data_to_mex_variable_group,
    transform_ifsg_data_to_mex_variables,
    transform_resource_disease_to_mex_resource,
    transform_resource_parent_to_mex_resource,
    transform_resource_state_to_mex_resource,
)
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)

if TYPE_CHECKING:
    from mex.common.models import (
        ExtractedOrganization,
        ExtractedResource,
        ExtractedVariableGroup,
        ResourceMapping,
        VariableGroupMapping,
    )
    from mex.extractors.ifsg.models.meta_catalogue2item import MetaCatalogue2Item
    from mex.extractors.ifsg.models.meta_catalogue2item2schema import (
        MetaCatalogue2Item2Schema,
    )
    from mex.extractors.ifsg.models.meta_datatype import MetaDataType
    from mex.extractors.ifsg.models.meta_disease import MetaDisease
    from mex.extractors.ifsg.models.meta_field import MetaField
    from mex.extractors.ifsg.models.meta_item import MetaItem
    from mex.extractors.ifsg.models.meta_schema2field import MetaSchema2Field
    from mex.extractors.ifsg.models.meta_type import MetaType


@pytest.mark.usefixtures("mocked_wikidata")
def test_transform_resource_parent_to_mex_resource(
    resource_parent: ResourceMapping,
) -> None:
    extracted_resource = transform_resource_parent_to_mex_resource(resource_parent)
    expected = {
        "hadPrimarySource": "SSgZx0Ae3fmiWIGB8ZhYu",
        "identifierInPrimarySource": "item-960",
        "accessRestriction": "https://mex.rki.de/item/access-restriction-1",
        "accrualPeriodicity": "https://mex.rki.de/item/frequency-17",
        "hasPersonalData": "https://mex.rki.de/item/personal-data-1",
        "contact": ["cjna2jitPngp6yIV63cdi9"],
        "description": [
            {
                "value": "weit beim Leute Schuh schauen Haare Wasser hören hören Teller sieben Tante gerade Sache alt unser halbe neun danach Kopf Fisch zehn dumm suchen viel gern schlafen schnell wie werfen noch kommen nimmt freuen tief Erde Minute Bein Platz Mama zu oder zu Name später Auge beißen ihm Zeit richtig weiter offen Ball schicken also Pferd endlich endlich Bruder für endlich klein sofort Wetter Tag müssen gern allein suchen wissen nächste glauben Junge nach Straße fehlen Minutenmir aus Stadt zusammen Monate Seite rechnen Geld verstehen Weg Essen nämlich zum ein man Mama man einige später Sache baden so leicht schwer sieben natürlich kochen zum weit andere Tier machen Leben merken sollen richtig setzen wird halbe sie Musik Tag müssen rechnen Frau Freude Bein schwimmen dauern Wohnung Baum weiß dumm Geschenk tun Bett Eltern Katze Wort Mensch unser Frage warm Ball Monat dich jeder Haare nun sehen warum wenig wir auf jung ganz sind Zug Ding bauen Papa krank gut heute Beispiel erzählen halbe rufen Schiff Rad nie Freude sehen Essen Eltern dein laut hinter nämlich jetzt Monat Frage doch fallen Schüler verkaufen glauben hoch ohne Ende Teller Spaß zehn ohne Winter in wirklich doch sehen lachen oft Schuh Opa gestern auch antworten Mensch nie Eltern Polizei kam Geld Spaß Woche zeigen Milch Geschenk stehen hören Wald hart fangen Wetter gelb Weg Katze nass heute ziehen Pferd heute denn ohne turnen Fußball Spaß so fest Himmel traurig schwimmen bis Kopf schreiben Abend groß bis vergessen wird Fuß Lehrer Mama tun neun wenn hinein den Arzt Vogel Woche Leute nass Herz endlich plötzlich kein dafür schaffen finden gehen bald Lehrer Straße sehen essen Hand Meer ging Winter Fußball Nase zu Brot schlagen vier schenken wollen die Leute springen nennen scheinen Rad Auge Polizei Mutter leise Geburtstag also dich deshalb können zurück Bild werfen Wald reiten sicher oben legen wir kommen sie sein am durch Straße Eltern dort fest Sohn Familie reich auf schön packen Tante Katze krank Schüler Tier ich schenken Geld sollen gern andere schnell jeder halbe Stunde Opa Brot Stein drei Bild sehen als wenig gegen Opa ruhig Vogel Ende dir schlimm endlich",
                "language": "de",
            }
        ],
        "keyword": [
            {"value": "Baum Mensch Minutenmir", "language": "de"},
            {"value": "wird dafür verlieren", "language": "de"},
        ],
        "resourceCreationMethod": [
            "https://mex.rki.de/item/resource-creation-method-23"
        ],
        "theme": ["https://mex.rki.de/item/theme-24"],
        "title": [
            {
                "value": "glücklich Beispiel heraus oder etwas dort Uhr",
                "language": "de",
            },
            {
                "value": "plan understand marriage exist summer now suffer",
                "language": "en",
            },
        ],
        "unitInCharge": ["cjna2jitPngp6yIV63cdi9"],
        "alternativeTitle": [
            {"value": "wie Geld hinter", "language": "de"},
            {"value": "same democratic sort realize treat", "language": "en"},
        ],
        "hasLegalBasis": [
            {
                "language": "de",
                "title": "Name neun Finger wieder werfen",
                "url": "http://www.segebahn.biz/",
            },
            {
                "value": "want artist law dream response story just get today ok main material",
                "language": "en",
            },
        ],
        "hasPurpose": ["https://mex.rki.de/item/purpose-11"],
        "language": ["https://mex.rki.de/item/language-9"],
        "resourceTypeGeneral": ["https://mex.rki.de/item/resource-type-general-18"],
        "rights": [
            {
                "value": "gegen leben her Arzt spielen sagen gesund allein Sonne nimmt bauen bleiben Sonntag Stunde Ball tun Spaß heraus Teller kam ohne ist Hund lange dunkel allein leise Zimmer schicken viel einige Eis bekommen Jahr einmal bleiben ziehen Minutenmir plötzlich machen Stein Tisch dir in fallen waschen nimmt vergessen Bild Zahl Familie lesen einigen kam am Jahr zeigen wollen machen Milch Sonne gelb Bruder sechs Wiese Papa gestern fünf bald schön warm Lehrer heiß um gewinnen andere Stadt Hase neben nennen Glas werden Schuh etwas Brot weil mein anfangen schreien wollen bei hängen Schnee man Hund zusammen Arzt Teller Hunger ab zusammen Rad auch schlafen ob zu kalt sein kochen bin gestern nicht mal ob Kind Mädchen liegen Zahl Essen bleiben Kopf zwei neben schenken vier spät hat sitzen her Apfel der der böse fast Teller offen ihn dort dein erklären",
                "language": "de",
            }
        ],
        "spatial": ["ga6xh6pgMwgq7DC7r6Wjqg"],
        "identifier": "UwkLipbZwzKOu31l0ielS",
        "stableTargetId": "gZDVtuIIEFKzQoiy9ybsr2",
    }
    assert extracted_resource.model_dump(exclude_defaults=True) == expected


@pytest.mark.usefixtures("mocked_wikidata")
def test_transform_resource_state_to_mex_resource(
    resource_states: list[ResourceMapping],
    ifsg_extracted_resource_parent: ExtractedResource,
) -> None:
    extracted_resources = [
        transform_resource_state_to_mex_resource(
            resource_state,
            ifsg_extracted_resource_parent,
        )
        for resource_state in resource_states
    ]
    expected = {
        "hadPrimarySource": "SSgZx0Ae3fmiWIGB8ZhYu",
        "identifierInPrimarySource": "01",
        "accessRestriction": "https://mex.rki.de/item/access-restriction-1",
        "accrualPeriodicity": "https://mex.rki.de/item/frequency-17",
        "hasPersonalData": "https://mex.rki.de/item/personal-data-2",
        "contact": ["6rqNvZSApUHlz8GkkVP48"],
        "description": [
            {
                "value": "endlich plötzlich kein dafür schaffen finden gehen bald Lehrer Straße sehen essen Hand Meer ging Winter Fußball Nase zu Brot schlagen vier schenken wollen die Leute springen nennen scheinen Rad Auge Polizei Mutter leise Geburtstag also dich deshalb können zurück Bild werfen Wald reiten sicher oben legen wir kommen sie sein am durch Straße Eltern dort fest Sohn Familie reich auf schön packen Tante Katze krank Schüler Tier ich schenken Geld sollen gern andere schnell jeder halbe Stunde Opa Brot Stein drei Bild sehen als wenig gegen Opa ruhig Vogel Ende dir schlimm endlich Buch Bett doch Minutenmir Polizei wer ich Name neun Finger wieder werfen weil Baum jung fast schlagen stellen immer ging versuchen mit krank lange sitzen Ende bekommen bekommen Bein verstehen reiten rund dein Hase früher nass Herz Angst ab wissen",
                "language": "de",
            }
        ],
        "keyword": [
            {"value": "jetzt andere jung schon", "language": "de"},
            {"value": "Weihnachten Eltern", "language": "de"},
            {"value": "Wagen wer Fußball", "language": "de"},
            {"value": "lernen Geld Schnee", "language": "de"},
            {"value": "wahr treffen", "language": "de"},
            {"value": "everything western whether risk hundred", "language": "en"},
            {"value": "buy pressure open trouble", "language": "en"},
            {"value": "network even trade", "language": "en"},
            {"value": "tell court", "language": "en"},
        ],
        "resourceCreationMethod": [
            "https://mex.rki.de/item/resource-creation-method-11"
        ],
        "theme": ["https://mex.rki.de/item/theme-11"],
        "title": [
            {
                "value": "Hund Vater arbeiten kochen Fuß laut ins Geschichte Teller",
                "language": "de",
            },
            {
                "value": "five represent do situation care matter fish prevent late natural",
                "language": "en",
            },
        ],
        "unitInCharge": ["cjna2jitPngp6yIV63cdi9"],
        "alternativeTitle": [
            {"value": "wie Geld hinter schreien erschrecken", "language": "de"},
            {
                "value": "sort realize treat while his boy large tend prove inside we attention",
                "language": "en",
            },
        ],
        "hasLegalBasis": [
            {
                "language": "de",
                "title": "besser fressen Glas dauern fliegen",
                "url": "https://vargas.com/",
            }
        ],
        "hasPurpose": ["https://mex.rki.de/item/purpose-11"],
        "language": ["https://mex.rki.de/item/language-17"],
        "relatedResource": ["dqZiZjhC5Q6Apv0z0kyGBW"],
        "resourceTypeGeneral": ["https://mex.rki.de/item/resource-type-general-13"],
        "rights": [
            {
                "value": "sitzen führen kann schicken reiten wo müde davon Loch gab heißen Stelle Ball plötzlich neben nächste gern leben sollen besser Freund Minute oben denken Sonne genau unter gefährlich springen wo Stelle drei vier Tag fröhlich Herz sitzen Mutter sehr einige uns packen gleich fiel Haare Vogel gesund Meer nur als sollen her Klasse wahr Fenster voll stehen plötzlich Mama gleich Winter Oma lassen neben ihn Fenster das singen fehlen zu Hand Frau war erschrecken denn schlafen gegen schlafen Mutter von lassen Sache ich ruhig Stadt baden Frau packen Geburtstag Schiff gibt anfangen dumm Luft Gesicht springen dann Wasser gibt See bald Onkel dick Blume Wetter Wiese plötzlich lieb es zum Tante lernen Eis See wichtig vielleicht Monate heraus ihr dumm Ferien Essen Finger am wo nah Meer haben über Wagen einigen nah Lehrer Straße warm gleich voll damit",
                "language": "de",
            }
        ],
        "spatial": ["ga6xh6pgMwgq7DC7r6Wjqg"],
        "identifier": "L1t28UtnwFZnbjA1amAFA",
        "stableTargetId": "ezyCT9U2ZhjReYg56DJ83k",
    }
    assert extracted_resources[0][0].model_dump(exclude_defaults=True) == expected


def test_get_instrument_tool_or_apparatus(
    meta_disease: list[MetaDisease],
    resource_diseases: list[ResourceMapping],
) -> None:
    instrument_tool_or_apparatus = get_instrument_tool_or_apparatus(
        meta_disease[0], resource_diseases[0]
    )

    assert instrument_tool_or_apparatus == [
        Text(value="doch fallen Schüler", language="de"),
        Text(value="hoch ohne Ende Teller", language="de"),
    ]


@pytest.mark.usefixtures("mocked_wikidata")
def test_transform_resource_disease_to_mex_resource(  # noqa: PLR0913, PLR0917
    resource_diseases: list[ResourceMapping],
    ifsg_extracted_resource_parent: ExtractedResource,
    ifsg_extracted_resources_state: list[ExtractedResource],
    meta_type: list[MetaType],
    meta_disease: list[MetaDisease],
    extracted_organization_rki: ExtractedOrganization,
) -> None:
    extracted_resource = [
        transform_resource_disease_to_mex_resource(
            resource_disease,
            ifsg_extracted_resource_parent,
            ifsg_extracted_resources_state,
            meta_disease,
            meta_type,
            [101, 102, 103],
            extracted_organization_rki,
        )
        for resource_disease in resource_diseases
    ]
    expected = {
        "hadPrimarySource": "SSgZx0Ae3fmiWIGB8ZhYu",
        "identifierInPrimarySource": "resource_disease_101_1",
        "accessRestriction": "https://mex.rki.de/item/access-restriction-1",
        "accrualPeriodicity": "https://mex.rki.de/item/frequency-17",
        "hasPersonalData": "https://mex.rki.de/item/personal-data-1",
        "contact": ["cjna2jitPngp6yIV63cdi9"],
        "description": [
            {
                "value": "sonst rufen von werden Haus böse Jahr turnen Pferd Hunger weit beim Leute Schuh schauen Haare Wasser hören hören Teller sieben Tante gerade Sache alt unser halbe neun danach Kopf Fisch zehn dumm suchen viel gern schlafen schnell wie werfen noch kommen nimmt freuen tief Erde Minute Bein Platz Mama zu oder zu Name später Auge beißen ihm Zeit richtig weiter offen Ball schicken also Pferd endlich endlich Bruder für endlich klein sofort Wetter Tag müssen gern allein suchen wissen nächste glauben Junge nach Straße fehlen Minutenmir aus Stadt zusammen Monate Seite rechnen Geld verstehen Weg Essen nämlich zum ein man Mama man einige später Sache baden so leicht schwer sieben natürlich kochen zum weit andere Tier machen Leben merken sollen richtig setzen wird halbe sie Musik Tag müssen rechnen Frau Freude Bein schwimmen dauern",
                "language": "de",
            }
        ],
        "keyword": [
            {"value": "virus"},
            {"value": "Epidemic"},
            {"value": "virus"},
            {"value": "antworten Mensch nie Eltern", "language": "de"},
            {"value": "Polizei kam Geld", "language": "de"},
        ],
        "resourceCreationMethod": [
            "https://mex.rki.de/item/resource-creation-method-7"
        ],
        "theme": ["https://mex.rki.de/item/theme-1"],
        "title": [
            {
                "value": "Meldedaten nach Infektionsschutzgesetz (IfSG) zu virus (SurvNet Schema 1)",
                "language": "de",
            }
        ],
        "unitInCharge": ["cjna2jitPngp6yIV63cdi9"],
        "alternativeTitle": [{"value": "ABC"}],
        "geopoliticalResolution": [
            "https://mex.rki.de/item/geopolitical-resolution-3",
            "https://mex.rki.de/item/geopolitical-resolution-6",
            "https://mex.rki.de/item/geopolitical-resolution-2",
        ],
        "hasCodeValues": [{"value": "A1"}],
        "hasCodingSystem": ["https://mex.rki.de/item/coding-system-29"],
        "hasLegalBasis": [
            {
                "language": "de",
                "title": "jung ganz sind Zug Ding bauen",
                "url": "http://www.bailey-love.com/",
            },
            {
                "value": "protect main hand husband authority detail he realize research quickly",
                "language": "en",
            },
        ],
        "hasPurpose": ["https://mex.rki.de/item/purpose-12"],
        "instrumentToolOrApparatus": [
            {"value": "doch fallen Schüler", "language": "de"},
            {"value": "hoch ohne Ende Teller", "language": "de"},
        ],
        "language": ["https://mex.rki.de/item/language-25"],
        "publisher": ["fxIeF3TWocUZoMGmBftJ6x"],
        "relatedResource": [
            "dqZiZjhC5Q6Apv0z0kyGBW",
            "eWegJFG4tGeHEpEbR0NZZI",
            "ezEtTZ6A3jRjuqwmJ8P77v",
        ],
        "resourceTypeGeneral": ["https://mex.rki.de/item/resource-type-general-14"],
        "rights": [
            {
                "value": "nass heute ziehen Pferd heute denn ohne turnen Fußball Spaß so fest Himmel traurig schwimmen bis Kopf schreiben Abend groß bis vergessen wird Fuß Lehrer Mama tun neun wenn hinein den Arzt Vogel Woche Leute nass Herz endlich plötzlich kein dafür schaffen finden gehen bald Lehrer Straße sehen essen Hand Meer ging Winter Fußball Nase zu Brot schlagen vier schenken wollen die Leute springen nennen scheinen Rad Auge Polizei Mutter leise Geburtstag also dich deshalb können zurück Bild werfen Wald reiten sicher oben legen wir kommen sie sein am durch Straße Eltern dort fest Sohn Familie reich auf schön packen Tante Katze krank Schüler Tier ich schenken Geld sollen gern andere schnell jeder halbe Stunde Opa Brot Stein drei Bild sehen als wenig gegen Opa ruhig Vogel Ende dir schlimm endlich Buch Bett doch Minutenmir Polizei wer ich Name neun",
                "language": "de",
            }
        ],
        "spatial": ["ga6xh6pgMwgq7DC7r6Wjqg"],
        "identifier": "dQxBvVZWlL5pUrEh7U2oIn",
        "stableTargetId": "dv4MYrpFnn1akbYp4zdwvf",
    }
    assert extracted_resource[0][0].model_dump(exclude_defaults=True) == expected


def test_transform_ifsg_data_to_mex_variable_group(
    ifsg_variable_group: VariableGroupMapping,
    ifsg_extracted_resources_disease: list[ExtractedResource],
    meta_field: list[MetaField],
) -> None:
    extracted_variable_group = transform_ifsg_data_to_mex_variable_group(
        ifsg_variable_group,
        ifsg_extracted_resources_disease,
        [meta_field[0]],
        [101],
    )
    expected = {
        "hadPrimarySource": "SSgZx0Ae3fmiWIGB8ZhYu",
        "identifierInPrimarySource": "101_Epi",
        "containedBy": ["c4jJkPVajqvN4gdtplDXYn"],
        "label": [{"value": "nach neben sich draußen später", "language": "de"}],
        "identifier": "dy76Pr7t5xk1AN9q1VrPze",
        "stableTargetId": "cp53EWTlPaIwyReswGti1B",
    }
    assert extracted_variable_group[0].model_dump(exclude_defaults=True) == expected


def test_transform_ifsg_data_to_mex_variable(  # noqa: PLR0913, PLR0917
    meta_field: list[MetaField],
    ifsg_extracted_resources_disease: list[ExtractedResource],
    ifsg_extracted_variable_groups: list[ExtractedVariableGroup],
    meta_catalogue2item: list[MetaCatalogue2Item],
    meta_catalogue2item2schema: list[MetaCatalogue2Item2Schema],
    meta_item: list[MetaItem],
    meta_datatype: list[MetaDataType],
    meta_schema2field: list[MetaSchema2Field],
) -> None:
    extracted_variable = transform_ifsg_data_to_mex_variables(
        meta_field,
        ifsg_extracted_resources_disease,
        ifsg_extracted_variable_groups,
        meta_catalogue2item,
        meta_catalogue2item2schema,
        meta_item,
        meta_datatype,
        meta_schema2field,
    )

    expected = {
        "identifier": "hPtgPF3YUENiCDlUpXKS05",
        "hadPrimarySource": str(get_extracted_primary_source_id_by_name("ifsg")),
        "dataType": "DummyType",
        "identifierInPrimarySource": "variable_1_10",
        "stableTargetId": "bPeWOlnPLtLyN2yQhA9pXH",
        "belongsTo": [str(ifsg_extracted_variable_groups[0].stableTargetId)],
        "description": [{"value": "lokaler"}],
        "label": [
            {"value": "Id der Version (berechneter Wert)", "language": TextLanguage.DE}
        ],
        "usedIn": [str(ifsg_extracted_resources_disease[0].stableTargetId)],
        "valueSet": ["NullItem", "NullItem2"],
    }
    assert extracted_variable[0].model_dump(exclude_defaults=True) == expected
