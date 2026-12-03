from typing import TYPE_CHECKING, Any

import pytest
from pytest import MonkeyPatch

from mex.common.models import ExtractedLocation, ExtractedOrganization
from mex.common.types import (
    MergedContactPointIdentifier,
    MergedOrganizationIdentifier,
    Text,
    TextLanguage,
)
from mex.extractors.grippeweb import transform
from mex.extractors.grippeweb.extract import extract_grippeweb_organizations
from mex.extractors.grippeweb.transform import (
    get_or_create_external_partner,
    transform_grippeweb_access_platform_to_extracted_access_platform,
    transform_grippeweb_resource_mapping_to_extracted_resource,
    transform_grippeweb_resource_mappings_to_extracted_resources,
    transform_grippeweb_variable_group_to_extracted_variable_groups,
    transform_grippeweb_variable_to_extracted_variables,
)
from mex.extractors.primary_source.helpers import (
    get_extracted_primary_source_id_by_name,
)

if TYPE_CHECKING:
    from mex.common.models import (
        AccessPlatformMapping,
        ExtractedAccessPlatform,
        ExtractedOrganizationalUnit,
        ExtractedPerson,
        ExtractedResource,
        ExtractedVariableGroup,
        ResourceMapping,
        VariableGroupMapping,
        VariableMapping,
    )


@pytest.mark.usefixtures("mocked_wikidata")
def test_transform_grippeweb_access_platform_to_extracted_access_platform(
    grippeweb_access_platform: AccessPlatformMapping,
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
) -> None:
    extracted_access_platform = (
        transform_grippeweb_access_platform_to_extracted_access_platform(
            grippeweb_access_platform
        )
    )
    fg99_id = mocked_units_by_identifier_in_primary_source["fg99"].stableTargetId
    expected = {
        "hadPrimarySource": get_extracted_primary_source_id_by_name("grippeweb"),
        "identifierInPrimarySource": "D5/x6/zz.final5",
        "technicalAccessibility": "https://mex.rki.de/item/technical-accessibility-2",
        "title": [{"value": "record affect there", "language": "en"}],
        "unitInCharge": [fg99_id],
        "identifier": "fJL44Zk4f31ONnCJFgheiz",
        "stableTargetId": "htmTLgtBbpZ3AlfyQPyrxR",
    }
    dumped = extracted_access_platform.model_dump(
        exclude_none=True, exclude_defaults=True
    )
    assert dumped == expected


@pytest.mark.usefixtures("mocked_wikidata", "mocked_wikidata_locations")
def test_transform_grippeweb_resource_mapping_to_extracted_resource(  # noqa: PLR0913, PLR0917
    grippeweb_resource_mappings: list[ResourceMapping],
    grippeweb_extracted_access_platform: ExtractedAccessPlatform,
    juturna_felicitas: ExtractedPerson,
    grippeweb_merged_organization_ids_by_query_str: dict[
        str, MergedOrganizationIdentifier
    ],
    grippeweb_merged_contact_point_id_by_email: dict[str, MergedContactPointIdentifier],
    mocked_units_by_identifier_in_primary_source: dict[
        str, ExtractedOrganizationalUnit
    ],
    monkeypatch: MonkeyPatch,
) -> None:
    germany = ExtractedLocation(
        hadPrimarySource=get_extracted_primary_source_id_by_name("wikidata"),
        identifierInPrimarySource="Q183",
        name=[Text(value="Ort Q183", language=TextLanguage.DE)],
    )
    location_id_by_url = {
        "http://www.wikidata.org/entity/Q183": germany.stableTargetId,
    }
    monkeypatch.setattr(
        transform, "get_wikidata_location_id_by_qid_or_url", location_id_by_url.get
    )
    parent_mapping = grippeweb_resource_mappings[0]
    parent_resource = transform_grippeweb_resource_mapping_to_extracted_resource(
        parent_mapping,
        grippeweb_extracted_access_platform,
        {"Juturna Felicitás": juturna_felicitas.stableTargetId},
        grippeweb_merged_organization_ids_by_query_str,
        grippeweb_merged_contact_point_id_by_email,
    )
    fg99_id = mocked_units_by_identifier_in_primary_source["fg99"].stableTargetId
    dumped = parent_resource.model_dump(exclude_none=True, exclude_defaults=True)
    assert dumped == {
        "hadPrimarySource": get_extracted_primary_source_id_by_name("grippeweb"),
        "identifierInPrimarySource": "item-060",
        "accessPlatform": [grippeweb_extracted_access_platform.stableTargetId],
        "accessRestriction": "https://mex.rki.de/item/access-restriction-1",
        "accrualPeriodicity": "https://mex.rki.de/item/frequency-17",
        "anonymizationPseudonymization": [
            "https://mex.rki.de/item/anonymization-pseudonymization-2"
        ],
        "contact": [grippeweb_merged_contact_point_id_by_email["fg@example.com"]],
        "contributingUnit": [fg99_id],
        "contributor": [juturna_felicitas.stableTargetId],
        "description": [
            {
                "value": "allein suchen wissen nächste glauben Junge nach Straße fehlen Minutenmir aus Stadt zusammen Monate Seite rechnen Geld verstehen Weg Essen nämlich zum ein man Mama man einige später Sache baden so leicht schwer sieben natürlich kochen zum weit andere Tier machen Leben merken sollen richtig setzen wird halbe sie Musik Tag müssen rechnen Frau Freude Bein schwimmen dauern Wohnung Baum weiß dumm Geschenk tun Bett Eltern Katze Wort Mensch unser Frage warm Ball Monat dich jeder Haare nun sehen warum wenig wir auf jung ganz sind Zug Ding bauen Papa krank gut heute Beispiel erzählen halbe rufen Schiff Rad nie Freude sehen Essen Eltern dein laut hinter nämlich jetzt Monat Frage doch fallen Schüler verkaufen glauben hoch ohne Ende Teller Spaß zehn ohne Winter in wirklich doch sehen lachen oft Schuh Opa gestern auch antworten Mensch nie Eltern Polizei kam Geld Spaß Woche zeigen Milch Geschenk stehen hören Wald hart fangen Wetter gelb Weg Katze nass",
                "language": "de",
            },
            {
                "value": "heute ziehen Pferd heute denn ohne turnen Fußball Spaß so fest Himmel traurig schwimmen bis Kopf schreiben Abend groß bis vergessen",
                "language": "de",
            },
        ],
        "documentation": [
            {
                "language": "de",
                "title": "Herz endlich plötzlich kein dafür",
                "url": "https://johnson.org/",
            }
        ],
        "externalPartner": [
            grippeweb_merged_organization_ids_by_query_str["Robert Koch-Institut"]
        ],
        "geopoliticalResolution": [
            "https://mex.rki.de/item/geopolitical-resolution-4",
            "https://mex.rki.de/item/geopolitical-resolution-6",
        ],
        "hasCodeValues": [
            {"value": "particularly"},
            {"value": "schlagen", "language": "de"},
            {"value": "Leute springen", "language": "de"},
        ],
        "hasLegalBasis": [
            {
                "value": "Polizei Mutter leise Geburtstag also dich deshalb können zurück Bild werfen Wald reiten sicher oben legen wir kommen sie sein am durch Straße Eltern dort fest Sohn Familie reich auf schön packen Tante Katze krank Schüler Tier ich schenken Geld sollen gern andere schnell jeder halbe Stunde Opa Brot Stein drei Bild sehen als wenig gegen Opa ruhig Vogel Ende dir schlimm endlich Buch Bett doch Minutenmir Polizei wer ich Name neun Finger wieder werfen weil Baum jung fast schlagen stellen immer ging versuchen mit krank lange sitzen Ende bekommen bekommen Bein verstehen reiten rund dein Hase früher nass Herz Angst ab wissen Tisch schlafen werden Wort Finger Baum Mensch Minutenmir wird dafür verlieren rennen zum Hund zehn fährt machen Mädchen Wetter gab Ding schnell wichtig acht verlieren versuchen immer gegen leben",
                "language": "de",
            },
            {"language": "de", "title": "Sonne", "url": "https://www.junitz.com/"},
        ],
        "hasPersonalData": "https://mex.rki.de/item/personal-data-1",
        "hasPurpose": [
            "https://mex.rki.de/item/purpose-5",
            "https://mex.rki.de/item/purpose-4",
            "https://mex.rki.de/item/purpose-21",
            "https://mex.rki.de/item/purpose-4",
            "https://mex.rki.de/item/purpose-22",
            "https://mex.rki.de/item/purpose-31",
            "https://mex.rki.de/item/purpose-22",
        ],
        "hasPurposeDescription": [
            {
                "value": "lange dunkel allein leise Zimmer schicken viel einige Eis bekommen Jahr einmal bleiben ziehen Minutenmir plötzlich machen Stein Tisch dir in fallen waschen nimmt vergessen Bild Zahl Familie lesen einigen kam am Jahr zeigen wollen machen Milch Sonne gelb Bruder sechs Wiese Papa gestern fünf bald schön warm Lehrer heiß um gewinnen andere Stadt Hase neben nennen Glas werden Schuh etwas Brot weil mein anfangen",
                "language": "de",
            }
        ],
        "keyword": [
            {"value": "resource possible", "language": "en"},
            {"value": "leader set loss beautiful", "language": "en"},
            {"value": "fund", "language": "en"},
            {"value": "nicht mal ob Kind Mädchen liegen", "language": "de"},
            {"value": "Zahl Essen bleiben", "language": "de"},
            {"value": "Kopf zwei neben schenken vier", "language": "de"},
            {"value": "spät hat sitzen her", "language": "de"},
            {"value": "Apfel der der böse", "language": "de"},
            {"value": "fast Teller offen ihn dort", "language": "de"},
            {"value": "dein erklären", "language": "de"},
            {"value": "Sache Tür freuen", "language": "de"},
            {"value": "Himmel", "language": "de"},
            {"value": "laut glücklich Beispiel", "language": "de"},
            {"value": "heraus oder etwas", "language": "de"},
            {"value": "dort Uhr", "language": "de"},
            {"value": "nie warm Land fröhlich tief", "language": "de"},
            {"value": "schicken Winter", "language": "de"},
            {"value": "member establish", "language": "en"},
            {
                "language": "en",
                "title": "civil animal recent able around",
                "url": "http://www.fiebig.com/",
            },
            {
                "language": "en",
                "title": "side myself knowledge pretty",
                "url": "http://jessel.com/",
            },
            {
                "language": "en",
                "title": "sense there herself",
                "url": "https://gute.com/",
            },
            {
                "language": "en",
                "title": "fine only free few game",
                "url": "http://www.henk.com/",
            },
            {
                "language": "en",
                "title": "quality we number son perform",
                "url": "https://www.linke.com/",
            },
        ],
        "language": ["https://mex.rki.de/item/language-18"],
        "method": [
            {
                "value": "Arbeit war gesund waschen unser baden wirklich den jetzt leise waschen lernen Rad",
                "language": "de",
            }
        ],
        "methodDescription": [
            {
                "value": "drei nie Herr zum los ruhig am Katze bekommen neben Eis warm schreiben mehr Hilfe sieben genau erzählen Stück mal legen Schiff nämlich oder ihm mögen klein See neu das hinter Herz so hin eigentlich besser fressen Glas dauern fliegen Rad müde früh Schüler mal fliegen Buch bringen oft einigen dauern Haare schlafen im dauern liegen daran rot die Leute hin Schuh Zug wird gut schauen kalt mit also Stadt wissen gehören Boden Himmel Seite hin ohne ließ kommen spielen antworten Brot bei wirklich nach fertig später die Fenster Schule Bein schwimmen anfangen sie wohnen bauen wenig oft aus neben wünschen machen oben anfangen Nacht schreiben Wald Geschichte später die oben turnen groß Fisch gefährlich neun schön gehören Wissen groß Wetter Geld ziehen nächste holen tot sonst glücklich sechs eigentlich Apfel Maus ob zwischen vor holen wer bringen kam ja Hunger fehlen kennen Spiel Papa beißen Ferien aber Schwester sehen Luft einfach hören Freund Sohn neun nein Gott Frau klein dürfen Beispiel ab mehr Platz Freude gern kann Angst plötzlich gab müde fallen mal las hoch da haben baden spielen allein stark Fenster Leute oder freuen nass kochen fünf Vater kann einige lustig schlagen anfangen Woche scheinen setzen gern schenken krank hören nicht Monat Nase arbeiten",
                "language": "de",
            }
        ],
        "minTypicalAge": 7,
        "populationCoverage": [
            {
                "value": "lassen vielleicht sicher wollen Fußball gefährlich nah dort waschen Land Maus voll Geld verstecken holen Mensch können nennen mit Mama in kalt Apfel der Gott schlecht böse zu oben hinein groß Buch verstecken Wald spät",
                "language": "de",
            }
        ],
        "publisher": [
            grippeweb_merged_organization_ids_by_query_str["Robert Koch-Institut"]
        ],
        "resourceCreationMethod": [
            "https://mex.rki.de/item/resource-creation-method-24"
        ],
        "resourceTypeGeneral": ["https://mex.rki.de/item/resource-type-general-13"],
        "resourceTypeSpecific": [
            {"value": "böse leise gerade Beispiel Opa Arbeit Mutter", "language": "de"},
            {"value": "wie dabei Essen schnell Schule", "language": "de"},
        ],
        "rights": [
            {
                "value": "Eltern Leute stellen kam natürlich rennen ihr schlagen uns Wald brauchen wahr versuchen wollen Zimmer Arbeit Tisch also den schlagen fast müssen setzen alle hart Mädchen Weg vergessen legen machen oft baden Erde Bein zur los gewinnen unser lesen davon glücklich mein mein Wort zurück Stunde früh gern Mensch uns zwei kommen Frau Wissen Bruder kaufen gab dafür wollen auch Apfel Wohnung erklären Sonne Schwester führen sieben Fußball bis warm schauen darin fast dich sich was dumm braun Mann den hat sein Oma fröhlich Sommer Berg drehen Onkel Freund Zeitung machen ihn fliegen jetzt andere jung schon Weihnachten Eltern Wagen wer Fußball lernen Geld Schnee wahr treffen freuen Welt wer Schnee heute danach offen Musik vorbei überall mal Frau voll tun einfach Geschenk Licht mal glauben wichtig leicht versuchen trinken über unser kommen dauern",
                "language": "de",
            }
        ],
        "spatial": [germany.stableTargetId],
        "start": ["2020"],
        "stateOfDataProcessing": ["https://mex.rki.de/item/data-processing-state-5"],
        "theme": ["https://mex.rki.de/item/theme-36"],
        "title": [{"value": "heißen Stelle", "language": "de"}],
        "unitInCharge": [fg99_id],
        "identifier": "e0aDU3a2nu1qQb1IV1PRHJ",
        "stableTargetId": "6MieuQ278P4FHxsimGpwc",
    }


@pytest.mark.usefixtures("mocked_wikidata", "mocked_wikidata_locations")
def test_transform_grippeweb_resource_mappings_to_extracted_resources(
    grippeweb_resource_mappings: list[ResourceMapping],
    grippeweb_extracted_access_platform: ExtractedAccessPlatform,
    grippeweb_merged_organization_ids_by_query_str: dict[
        str, MergedOrganizationIdentifier
    ],
    grippeweb_merged_contact_point_id_by_email: dict[str, MergedContactPointIdentifier],
) -> None:
    parent_resource, child_resource = (
        transform_grippeweb_resource_mappings_to_extracted_resources(
            grippeweb_resource_mappings[0],
            grippeweb_resource_mappings[1],
            grippeweb_extracted_access_platform,
            {},
            grippeweb_merged_organization_ids_by_query_str,
            grippeweb_merged_contact_point_id_by_email,
        )
    )
    assert parent_resource.identifierInPrimarySource == "item-060"
    assert child_resource.identifierInPrimarySource == "item-966"
    assert parent_resource.relatedResource == []
    assert child_resource.relatedResource == [parent_resource.stableTargetId]
    assert child_resource.externalPartner == []


@pytest.mark.usefixtures("mocked_wikidata")
def test_get_or_create_external_partner_uses_wikidata_match(
    grippeweb_resource_mappings: list[ResourceMapping],
    wikidata_extracted_organization: ExtractedOrganization,
) -> None:
    parent_mapping, child_mapping = grippeweb_resource_mappings
    organizations = extract_grippeweb_organizations(grippeweb_resource_mappings)
    assert "Robert Koch-Institut" in organizations

    external_partner = get_or_create_external_partner(parent_mapping, organizations)

    created_fallback = ExtractedOrganization(
        officialName="Robert Koch-Institut",
        identifierInPrimarySource="Robert Koch-Institut",
        hadPrimarySource=get_extracted_primary_source_id_by_name("grippeweb"),
    )
    assert external_partner == [wikidata_extracted_organization.stableTargetId]
    assert external_partner != [created_fallback.stableTargetId]
    # grippeweb-plus maps no external partner
    assert get_or_create_external_partner(child_mapping, organizations) is None


def test_transform_grippeweb_variable_group_to_extracted_variable_groups(
    grippeweb_variable_group: VariableGroupMapping,
    mocked_grippeweb_sql_tables: dict[str, dict[str, list[Any]]],
    grippeweb_extracted_parent_resource: ExtractedResource,
) -> None:
    extracted_variable_groups = (
        transform_grippeweb_variable_group_to_extracted_variable_groups(
            grippeweb_variable_group,
            mocked_grippeweb_sql_tables,
            grippeweb_extracted_parent_resource,
        )
    )
    expected = {
        "hadPrimarySource": get_extracted_primary_source_id_by_name("grippeweb"),
        "identifierInPrimarySource": "vActualQuestion",
        "containedBy": [grippeweb_extracted_parent_resource.stableTargetId],
        "label": [{"value": "employee Congress stuff", "language": "en"}],
        "identifier": "bzpTa62vHvug9Dyn9mpxy3",
        "stableTargetId": "bTfHECQk70fIkx5pBJ8X9P",
    }
    assert (
        extracted_variable_groups[0].model_dump(
            exclude_none=True, exclude_defaults=True
        )
        == expected
    )


def test_transform_grippeweb_variable_to_extracted_variables(
    grippeweb_variable: VariableMapping,
    extracted_variable_groups: list[ExtractedVariableGroup],
    mocked_grippeweb_sql_tables: dict[str, dict[str, list[Any]]],
    grippeweb_extracted_parent_resource: ExtractedResource,
) -> None:
    extracted_variables = transform_grippeweb_variable_to_extracted_variables(
        grippeweb_variable,
        extracted_variable_groups,
        mocked_grippeweb_sql_tables,
        grippeweb_extracted_parent_resource,
    )
    question_group, weekly_group, master_group = (
        group.stableTargetId for group in extracted_variable_groups
    )
    variables_by_label = {
        variable.identifierInPrimarySource: variable for variable in extracted_variables
    }
    assert list(variables_by_label) == [
        "Id",
        "StartedOn",
        "FinishedOn",
        "RepeatAfterDays",
        "Title",
        "GuidTeilnehmer",
        "Geschlecht",
        "Bundesland_TN",
    ]
    expected = {
        "belongsTo": [question_group],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("grippeweb"),
        "identifier": "c9V6dLlCNErsesRalzCRd6",
        "identifierInPrimarySource": "Id",
        "label": [{"value": "Id"}],
        "stableTargetId": "hc5GA0AvxEDVTAhHu2dnKN",
        "usedIn": [grippeweb_extracted_parent_resource.stableTargetId],
    }
    assert (
        variables_by_label["Id"].model_dump(exclude_none=True, exclude_defaults=True)
        == expected
    )
    # column listed in valueSet for a single table
    assert variables_by_label["Title"].model_dump(
        exclude_none=True, exclude_defaults=True
    ) == {
        "belongsTo": [question_group],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("grippeweb"),
        "identifier": "S6yIujdUlrYZ28kFbgKnc",
        "identifierInPrimarySource": "Title",
        "label": [{"value": "Title"}],
        "stableTargetId": "rrLlxcS6OGlTHPHIbJbb0",
        "usedIn": [grippeweb_extracted_parent_resource.stableTargetId],
        "valueSet": ["COVID-19-Impfung", "Influenza-Impfung"],
    }
    # column listed in valueSet for both MEx views, deduplicated across tables
    assert variables_by_label["Geschlecht"].model_dump(
        exclude_none=True, exclude_defaults=True
    ) == {
        "belongsTo": [master_group, weekly_group],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("grippeweb"),
        "identifier": "e61D5SIpFKaypcsHkQwj9z",
        "identifierInPrimarySource": "Geschlecht",
        "label": [{"value": "Geschlecht", "language": "de"}],
        "stableTargetId": "d6ky3AADSDo5nIZAdpvLoP",
        "usedIn": [grippeweb_extracted_parent_resource.stableTargetId],
        "valueSet": ["Diverse", "Female"],
    }
    # null cells are not part of the value set
    assert variables_by_label["Bundesland_TN"].model_dump(
        exclude_none=True, exclude_defaults=True
    ) == {
        "belongsTo": [master_group],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("grippeweb"),
        "identifier": "fjvDW1b9Erx9mYuR5bWcJU",
        "identifierInPrimarySource": "Bundesland_TN",
        "label": [{"value": "Bundesland_TN", "language": "de"}],
        "stableTargetId": "hilAIPm1zd0u3rFJLnNlDQ",
        "usedIn": [grippeweb_extracted_parent_resource.stableTargetId],
        "valueSet": ["Berlin"],
    }
    # columns not listed in valueSet get none
    assert variables_by_label["GuidTeilnehmer"].model_dump(
        exclude_none=True, exclude_defaults=True
    ) == {
        "belongsTo": [weekly_group],
        "hadPrimarySource": get_extracted_primary_source_id_by_name("grippeweb"),
        "identifier": "bGtmbEoamOgiC1mwlazSpQ",
        "identifierInPrimarySource": "GuidTeilnehmer",
        "label": [{"value": "GuidTeilnehmer", "language": "de"}],
        "stableTargetId": "f1pZGm4ZPOk8LCtLssmUE4",
        "usedIn": [grippeweb_extracted_parent_resource.stableTargetId],
    }
