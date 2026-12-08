from pydantic import AliasChoices, Field, HttpUrl, SecretStr
from pydantic_settings import BaseSettings as PydanticBaseSettings
from pydantic_settings import (
    NestedSecretsSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

from mex.common.settings import BaseSettings
from mex.common.types import OpsPath  # noqa: TC001
from mex.extractors.biospecimen.settings import BiospecimenSettings
from mex.extractors.blueant.settings import BlueAntSettings
from mex.extractors.confluence_vvt.settings import ConfluenceVvtSettings
from mex.extractors.consent_mailer.settings import ConsentMailerSettings
from mex.extractors.contact_point.settings import ContactPointSettings
from mex.extractors.datenkompass.settings import DatenkompassSettings
from mex.extractors.datscha_web.settings import DatschaWebSettings
from mex.extractors.downloadable_files.settings import (
    DownloadableFilesSettings,
)
from mex.extractors.endnote.settings import EndnoteSettings
from mex.extractors.ff_projects.settings import FFProjectsSettings
from mex.extractors.grippeweb.settings import GrippewebSettings
from mex.extractors.ifsg.settings import IFSGSettings
from mex.extractors.igs.settings import IGSSettings
from mex.extractors.international_projects.settings import InternationalProjectsSettings
from mex.extractors.invenio.settings import InvenioSettings
from mex.extractors.kvis.settings import KVISSettings
from mex.extractors.locations.settings import LocationsSettings
from mex.extractors.odk.settings import ODKSettings
from mex.extractors.open_data.settings import OpenDataSettings
from mex.extractors.seq_repo.settings import SeqRepoSettings
from mex.extractors.sumo.settings import SumoSettings
from mex.extractors.synopse.settings import SynopseSettings
from mex.extractors.system.settings import SystemSettings
from mex.extractors.voxco.settings import VoxcoSettings
from mex.extractors.wikidata.settings import WikidataSettings


class ExtractorsSettings(BaseSettings):
    """Settings definition class for extractors and related scripts."""

    model_config = SettingsConfigDict(
        env_prefix="mex_extractors_",
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[PydanticBaseSettings],  # noqa: ARG003
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Define the sources and their order for loading the settings values."""
        return (
            init_settings,
            env_settings,
            dotenv_settings,
            NestedSecretsSettingsSource(file_secret_settings),
        )

    all_filter_mapping_path: str = Field(
        "mappings/__all__",
        description=(
            "Path to the directory with the biospecimen mapping files containing the "
            "default values, relative to `assets_dir`."
        ),
    )
    all_checks_path: str = Field(
        "checks/__final__",
        description="Path to the directory with checks config for each extractor.",
    )
    skip_extractors: list[str] = Field(
        [],
        description="Skip execution of these extractors in dagster",
    )
    drop_api_key: SecretStr = Field(
        SecretStr("dummy_admin_key"),
        description="Drop API key with admin access to call all GET endpoints",
    )
    drop_api_url: HttpUrl = Field(
        HttpUrl("http://localhost:8081/"),
        description="MEx drop API url.",
    )
    log_frequency: int = Field(
        10000,
        description="Frequency with which progress will be defaulted for most actions.",
    )
    schedule: str = Field(
        "0 0 * * *",
        description="A valid cron string defining when to run extractor jobs",
    )
    schedule_enabled: bool = Field(
        default=False,
        description="Indicator if the jobs should be scheduled or not.",
    )
    kerberos_user: str = Field(
        "user@domain.tld",
        description="Kerberos user to authenticate against MSSQL server.",
    )
    kerberos_password: SecretStr = Field(
        SecretStr("password"),
        description="Kerberos password to authenticate against MSSQL server.",
    )
    s3_endpoint_url: HttpUrl = Field(
        HttpUrl("https://s3"),
        description="The complete URL to use for the constructed client.",
    )
    s3_access_key_id: SecretStr = Field(
        SecretStr("s3_access_key_id"),
        description="The access key to use when creating the client.",
    )
    s3_secret_access_key: SecretStr = Field(
        SecretStr("s3_secret_access_key"),
        description="The secret key to use when creating the client.",
    )
    s3_bucket_key: str = Field(
        "s3_bucket",
        description="The S3 bucket where to store objects.",
    )
    s3_ssl_verify: bool | OpsPath = Field(
        default=True,
        description=(
            "Either a boolean that controls whether we verify the server's TLS "
            "certificate, or a path to a CA bundle to use. If a path is given, it can "
            "be either relative to the `assets_dir`. Defaults to True."
        ),
    )
    biospecimen: BiospecimenSettings = BiospecimenSettings()
    blueant: BlueAntSettings = BlueAntSettings()
    confluence_vvt: ConfluenceVvtSettings = ConfluenceVvtSettings()
    consent_mailer: ConsentMailerSettings = ConsentMailerSettings()
    contact_point: ContactPointSettings = ContactPointSettings()
    datenkompass: DatenkompassSettings = DatenkompassSettings()
    datscha_web: DatschaWebSettings = DatschaWebSettings()
    downloadable_files: DownloadableFilesSettings = Field(
        DownloadableFilesSettings(),
        validation_alias=AliasChoices(
            "mex_extractors_downloadable_files",
            "mex_extractors_publisher",  # bw-compat
        ),
    )
    endnote: EndnoteSettings = EndnoteSettings()
    ff_projects: FFProjectsSettings = FFProjectsSettings()
    grippeweb: GrippewebSettings = GrippewebSettings()
    ifsg: IFSGSettings = IFSGSettings()
    igs: IGSSettings = IGSSettings()
    invenio: InvenioSettings = Field(
        InvenioSettings(),
        validation_alias=AliasChoices(
            "mex_extractors_invenio",
            "mex_extractors_publisher",  # bw-compat
        ),
    )
    international_projects: InternationalProjectsSettings = (
        InternationalProjectsSettings()
    )
    kvis: KVISSettings = KVISSettings()
    locations: LocationsSettings = LocationsSettings()
    odk: ODKSettings = ODKSettings()
    open_data: OpenDataSettings = OpenDataSettings()
    seq_repo: SeqRepoSettings = SeqRepoSettings()
    sumo: SumoSettings = SumoSettings()
    synopse: SynopseSettings = SynopseSettings()
    system: SystemSettings = SystemSettings()
    voxco: VoxcoSettings = VoxcoSettings()
    wikidata: WikidataSettings = WikidataSettings()
