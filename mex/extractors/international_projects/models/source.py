import re
from typing import TYPE_CHECKING

from pydantic import ConfigDict

from mex.common.types import TemporalEntity  # noqa: TC001
from mex.extractors.models import BaseRawData

if TYPE_CHECKING:
    from collections.abc import Sequence


class InternationalProjectsSource(BaseRawData):
    """Model class for international projects source entities."""

    model_config = ConfigDict(str_min_length=0)

    funding_type: str
    project_lead_person: str
    end_date: TemporalEntity | None = None
    partner_organization: list[str] = []
    funding_source: str
    funding_program: str
    rki_internal_project_number: str
    additional_rki_units: str
    project_lead_rki_unit: str
    project_abbreviation: str
    start_date: TemporalEntity | None = None
    activity1: str
    activity2: str
    topic1: str
    topic2: str
    full_project_name: str
    website: str

    def get_project_lead_persons(self) -> list[str]:
        """Return a list of project lead persons."""
        return re.split(";|\n", self.project_lead_person)

    def get_project_lead_rki_units(self) -> list[str]:
        """Return a list of project lead rki units."""
        return [unit.strip() for unit in re.split(",|/|\n", self.project_lead_rki_unit)]

    def get_additional_rki_units(self) -> list[str]:
        """Return a list of additional rki units."""
        return [unit.strip() for unit in self.additional_rki_units.split(",")]

    def get_funding_sources(self) -> list[str]:
        """Return a list of project funding sources."""
        return [
            funding_source.strip()
            for funding_source in self.funding_source.split("\n")
            if funding_source.strip()
        ]

    def get_partners(self) -> Sequence[str | None]:
        """Return partners from extractor."""
        return self.partner_organization

    def get_start_year(self) -> TemporalEntity | None:
        """Return start year from extractor."""
        return self.start_date

    def get_end_year(self) -> TemporalEntity | None:
        """Return end year from extractor."""
        return self.end_date

    def get_units(self) -> Sequence[str | None]:
        """Return units from extractor."""
        return self.get_project_lead_rki_units()

    def get_identifier_in_primary_source(self) -> str | None:
        """Return identifier in primary source from extractor."""
        return self.rki_internal_project_number
