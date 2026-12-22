# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

### Changes

- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.5.0
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.4.0
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.3.1
- BREAKING: move asset checks from `checks/__final__` to `checks`
- BREAKING: raise an error instead of silently skipping asset checks, when the check
  file for an asset with an `entity_type` cannot be loaded

### Deprecated

### Removed

- remove left-over asset checks for datscha-web

### Fixed

- datenkompass: replace placeholder `relevant primary source` in the filter mappings
  with `blueant` (activities), `grippeweb` (resources) and `endnote`
  (bibliographic resources)
- datenkompass: raise a descriptive `MExError` naming the primary source instead of
  an `IndexError` when a filtered primary source cannot be found

### Security

## [2.2.1] - 2026-12-17

### Fixed

- revert premature upgrade to postgres 19 back to 16

## [2.2.0] - 2026-12-17

### Added

- integration tests for the locations extractor against the mex-testing wikidata mocks

### Changes

- update the `http-test-server` in compose to mex-testing 2.2.0
- point the locations SPARQL url at the mex-testing wikidata SPARQL mock in compose
  and CI

### Deprecated

### Removed

### Fixed

- datenkompass: replace placeholder `relevant primary source` in the filter mappings
  with `blueant` (activities), `grippeweb` (resources) and `endnote`
  (bibliographic resources)
- datenkompass: raise a descriptive `MExError` naming the primary source instead of
  an `IndexError` when a filtered primary source cannot be found

### Security

## [2.2.1] - 2026-12-17

### Fixed

- revert premature upgrade to postgres 19 back to 16

## [2.2.0] - 2026-12-17

### Added

- `downloadable-files` entrypoint and `downloadable_files` dagster job

### Changes

- mock the wikidata location lookup centrally as `mocked_wikidata_locations` fixture
- upgrade mex-model to 5.3
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.2.0
- BREAKING: rename `publisher` to `invenio` (module, dagster job, asset names and
  entrypoint)
- rename `MEX_EXTRACTORS_PUBLISHER__SINK` and
  `MEX_EXTRACTORS_PUBLISHER__SKIP_ENTITY_TYPES` to
  `MEX_EXTRACTORS_INVENIO__*`
- rename `MEX_EXTRACTORS_PUBLISHER__MAPPING_PATH` and
  `MEX_EXTRACTORS_PUBLISHER__DEPARTMENTS_FOR_PUBLICATIONS_CSV` to
  `MEX_EXTRACTORS_DOWNLOADABLE_FILES__*`
- split csv publishing out of `invenio` into its own `downloadable_files` module and job
- sensor triggers all publishing jobs: invenio, downloadable_files and datenkompass
- schedule the locations extractor like every other extractor
- upgrade mex-testing to 2.1.0 for http-test-server, sql-testing-seed and slapd
- use the mex-testing slapd image and its bundled ldap seed, drop local ldif files and
  align the ldap test fixtures with it

### Deprecated

- `MEX_EXTRACTORS_PUBLISHER__*` env vars, still read by the invenio and
  downloadable_files settings, use the new names instead

### Removed

- `MEX_EXTRACTORS_DATENKOMPASS__SCHEDULE` and the datenkompass cron schedule,
  datenkompass is now triggered by the monitor sensor
- datscha-web extractor

## [2.1.0] - 2026-12-02

### Changes

- use new mex-common helper get_wikidata_organization_with_locations
(instead of get_wikidata_organization) to load organization, locations
and wikidata primary source, and to return the organization
- upgraded mex-backend to 4.9 and mailpit to 1.34

## [2.0.0] - 2026-11-24

### Added

- extractor for locations from wikidata and json
- settings variable if a dagster schedule should be enabled or not
- http-test-server in compose, wired up for blueant, confluence-vvt, datscha_web, igs, open-data
  and the drop api (seq-repo)
- open-data setting `fallback_unit` (default `FG 99`) to replace the hardcoded `FALLBACK_UNIT`
- `opendata@rki.de` functional account in the ldap mock

### Changes

- use new mex-common helper get_wikidata_organization_with_locations (instead of
  get_wikidata_organization) to load organization, locations and wikidata primary source,
  and to return the organization
- update mex-common to 3.8 and mex-model to 5.2.2
- model update v 5.2: update resources for biospecimen, grippeweb, ifsg, igs, kvis,
  odk, open-data, sumo, synopse, voxco
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.1.0
- upgrade mex-testing to 1.1.0 for http-test-server and sql-testing-seed
- use mapping-value helpers from mex-common 3.5.0
- upgrade mex-backend to 4.8.0
- upgrade ruff to 0.17
- `update_actor_references_where_needed` returns a validated copy of the
  item instead of updating it in place
- derive changed models with the new `model_copy_validated` helper instead of
  assigning fields, to prepare for frozen models in future mex-common release
- raise consent-mailer `backend_fetch_chunk_size` default from 1 to 100
- rename compose services `dagster-daemon` and `dagster-webserver` to
  `mex-extractors-daemon` and `mex-extractors-webserver`
- ldap mock matches `sAMAccountName` case-insensitively

### Removed

- `requires_rki_infrastructure` pytest marker, the affected tests now run as regular
  integration tests against the http-test-server
- http-test-server mocks for blueant and datscha, these now live in mex-testing
- remove default settings from dagster metadata
- remove unused report-server connector along with all 3 report_server_* settings

### Fixed

- usage of get_static_values
- datscha_web transform crashing on items without `Auskunftsperson`
- dagster compose config failing to connect to postgres after sqlalchemy 2.1 update
- added missing dependencies that were explicitly imported
- publisher uses `REQUIRED_FIELDS_BY_CLASS_NAME` instead of `is_required()`
- use concrete enums instead of string values in test assertions to reduce false diffs
  in test failure summaries
- use concrete extracted items' identifiers instead of verbatim strings or Jokers
- fix asset_check for less than x outbound
- fix mssql driver install for ubuntu 26.04
- strip surrounding whitespace from igs endpoint counts
- remove double slash from confluence-vvt documentation links when the url has a
  trailing slash

## [1.23.0] - 2026-10-15

### Changes

- update extractors to new mex-model 5.1. Mainly:
  - update resource mappings for several extractors
  - remove activity extraction and add resource-series extraction for seq-repo

### Fixed

- linting error caused by pydantic update
- handling of deprecated find method and __concept__ for vocabulary

## [1.22.1] - 2026-09-18

### Changes

- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.0.1

### Fixed

- write correct datapackage.json for publisher.csv

## [1.22.0] - 2026-09-17

### Added

- new secrets to configure db password outside of connection dsn:
  - mex_extractors_grippeweb__mssql_password
  - mex_extractors_ifsg__mssql_password
  - mex_extractors_kvis__mssql_password

### Changes

- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.0.0

## [1.21.1] - 2026-09-04

### Changes

- improve publisher CSV formatting

## [1.21.0] - 2026-09-02

### Added

- publish CSV of publications to be downloadable on MEx

## [1.20.0] - 2026-08-31

### Added

- add and wrap up extraction of new non-required fields
- assets helper functions
- extractors settings has configuration option for publishing sink: extractor_settings.publisher.sink
- allowed values for publishing sink: ndjson or S3 (default: S3)
- mex-webserver entrypoint, serving /_system/check, /_system/postgres and
  /_system/daemon health endpoints on the dagster webserver
- added postgres and dagster-daemon health-checks in compose file

### Changes

- publisher is not hardcoded anymore to s3
- added slapd healthcheck in compose file
- set exact version for neo4j:2026.07.1
- update to mex-common 3.2
- use reference filters for backend api connector
- BREAKING: Kerberos auth for the grippeweb, kvis and ifsg connectors is now opt-in;
  set the respective `<source>.kerberos_enabled` setting
  (e.g. MEX_EXTRACTORS_GRIPPEWEB__KERBEROS_ENABLED=true, MEX_EXTRACTORS_KVIS__KERBEROS_ENABLED=true,
  MEX_EXTRACTORS_IFSG__KERBEROS_ENABLED=true) to restore the previous kinit behavior
  against the real RKI SQL server
- move backend healthcheck into compose file
- BREAKING: absolute path to assets no longer allowed as all files previously defined
  through AssetsPaths are now loaded via the AssetsConnector
- deprecated find method for vocabulary

### Fixed

- align linting and testing workflows and Dockerfile with cookiecutter
- fixed dagster healthcheck in compose file
- ignore asset checks not found

## [1.19.0] - 2026-08-17

### Added

- moved mex.common.extract.parse_csv to mex.extractors.utils to rid mex-common of pandas
- add final outbound checks for synopse and voxco
- tests: integration tests with mex-backend in CI. Skipped locally to avoid manual
  backend setup, will be automated in MX-1523.

### Changes

- stop using `Vocabulary.__concepts__` in datenkompass for fw-compat with static enums
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/1.5.0
- tests: make `mex.bat test` run tests marked with `requires_rki_infrastructure`

### Fixed

- fix igs isPartOf
- ruff and mypy hints

## [1.18.0] - 2026-08-03

### Added

- link igs to seq-repo

### Fixed

- use explicit paths for availability checks in datscha-web and blueant connectors

## [1.17.1] - 2026-07-29

### Fixed

- pin postgres version to 16.13 for now.

## [1.17.0] - 2026-07-29

### Added

- add and wrap up extraction of new non-required fields

### Changes

- use publishing endpoint for datenkompass and publisher

### Fixed

- patch dependency to mex-common 3.1.1 and update resources to fixed start and end type.

## [1.16.0] - 2026-07-20

### Changes

- BREAKING: Setting is renamed to ExtractorsSettings, new env prefix is MEX_EXTRACTORS_
- updated synopse models according to mapping + CSV and renamed fields in snake_case

### Fixed

- ruff sim222 compliance

## [1.15.2] - 2026-07-09

### Changes

- upgrade dependency versions

## [1.15.1] - 2026-07-09

### Added

- add reconnection logic in grippeweb for refreshing kerberos tickets

### Changes

- new template https://github.com/robert-koch-institut/mex-template/releases/tag/1.3.0

### Fixed

- add wikidata-fixture to some extractor test

## [1.15.0] - 2026-06-30

### Added

- add first test data for http-test-server (blueant and datscha)
- implement AssetCheck `less_than_x_outbound`
- implement AssetCheck `not_exactly_x_items`
- implement AssetCheck `x_percent_more_than`

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/0d8c47
- use ldap convenience function and refactor ldap and organigram helper functions
- updated template to https://github.com/robert-koch-institut/mex-template/commit/1d816d
- dependency update (2026-06-16)
- implement seq-repo fallback rule for units

### Removed

- dependency update (2026-06-26)

### Fixed

- temporarily switch off not_exactly_x_items assets check

## [1.14.1] - 2026-04-30

### Added

- added orcid to assets primary-sources.json

## [1.14.0] - 2026-04-29

### Added

- system: clean up of outdated dagster results
- implement AssetCheck `x_percent_less_than`

### Changes

- publisher: code maintenance (typos, naming, unified db fetching)
- datenkompass: updated mapping path in settings
- update mex-common to 1.19.0
- update lock file (2026_04_23)
- seq-repo mapping update

### Fixed

- confluence test data
- fix cookiecutter permissions

### Security

- fix CVE-2026-39892 (by updating cryptography in uv.lock)

## [1.13.2] - 2026-04-10

### Added

- AssetCheck `x_items_less_than` for open-data

### Changes

- AssetCheck rule type classifications
- update mex-common to 1.18.1

## [1.13.1] - 2026-04-02

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/43f715
- updated template to https://github.com/robert-koch-institut/mex-template/commit/172aac
- updated template to https://github.com/robert-koch-institut/mex-template/commit/491e2d

## [1.13.0] - 2026-03-25

### Added

- datenkompass: update resource, activity and bibliographic-resource handling for wave 2
- add setting for controlling s3 ssl certificate verification

### Fixed

- biospecimen: add missing loading of created ExtractedOrganization
- ff-projects: start and end dates are not shifted by a day anymore

## [1.12.0] - 2026-03-17

### Added

- s3sink writes dedicated metadata file that includes mex-package versions, checksum of
  the written items file, and timestamp of write completion

### Changes

- path to s3 items file is now
  `publisher-{mex-model major version}.{mex-model minor version}/items.ndjson`
- update mex-common to 1.16.1

## [1.11.0] - 2026-03-13

### Added

- add dagster job schedule for datenkompass

## [1.10.1] - 2026-03-11

### Fixed

- fix settings to support secrets in nested sources

## [1.10.0] - 2026-03-11

### Added

- test split by / for ff-projects extract organization
- convenience function for LDAP lookup
- update dependencies

### Changes

- update IGS extractor according to mapping changes and wrap up
- updated template to https://github.com/robert-koch-institut/mex-template/commit/0c16a6
- set postgres in compose yaml to 16.13
- lock file maintenance (2026-02-16)

### Fixed

- ff-projects: fixed extract_ff_projects_organizations() and
  get_or_create_organization() to match organizations with wikidata

## [1.9.0] - 2026-02-10

### Added

- kvis: transformation and loading of resource, variables and variable-groups

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/81bc5b
- upgrade debian docker base to trixie again

## [1.8.5] - 2026-02-05

### Fixed

- fix dagster code location name

## [1.8.4] - 2026-02-05

### Added

- add odbc and krb driver installation to dockerfile
- add postgres to docker compose configuration

### Changes

- upgrade debian docker base to trixie again

## [1.8.3] - 2026-02-03

### Fixed

- fix debian to bullseye for docker

## [1.8.2] - 2026-02-02

### Changes

- change the docker build to multi-stage build

## [1.8.1] - 2026-01-29

### Added

- enable testing against a mocked ldap container

### Changes

- update dependencies mex-artificial >= 1.3, Faker >= 40

## [1.8.0] - 2026-01-28

### Added

- extraction of kvis sql tables
- prepare testing against a mocked ldap container
- primary source helper function: add caching
- implemented asset checks for the `x_items_less_than` rule
- extract counts from IGS API
- publisher: tests for and fails if a person has more than one consent

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/33ca3a
- updated template to https://github.com/robert-koch-institut/mex-template/commit/ad26e4
- updated template to https://github.com/robert-koch-institut/mex-template/commit/203934
- updated template to https://github.com/robert-koch-institut/mex-template/commit/c5ff3e
- update mex-common dependency to 1.11
- use convenience function to obtain organizational unit merged ids
- lock file maintenance (2026-01-12)
- asset checks created during definition time in base.py
- lock file maintenance (2026-01-19)
- remove mailpit path for CI testing
- datenkompass: publish activities by unit, filter and mapping update
- switch package manager from pdm to uv
- igs mapping update resource

### Removed

- tailored tests for blueant and endnote; now generalized in test_checks_main.py
- grippeweb: clean up obsolete wasGeneratedBy transformation (mapping was removed)

### Fixed

- blueant: fix Person extraction and units written as MergedOrganization items
- seq-repo: fixed by updating model and skipping resources without date

## [1.7.0] - 2025-12-11

### Added

- ff-projects extractor creates organizations if no wikidata org is found
- opendata: transform frictionless files to variables / variable groups

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/7c3e75
- Pin Mailpit Docker image version to v1.28

### Fixed

- synopse: fix extraction of involved units

## [1.6.0] - 2025-11-28

### Added

- add convenience function to get units by synonym
- add `watch_progress` function to track progress of iterables in for loops
- add mailpit service in ci testing environment
- add requires_rki_infrastructure marker on most integration tests
- opendata: extract frictionless files for variables / variable groups

### Changes

- bumped cookiecutter template to https://github.com/robert-koch-institut/mex-template/commit/a67c71
- bumped cookiecutter template to https://github.com/robert-koch-institut/mex-template/commit/6009e2
- replace `@watch` decorator with `watch_progress` function calls across all extractors
- replace generator functions with list-returning functions for dagster compatibility
- update extractors to handle multiple organizational units per synonym mapping
- open-data: only get FG, not department unit (or 'least' unit) for resource unitInCharge
- open-data: update max number of items per page (25) in Zenodo API request

### Fixed

- organigram: fix "parentDepartment" typo in organizational_units.json
- open-data: fix typo in asset naming
- organigram: testing of cached helper function

## [1.5.1] - 2025-10-30

### Changes

- update lock file

## [1.5.0] - 2025-10-30

### Changes

- bumped cookiecutter template to https://github.com/robert-koch-institut/mex-template/commit/3c389d
- implement igs resource mapping update

## [1.4.0] - 2025-10-28

### Changes

- streamline dagster asset names
- publish all consenting persons in publisher
- bump mex-common dependency to 1.6.0
- use primary source id convenience function
- update open data resource according to mapping changes

### Fixed

- consent-mailer: fetch consent from DB in batches, to fix "URL too long" error

## [1.3.0] - 2025-10-14

### Changes

- igs wrap up

## [1.2.0] - 2025-10-07

### Added

- extract mandatory fields for igs variables and variable groups
- optional value fields for igs access platform and resource
- update mex-common dependency to 1.5
- persons have rki org as affiliation
- create s3 sink base class and bequeath to s3Sink (writes ndjson) and new S3XlsxSink (writs xlsx)
- publisher: replace references to non-consenting person ids with their respective unit ids

### Changes

- read datenkompass default values from mapping

### Fixed

- empty list handling in datenkompass
- odk variable identifier in primary source
- random list element order in some extracted entity attributes

## [1.1.1] - 2025-09-22

### Fixed

- apply odk variable filter rule

## [1.1.0] - 2025-09-11

### Added

- datenkompass: add function for html-link handling, add tests

### Changes

- update datenkompass models to not contain lists or unnecessarily optional fields

### Fixed

- make consent mailer settings inherit from BaseModel

## [1.0.0] - 2025-09-04

### Changes

- update Datenkompass according to feedback #2
- fix forgotten german PrefLabel in Beschreibung datenkompass
- log number of published datenkompass items
- fix some typos

## [0.42.0] - 2025-09-04

### Added

- `AssetCheckRule` model into `mex.extractors.pipeline.checks.models.check`
- assetcheck implementation for `x_items_more_than`-rule in `mex.extractors.pipeline.checks.main`
- AssetChecks `x_items_more_than` for blueant `mex.extractors.blueant.checks` and endnote `mex.extractors.endnote.checks`
- tests for blueant, endnote and pipeline
- yaml rule data for testing `assets\raw-data\pipeline\{extractor}\{entityType}`
- `all_checks_path` added in `mex.extractors.settings` for rules
- finished consent-mailer pipeline
- settings for the content-mailer
  - smtp server address for sending mails
  - mailHog api endpoint url for testing mail sending
- add return values to all assets for debugging and bookkeeping

### Changes

- `extracted_endnote_bibliographic_resources()` and `extracted_blueant_activities()` return `Output`-object
- improve usage of backend endpoints for merged items
- add resources by unit filter to datenkompass
- update mex-common dependency to 1.2
- update mex-artificial dependency to >1.0
- wrap up synopse

## [0.41.0] - 2025-08-21

### Changes

- update synopse according to mapping changes
- update datenkompass according to mapping changes and save items as xlsx

### Fixed

- igs test main
- reading of xml-files for endnote

## [0.40.0] - 2025-07-30

### Changes

- update mex-common to 0.65

## [0.39.0] - 2025-07-28

### Added

- add consent-mailer pipeline (unfinished)

### Changes

- bumped cookiecutter template to e886ec
- try to remove broken person references in the publisher

## [0.38.0] - 2025-07-24

### Added

- add RKI organization as unitOf to organigram units
- enable mypy linting for tests folder
- include persons from allowed primary sources in the publishing pipeline
- add contact-point mini extractor to get default contact points
- add mex-extractors version to asset and job metadata
- publisher for datenkompass

### Changes

- ensure dagster definitions are resolved, for dagster 1.11 compat
- summarize logging for synopse filtering functions
- filter out unpublished persons from contact fields and set a fallback

### Removed

- remove unused pytest fixtures

## [0.37.4] - 2025-07-11

### Changes

- increase zenodo connector patience with more backoff time

## [0.37.3] - 2025-07-10

### Changes

- endnote extractor ignores records with 50 or more authors.
- improve endnote reading from extracted raw record

## [0.37.2] - 2025-07-10

### Fixed

- change endnote identifierInPrimarySource hyphenation
- avoid identifier collision in endnote organizations and persons

## [0.37.1] - 2025-07-01

### Added

- assign fullName for endnote person

### Fixed

- remove boto3 pin again
- drop s3 signature version from client config

## [0.37.0] - 2025-07-01

### Added

- transform mandatory fields of IGS access platform and resources
- waiting time in Open Data request to API

### Changes

- odk resource hadPrimarySource to odk

### Fixed

- ifsg variable extraction
- temporarily pin boto3 to below 1.38.38

## [0.36.0] - 2025-06-19

### Added

- extract from IGS Open API

### Changes

- update endnote and open-data according to mapping changes

## [0.35.0] - 2025-06-17

### Changes

- bump mex-common dependency to 0.62.0
- install mex-common and mex-artificial from pypi instead of github

## [0.34.5] - 2025-06-16

### Added

- transform and wrap up endnote
- add `topological_sort` function to reorder a list of items based on topology

### Changes

- use helper from mex-artificial to generate and load artificial extracted items
- order organizational units according to organigram hierarchy

## [0.34.4] - 2025-05-19

### Changes

- change return type of `run_job_in_process` to bool indicating success
- update mex-common to 0.61.1

## [0.34.3] - 2025-05-19

### Changes

- update mex-common to 0.61.0

## [0.34.2] - 2025-05-15

### Removed

- remove partitioning seq-repo resources

### Fixed

- odk resource relations

## [0.34.1] - 2025-05-14

### Changes

- try out partitioning seq-repo resources

## [0.34.0] - 2025-05-13

### Added

- enabled scanning for asset_checks for dagster definitions

### Changes

- switch `asset` decorator over to dagster for proper typing
- update mex-common to 0.60.0

### Fixed

- always load parent before child
- ifsg keyword extraction
- voxco variable lookup

## [0.33.0] - 2025-04-29

### Added

- Dagster sensor to run publisher after other extractor jobs

### Changes

- update mex-common to 0.59.1 reducing generator calls and unsafe caching
- remove linting exceptions from toml and fix or skip lines directly

## [0.32.3] - 2025-04-22

### Changes

- update mex-common to 0.58.2 to increase BackendApiSink timeout to 90s

## [0.32.2] - 2025-04-17

### Changes

- update mex-common to 0.58.1 to log sink errors

## [0.32.1] - 2025-04-16

### Changes

- update mex-common to 0.58.0 with reconfigured request timeout

## [0.32.0] - 2025-04-14

### Added

- extract from endnote xml files

### Changes

- split seq-repo load function into new asset
- apply all activity filters to all extractors(except synopse) with activities
- refactor filter functionality to filter module

### Removed

- removed RDMO unused extractor
- BREAKING: remove all activity filter rules from settings

### Fixed

- exclude skipped extractor from `all_extractors` job

## [0.31.0] - 2025-03-24

### Changes

- updated mex-common dependency to 0.55.0

## [0.30.1] - 2025-03-20

### Changes

- updated mex-common dependency to 0.54.4

## [0.30.0] - 2025-03-18

### Changes

- output settings as job metadata
- update mex-common to 0.54.3
- expand publisher filter to not push MergedPersons
- quickfix publisher to always write an ndjson directly to S3
  (will become outdated by MX-1808)

## [0.29.1] - 2025-03-14

### Fixed

- provide wikidata extractor with wikidata id instead of url

## [0.29.0] - 2025-03-13

### Added

- add settings for wikidata mapping

### Changes

- update test mappings
- switch out wikidata query by names with query by id
- update seq-repo, odk, datscha-web, sumo, synopse test data
- simplify tests by using settings fixture

### Fixed

- ignore and log errors while getting vvt persons or units

## [0.28.2] - 2025-03-07

### Fixed

- fix ambiguous identifierInPrimarySources for ifsg variables and disease-resources
- fix contact-point for synopse not being loaded correctly

## [0.28.1] - 2025-03-05

### Changes

- update mex-common to 0.54.2

## [0.28.0] - 2025-03-05

### Added

- add s3 sink implementation for use with the publisher

### Changes

- let `load` function accept rule-sets and merged-items, just like sinks
- let publisher use `load` function with configurable sinks
- wrap up synopse
- update mex-common dependency to 0.53

### Removed

- remove `PublisherContainer` and `write_merged_items` in favor of generic versions
- remove `organigram` extractor, it was duplicating `mex.extractors.pipeline.organigram`

## [0.27.0] - 2025-02-17

### Changes

- update mex-common to version 0.51.0
- use new static mapping models
- move inline test mappings to `/assets` with suffix `_mock`

### Removed

- remove `mex.extractors.mapping` model in favor of `load_yaml` and `model_validate`

### Fixed

- fix setValues listyness of test mappings
- fix test mapping schema path
- fix test mapping indentations

## [0.26.0] - 2025-02-13

### Changes

- update mex-common to version 0.48.0
- simplify load function to wrap the Sink.load methods
- wrap up: confluence-vvt

### Removed

- remove BackendIdentityProvider in favor of mex-common implementation
- remove ExtractorIdentityProvider in favor of mex-common enum
- remove identity_provider setting in favor of mex-common version

## [0.25.0] - 2025-01-23

### Changes

- update mex-common to 0.47.0

## [0.24.1] - 2025-01-21

### Changes

- set dockerfile base to bullseye

### Fixed

- fix module name for dagster startup in compose.yaml

## [0.24.0] - 2025-01-15

### Added

- extractor for Open Data

### Changes

- wrap up sumo model v3 update

## [0.23.0] - 2024-12-18

### Changes

- extractors now use wikidata helper function
- BREAKING: rename artificial provider function `extracted_data` to `extracted_items`
- prefer concrete unions over base classes for merged and extracted item typing
- update mex-common to 0.45.0 and mex-model to 3.4.0

### Fixed

- fix coverage and linting issues

## [0.22.0] - 2024-12-10

### Changes

- wrap up ifsg model v3 update
- wrap up seq-repo model v3 update

## [0.21.0] - 2024-11-19

### Added

- convenience / helper functions for wikidata and primary source

### Changes

- make datscha ignore organizations with name "None"
- update mex-common to 0.41 and mex-model to 3.2

### Fixed

- fix a bunch of linting errors and remove ignored ruff codes

## [0.20.0] - 2024-11-11

### Added

- increase minimum valid artificial data count to two times the number of entity types

### Changes

- improve publishing pipeline: logging, Backend connector, allow-list

### Removed

- remove `matched` setting for the artificial extractor, since that was not implemented
- stop configuring entity-type weights for artificial data, since that broke determinism
- removed unused `-c` alias for the count setting of the artificial extractor
- deprecated mapping commit hashes in README

## [0.19.0] - 2024-10-29

### Added

- setting for configuring extractors to skip in dagster

### Changes

- BREAKING: refactor package structure from `mex.foo` to `mex.extractors.foo`
- BREAKING: Mapping extractors now returns Mapping models instead of nested dictionaries
- model v3 update: artificial, international-projects, seq-repo, synopse, blueant, sumo,
  biospecimen, odk, datscha-web, confluence-vvt, grippeweb, voxco, ifsg

### Fixed

- fix bug in seq-repo that caused exponential run-time and incorrect resource keywords
- fix artificial data generation for Integers, Loinc, and BibliographicResources
- make confluence-vvt ignore ill templated pages
- make ifsg identifierInPrimarySource unique to avoid stableTargetId collisions

## [0.18.0] - 2024-08-07

### Added

- transform voxco resources and variables

### Changes

- combine seq-repo distribution and resource extraction in one asset
- duplicate seq-repo activities are filtered out
- make dependent extractors explicitly depend on each other
  (grippeweb on confluence-vvt, biospecimen on synopse, odk on international-projects)
- add publisher pipeline to pull all merged items from backend and write them to ndjson
- BREAKING: integrate extractor specific settings in main extractor settings class.
  Environment variables change from `EXTRACTOR_PARAMETER` to `MEX_EXTRACTOR__PARAMETER`,
  access from `ExtractorSettings.parameter` to `settings.extractor.parameter`.
- update mex-common to 0.32.0

### Removed

- remove mypy ignores for arg-type and call-arg
- remove unused ldap module with is_person_in_identity_map_and_ldap function

### Fixed

- fix confluence_vvt: use interne Vorgangsnummer as identifierInPrimarySource
- remaining issues in voxco extractor

## [0.17.1] - 2024-06-14

### Fixed

- hotfix pydantic version

## [0.17.0] - 2024-06-14

### Added

- entrypoint `all-extractors`: run all extractors
- transform grippeweb resources
- wikidata aux extractor into seq-repo
- function `get_merged_organization_id_by_query_with_transform_and_load` to
  wikidata.extract module
- extract voxco data

### Changes

- update mex-common to 0.27.1
- move `mex.pipeline` documentation to `__init__` to have it in sphinx
- consolidate mocked drop connector into one general mock

### Removed

- remove unused organization_stable_target_id_by_query_sumo asset

### Fixed

- first test does not receive isolated settings but potentially production settings
- mex-drop api connector trailing slash in send request

## [0.16.0] - 2024-05-16

### Added

- add settings attributes `drop_api_key` and `drop_api_url`
- drop api connector for listing and loading files from the drop api
- add basic docker configuration with dockerfile, ignore and compose
- implement odk transform functions
- grippeweb extract and transform
- dagster schedules for non-default groups, configurable via setting `schedule`

### Changes

- update cruft template with new linters
- utilize new, more precise Identifier subclasses
- make pyodbc a soft dependency (only pipelines that use it may fail)
- switch from poetry to pdm
- move MSSQL Server authentication to general settings
- receive one or None organization from wikidata aux extractor
- adjust Timestamp usage to TemporalEntity
- move quotation marks (") filtering to mex-common from requested wikidata label

### Deprecated

- get seq-repo data via mex-drop connector (was: file)

### Removed

- remove sync-persons pipeline, stopgap mx-1572
- remove `public` as a valid sink option

### Fixed

- fix some docstring indents and typings
- ifsg extractor

## [0.15.0] - 2024-02-27

### Added

- configure open-code synchronization workflow
- add mapping connector and integrate into ifsg, seq-repo and sumo
- add odk extraction assets
- LDAP and Organigram integration for seq-repo

### Changes

- update cruft template to latest version
- update to pytest 8 and other minor/patch bumps

## [0.15.0] - 2024-01-31

### Added

- `CHANGELOG.md` documenting notable changes to this project
- a template for pull requests
- ifsg connector and entry point
- Transform seq-repo sources to ExtractedData models
- dependency: dagster-postgres
- documentation workflow to Makefile, mex.bat and as github action
- README.md for mesh data
- ifsg raw data extraction
- ifsg resource transformation
- add IFSG Variable and VariableGroup transformation
- add wikidata dagster assets
- integrate wikidata and organigram into the ifsg extractor

### Changes

- update dependencies
- split synopse extractor into multiple dagster assets
- handle new entityType attribute in merged and extracted models
- split confluence-vvt extractor into multiple dagster assets
- split-up workflow jobs
- harmonize boilerplate
- clean-up tests, raw-data and code for open-sourcing
- split sumo extractor into multiple dagster assets

### Fixed

- materialize only required assets from default asset group
- convert dagster-webserver to main dependency
- update variable filter according to mapping changes
- update resource_disease title according to mapping changes
- cover none values in data with different filtering
- fix valueset extraction

## [0.14.1] - 2023-12-20

First release in changelog
