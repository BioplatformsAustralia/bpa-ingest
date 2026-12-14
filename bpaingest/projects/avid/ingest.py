import os
import re


from glob import glob
from unipath import Path

from . import files
from .contextual import AVIDLibraryContextual, AVIDDatasetControlContextual
from .tracking import AVIDGoogleTrackMetadata
from ...sensitive_species_wrapper import SensitiveSpeciesWrapper
from ...abstract import BaseMetadata
from ...libs import ingest_utils
from ...libs.excel_wrapper import make_field_definition as fld, make_skip_column as skp

from ...util import (
    sample_id_to_ckan_name,
    apply_cc_by_license,
    common_values,
)


common_context = [AVIDLibraryContextual, AVIDDatasetControlContextual]

CONSORTIUM_ORG_NAME = "aus-venom-consortium-members"


class AVIDBaseMetadata(BaseMetadata):
    initiative = "Australian Venom Innovation and Discovery"
    organization = "aus-venom"
    generaliser = None

    def __init__(self, logger, metadata_path, contextual_metadata=None, metadata_info=None):
        super().__init__(logger, metadata_path)
        self.path = Path(metadata_path)
        self.contextual_metadata = contextual_metadata
        self.metadata_info = metadata_info
        self.google_track_meta = AVIDGoogleTrackMetadata(logger)
        self.generaliser = SensitiveSpeciesWrapper(
            self._logger, package_id_keyname="bioplatforms_library_id"
        )

    notes_mapping = [
        {"key": "family", "separator": ", "},
        {"key": "genus", "separator": " "},
        {"key": "species", "separator": ", Library ID: "},
        {"key": "library_id", "separator": ", "},
        {"key": "sample_id", "separator": ", "},
        {"key": "taxonomic_group", "separator": ", Project Lead: "},
        {"key": "project_lead"},
    ]
    title_mapping = [
        {"key": "common_name", "separator": ", "},
        {"key": "data_type", "separator": ", "},
        {"key": "library_type", "separator": ", "},
        {"key": "tissue"},
    ]
    spreadsheet = {
        "fields": [
            fld(
                "bioplatforms_sample_id",
                "bioplatforms_sample_id",
                coerce=ingest_utils.extract_ands_id,
            ),
            fld("sample_id", "sample_id", optional=True),
            fld(
                "bioplatforms_library_id",
                re.compile(r"bioplatforms_library_[Ii][Dd]"),
                coerce=ingest_utils.extract_ands_id,
            ),
            fld(
                "bioplatforms_dataset_id",
                "bioplatforms_dataset_id",
                coerce=ingest_utils.extract_ands_id,
            ),
            fld("library_construction_protocol", "library_construction_protocol"),
            fld("run_format", "run format", optional=True),
            fld("work_order", "work_order", coerce=ingest_utils.int_or_comment),
            fld("specimen_id", re.compile(r"specimen_[Ii][Dd]"), optional=True),
            fld("data_context", "data_context", optional=True),
            fld("library_type", "library_type"),
            fld("library_layout", "library_layout"),
            fld("facility_sample_id", "facility_sample_id"),
            fld("sequencing_facility", "sequencing_facility"),
            fld("sequencing_model", "sequencing_model"),
            fld("library_strategy", "library_strategy"),
            fld("library_selection", "library_selection"),
            fld("library_source", "library_source"),
            fld(
                "library_prep_date",
                "library_prep_date",
                coerce=ingest_utils.get_date_isoformat,
            ),
            fld("library_prepared_by", "library_prepared_by"),
            fld("library_location", "library_location"),
            fld("library_status", "library_status", optional=True),
            fld("library_comments", "library_comments"),
            fld("dna_treatment", "dna_treatment"),
            fld("library_index_id", "library_index_id"),
            fld("library_index_sequence", "library_index_seq"),
            fld("library_oligo_sequence", "library_oligo_sequence"),
            fld("insert_size_range", "insert_size_range"),
            fld("library_ng_ul", "library_ng_ul"),
            fld("library_pcr_reps", "library_pcr_reps"),
            fld("library_pcr_cycles", "library_pcr_cycles"),
            fld("n_libraries_pooled", "n_libraries_pooled"),
            fld("flowcell_type", "flowcell_type"),
            fld("flowcell_id", "flowcell_id"),
            fld("cell_postion", "cell_postion"),
            fld("movie_length", "movie_length"),
            fld("analysis_software", "analysis_software"),
            fld("file_name", "file_name", optional=True),
            fld("experimental_design", "experimental_design"),
            fld("sequencing_platform", "sequencing_platform"),
            fld("facility_project_code", "facility_project_code", optional=True),
            fld(
                "sequencing_kit_chemistry_version",
                "sequencing_kit_chemistry_version",
                optional=True,
            ),
            fld("bioplatforms_project", "bioplatforms_project"),
            fld("scientific_name", "scientific_name", optional=True),
            fld('project_lead', re.compile(r"[Pp]roject_lead"), optional=True),
            fld("project_collaborators", "project_collaborators", optional=True),
            fld("bait_set_name", "bait_set_name"),
            fld("bait_set_reference", "bait_set_reference"),
            fld("library_index_id_dual", "library_index_id_dual"),
            fld("library_index_seq_dual", "library_index_seq_dual"),
            fld("library_oligo_sequence_dual", "library_oligo_sequence_dual"),
            fld("fast5_compression", "fast5_compression"),
            fld("model_base_caller", "model_base_caller"),
        ],
        "options": {
            "sheet_name": [
                "libmetadata",
                "library_genomics",
                "library_metadata",
                "Sequencing metadata"
            ],
            "header_length": 1,
            "column_name_row_index": 0,
        },
    }

    def _set_metadata_vars(self, filename):
        self.xlsx_info = self.metadata_info[os.path.basename(filename)]
        self.ticket = self.xlsx_info["ticket"]

    def apply_location_generalisation(self, packages):
            if packages:
                return self.generaliser.apply_location_generalisation(packages)



    def _get_common_packages(self):
        self._logger.info(
            "Ingesting {} metadata from {}".format(self.initiative, self.path)
        )
        packages = []
        for fname in glob(self.path + "/*.xlsx"):
            self._logger.info(
                "Processing {} metadata file {}".format(
                    self.initiative, os.path.basename(fname)
                )
            )
            rows = self.parse_spreadsheet(fname, self.metadata_info)
            if self.method_exists("_set_metadata_vars"):
                self._set_metadata_vars(fname)
            for row in rows:
                if not row.bioplatforms_sample_id and not row.flowcell_id:
                    # skip empty rows
                    continue
                bioplatforms_sample_id = row.bioplatforms_sample_id
                bioplatforms_library_id = row.bioplatforms_library_id
                bioplatforms_dataset_id = row.bioplatforms_dataset_id
                obj = row._asdict()
                track_meta = self.get_tracking_info(row.ticket)
                if track_meta is not None:
                    obj.update(track_meta._asdict())
                # put back the sample and library ids that may be wiped out by the tracking sheet
                obj.update(
                    {
                        "bioplatforms_sample_id": bioplatforms_sample_id,
                        "bioplatforms_library_id": bioplatforms_library_id,
                    })
                context = {}
                for contextual_source in self.contextual_metadata:
                    context.update(contextual_source.get(row.bioplatforms_sample_id))
                obj.update(context)
                if not hasattr(row, "flowcell_id"):
                    # name is populated by the subclass after the fact
                    name = "No flowcell- override in sublass"
                else:
                    name = sample_id_to_ckan_name(
                        "{}".format(bioplatforms_library_id.split("/")[-1]),
                        self.ckan_data_type,
                        "{}".format(row.flowcell_id),
                    )

                obj.update(
                    {
                        "name": name,
                        "id": name,
                        "type": self.ckan_data_type,
                        "sequence_data_type": self.sequence_data_type,
                        "license_id": apply_cc_by_license(),
                        "date_of_transfer": ingest_utils.get_date_isoformat(
                            self._logger,
                            self.get_tracking_info(row.ticket, "date_of_transfer"),
                        ),
                        "date_of_transfer_to_archive": ingest_utils.get_date_isoformat(
                            self._logger,
                            self.get_tracking_info(
                                row.ticket, "date_of_transfer_to_archive"
                            ),
                        ),
                    }
                )
                self._add_datatype_specific_info_to_package(obj, row, fname)
                self.build_title_into_object(obj)
                self.build_notes_into_object(obj)
                ingest_utils.permissions_organization_member_after_embargo(
                    self._logger,
                    obj,
                    "date_of_transfer_to_archive",
                    self.embargo_days,
                    CONSORTIUM_ORG_NAME,
                )
                ingest_utils.apply_access_control(self._logger, self, obj)
                obj["tags"] = [{"name": "{:.100}".format(t)} for t in self.tag_names]
                packages.append(obj)
        return packages



class AVIDIlluminaShortreadMetadata(AVIDBaseMetadata):
    ckan_data_type = "avid-illumina-shortread"
    technology = "illumina-shortread"
    sequence_data_type = "illumina-shortread"
    embargo_days = 365
    contextual_classes = common_context
    metadata_patterns = [r"^.*\.md5$", r"^.*_metadata.*.*\.xlsx$"]
    metadata_urls = [
        "https://downloads-qcif.bioplatforms.com/bpa/avid_staging/illumina-shortread/",
    ]
    metadata_url_components = ("ticket",)
    resource_linkage = ("library_id", "flowcell_id")

    md5 = {
        "match": [
            files.illumina_shortread_re,
        ],
        "skip": [
            re.compile(r"^.*_metadata.*\.xlsx$"),
            re.compile(r"^.*SampleSheet.*"),
            re.compile(r"^.*TestFiles\.exe.*"),
            re.compile(r"^.*DataValidation\.pdf.*"),
            re.compile(r"^.*checksums\.(exf|md5)$"),
        ],
    }
    description = "Illumina Shortread"
    tag_names = ["genomics", "illumina-short-read"]

    def _get_packages(self):
        packages = self._get_common_packages()
        return packages

    def _add_datatype_specific_info_to_package(self, obj, row, filename):
        flowcell_id = re.match(r"^.*_([^_]+)_metadata.*\.xlsx", filename).groups()[0]
        obj.update(
            {
                "flow_cell_id": flowcell_id,
                "library_id": obj["bioplatforms_library_id"].split("/")[-1],
            }
        )

    def _get_resources(self):
        return self._get_common_resources()

    def _add_datatype_specific_info_to_resource(self, resource, md5_file=None):
        pass

    def _build_resource_linkage(self, xlsx_info, resource, file_info):
        return (
            resource["library_id"],
            resource["flow_cell_id"],
        )


class AVIDPacbioHifiMetadata(AVIDBaseMetadata):
    ckan_data_type = "avid-pacbio-hifi"
    technology = "pacbio-hifi"
    sequence_data_type = "pacbio-hifi"
    embargo_days = 365
    contextual_classes = common_context
    metadata_patterns = [r"^.*\.md5$", r"^.*[\._]metadata.*.*\.xlsx$"]
    metadata_urls = [
        "https://downloads-qcif.bioplatforms.com/bpa/avid_staging/pacbio-hifi/",
    ]
    metadata_url_components = ("ticket",)
    resource_linkage = ("bioplatforms_library_id", "flowcell_id")
    spreadsheet = {
        "fields": [
            fld(
                "bioplatforms_library_id",
                re.compile(r"library_[Ii][Dd]|bioplatforms_library_id"),
                coerce=ingest_utils.extract_ands_id,
            ),
            fld(
                "bioplatforms_sample_id",
                re.compile(r"sample_[Ii][Dd]|bioplatforms_sample_id"),
                coerce=ingest_utils.extract_ands_id,
            ),
            fld(
                "bioplatforms_dataset_id",
                re.compile(r"dataset_[Ii][Dd]|bioplatforms_dataset_id"),
                coerce=ingest_utils.extract_ands_id,
            ),
            fld("work_order", "work_order", coerce=ingest_utils.int_or_comment),
            fld("specimen_id", re.compile(r"specimen_[Ii][Dd]")),
            fld("tissue_number", "tissue_number", optional=True),
            fld("data_context", "data_context"),
            fld("sample_id", "sample_id"),
            fld("library_layout", "library_layout"),
            fld("sequencing_model", "sequencing_model"),
            fld("insert_size_range", "insert_size_range"),
            fld("flowcell_type", "flowcell_type"),
            fld("cell_postion", "cell_postion"),
            fld("movie_length", "movie_length"),
            fld("analysis_software", "analysis_software"),
            fld("analysis_software_version", "analysis_software_version", optional=True),
            fld("file_name", "file_name", optional=True),
            fld("file_type", "file_type", optional=True),
            fld("library_construction_protocol", "library_construction_protocol"),
            fld("library_strategy", "library_strategy"),
            fld("library_selection", "library_selection"),
            fld("library_source", "library_source"),
            fld("genus", "genus", optional=True),
            fld("species", "species", optional=True),
            fld("facility_sample_id", "facility_sample_id"),
            fld("library_type", "library_type"),
            fld(
                "library_prep_date",
                "library_prep_date",
                coerce=ingest_utils.get_date_isoformat,
            ),
            fld("library_prepared_by", "library_prepared_by"),
            fld("experimental_design", "experimental_design"),
            fld("data_custodian", "data_custodian", optional=True),
            fld("dna_treatment", "dna_treatment"),
            fld("library_index_id", "library_index_id"),
            fld("library_index_sequence", "library_index_seq"),
            fld("library_oligo_sequence", "library_oligo_sequence"),
            fld("library_pcr_reps", "library_pcr_reps"),
            fld("library_pcr_cycles", "library_pcr_cycles"),
            fld("library_ng_ul", "library_ng_ul"),
            fld("library_comments", "library_comments"),
            fld("library_location", "library_location"),
            fld("library_status", "library_status", optional=True),
            fld("sequencing_facility", "sequencing_facility"),
            fld("n_libraries_pooled", "n_libraries_pooled"),
            fld("sequencing_platform", "sequencing_platform"),
            fld("flowcell_id", "flowcell_id"),
            fld(
                "sequencing_kit_chemistry_version",
                "sequencing_kit_chemistry_version",
                optional=True,
            ),
            fld("facility_project_code", "facility_project_code", optional=True),
            fld("bioplatforms_project", "bioplatforms_project", optional=True),
            fld("bait_set_name", "bait_set_name", optional=True),
            fld("bait_set_reference", "bait_set_reference", optional=True),
            fld("library_index_id_dual", "library_index_id_dual", optional=True),
            fld("library_index_seq_dual", "library_index_seq_dual", optional=True),
            fld(
                "library_oligo_sequence_dual",
                "library_oligo_sequence_dual",
                optional=True,
            ),
            fld("fast5_compression", "fast5_compression", optional=True),
            fld("model_base_caller", "model_base_caller", optional=True),
            fld("scientific_name", "scientific_name", optional=True),
            fld("project_lead", "project_lead", optional=True),
            fld("project_collaborators", "project_collaborators", optional=True),

        ],
        "options": {
            "sheet_name": "Sequencing metadata",
            "header_length": 1,
            "column_name_row_index": 0,
        },
    }
    md5 = {
        "match": [
            files.pacbio_hifi_filename_re,
            files.pacbio_hifi_filename_2_re,
            files.pacbio_hifi_metadata_sheet_re,
            files.pacbio_hifi_common_re,
        ],
        "skip": [
            re.compile(r"^.*[\._]metadata\.xlsx$"),
            re.compile(r"^.*SampleSheet.*"),
            re.compile(r"^.*TestFiles\.exe.*"),
        ],
    }
    common_files_match = [
        files.pacbio_hifi_common_re,
    ]
    common_files_linkage = ("flowcell_id",)

    description = "Pacbio HiFi"

    tag_names = ["pacbio-hifi"]

    def __init__(
        self, logger, metadata_path, contextual_metadata=None, metadata_info=None
    ):
        super().__init__(logger, metadata_path)
        self.path = Path(metadata_path)
        self.contextual_metadata = contextual_metadata
        self.metadata_info = metadata_info
        self.google_track_meta = AVIDGoogleTrackMetadata(logger)

    def _get_packages(self):
        return self._get_common_packages()

    def _add_datatype_specific_info_to_package(self, obj, row, filename):
        obj.update(
            {

                "library_id": obj["bioplatforms_library_id"].split("/")[-1],
                "dataset_url": self.get_tracking_info(row.ticket, "download")
            }
        )
        # below fields are in the metadata, but not required in the packages schema
        del obj["ccg_jira_ticket"]
        del obj["download"]


    def _get_resources(self):
        resources = self._get_common_resources()
        return resources + self.generate_common_files_resources(resources)

    def _add_datatype_specific_info_to_resource(self, resource, md5_file=None):
        # none for PACbio-hifi
        return

    def _build_resource_linkage(self, xlsx_info, resource, file_info):
        return (
            ingest_utils.extract_ands_id(
                self._logger,
                file_info.get("library_id")),
                resource["flowcell_id"],
        )

    def _build_common_files_linkage(self, xlsx_info, resource, file_info):
        return (resource["flowcell_id"],)

class AVIDGenomeAssemblyMetadata(AVIDBaseMetadata):
    ckan_data_type = "avid-genome-assembly"
    technology = "genome-assembly"
    sequence_data_type = "genome-assembly"
    embargo_days = 365
    contextual_classes = common_context
    metadata_patterns = [r"^.*\.md5$", r"^.*\.xlsx$"]
    metadata_urls = [
        "https://downloads-qcif.bioplatforms.com/bpa/avid_staging/assembly/",
    ]
    metadata_url_components = ("ticket",)
    resource_linkage = ("bioplatforms_assembly_id","ticket")
    spreadsheet = {
        "fields": [

            fld('bioplatforms_assembly_id', 'bioplatforms_assembly_id',
                coerce=ingest_utils.extract_ands_id),
            fld('bpa_package_id',  re.compile(r"(bioplatforms_package_id|bpa_package_id)")),
            # note the following ids are not coerced to ands ids as they may contain lists
            fld('bioplatforms_library_id', 'bioplatforms_library_id'),
            fld('bioplatforms_sample_id', 'bioplatforms_sample_id'),
            fld('bioplatforms_dataset_id', 'bioplatforms_dataset_id'),
            fld('bioplatforms_project_id',  re.compile(r"(bioplatforms_project|bioplatforms_project_id)")),
            fld('bioproject_title', 'bioproject_title'),
            fld('bioproject_description', 'bioproject_description'),
            fld('assembly_tolid', 'assembly_tolid'),
            fld('insdc_root_bioproject', 'insdc_root_bioproject'),
            fld('insdc_assembly_accession_primary', 'insdc_assembly_accession_primary'),
            fld('insdc_assembly_accession_secondary', 'insdc_assembly_accession_secondary'),
            fld('code_repository', 'code_repository'),
            fld('code_repository_hash', 'code_repository_hash'),
            fld('insdc_status', 'insdc_status'),
            fld('insdc_hold_date', 'insdc_hold_date', coerce=ingest_utils.get_date_isoformat),
            fld('assembly_timestamp', 'assembly_timestamp', coerce=ingest_utils.get_time),
            fld('assembly_version', 'assembly_version', coerce=ingest_utils.get_int),
            fld('assembly_size_primary', 'assembly_size_primary', coerce=ingest_utils.get_int),
            fld('n50_length_primary', 'n50_length_primary', coerce=ingest_utils.get_int),
            fld('assembly_size_secondary', 'assembly_size_secondary', coerce=ingest_utils.get_int),
            fld('n50_length_secondary', 'n50_length_secondary', coerce=ingest_utils.get_int),
            fld('busco_string_primary', 'busco_string_primary'),
            fld('busco_string_secondary', 'busco_string_secondary', optional=True),
            fld('sequencing_depth', 'sequencing_depth', coerce=ingest_utils.get_int),
            fld('sequence_data_types', 'sequence_data_types'),
            fld('taxon_id', 'taxon_id', coerce=ingest_utils.get_int),
            fld('scientific_name', 'scientific_name'),
            fld('ncbi_common_name', 'ncbi_common_name'),
            fld('ncbi_family', 'ncbi_family'),
            fld('ncbi_genus', 'ncbi_genus'),
            fld('ncbi_species', 'ncbi_species'),

        ],
        "options": {
            "sheet_name": "Metadata",
            "header_length": 1,
            "column_name_row_index": 0,
        },
    }
    md5 = {
        "match": [files.genome_assembly_filename_re],
        "skip": [
            re.compile(r"^.*\.xlsx$"),
            re.compile(r"^.*\.json$"),
        ],
    }
    notes_mapping = [
        {"key": "ncbi_family", "separator": ", "},
        {"key": "ncbi_species", "separator": ", Assembly ID: "},
        {"key": "bioplatforms_assembly_id"},

    ]
    title_mapping = [
        {"key": "ncbi_common_name", "separator": ", "},
        {"key": "data_type"},
    ]
    description = "Genome Assembly"

    tag_names = ["avid-genome-assembly"]

    def __init__(
        self, logger, metadata_path, contextual_metadata=None, metadata_info=None
    ):
        super().__init__(logger, metadata_path)
        self.path = Path(metadata_path)
        self.contextual_metadata = contextual_metadata
        self.metadata_info = metadata_info
        self.google_track_meta = AVIDGoogleTrackMetadata(logger)

    def _get_packages(self):
        return self._get_common_packages()

    def _add_datatype_specific_info_to_package(self, obj, row, filename):
        bioplatforms_assembly_id = row.bioplatforms_assembly_id
        bioplatforms_assembly_version = "v" + str(row.assembly_version)
        obj["name"] = sample_id_to_ckan_name(
            bioplatforms_assembly_id.split("/")[-1], self.ckan_data_type, bioplatforms_assembly_version
        )
        obj["id"] = obj["name"]
        # We do not process any contextual data - it all comes from the metadata supplied
        # by ATOL in the _metadata.xlsx file.

        obj.update(
            {
                "folder_name": self.get_tracking_info(row.ticket, "folder_name"),
                "dataset_url": self.get_tracking_info(row.ticket, "download"),
            }
        )

    def _get_resources(self):
        return self._get_common_resources()

    def _add_datatype_specific_info_to_resource(self, resource, md5_file=None):
        resource["bioplatforms_assembly_id"] = ingest_utils.extract_ands_id(
            self._logger, resource["bioplatforms_assembly_id"]
        )
        return

    def _build_resource_linkage(self, xlsx_info, resource, file_info):
        return (resource["bioplatforms_assembly_id"],
                xlsx_info["ticket"])

class AVIDONTPromethionMetadata(AVIDBaseMetadata):
        ckan_data_type = "avid-ont-promethion"
        technology = "ont-promethion"
        sequence_data_type = "ont-promethion"
        embargo_days = 365
        contextual_classes = common_context
        metadata_patterns = [r"^.*\.md5$", r"^.*_metadata.*.*\.xlsx$"]
        metadata_urls = [
            "https://downloads-qcif.bioplatforms.com/bpa/avid_staging/ont-promethion/",
        ]
        metadata_url_components = ("ticket",)
        resource_linkage = ("bioplatforms_library_id", "flowcell_id", "run_number",)
        spreadsheet = {
            "fields": [
                fld('bioplatforms_project', 'bioplatforms_project'),
                fld('bioplatforms_library_id', 'bioplatforms_library_id', coerce=ingest_utils.extract_ands_id),
                fld('bioplatforms_sample_id', 'bioplatforms_sample_id', coerce=ingest_utils.extract_ands_id),
                fld('bioplatforms_dataset_id', 'bioplatforms_dataset_id', coerce=ingest_utils.extract_ands_id),
                fld('work_order', 'work_order', coerce=ingest_utils.int_or_comment),
                fld('facility_project_code', 'facility_project_code'),
                fld('specimen_id', 'specimen_id'),
                fld('sample_id', 'sample_id'),
                fld('scientific_name', 'scientific_name'),
                fld('project_lead', 'project_lead'),
                fld('project_collaborators', 'project_collaborators'),
                fld('data_context', 'data_context'),
                fld('library_type', 'library_type'),
                fld('library_layout', 'library_layout'),
                fld('facility_sample_id', 'facility_sample_id'),
                fld('sequencing_facility', 'sequencing_facility'),
                fld('sequencing_platform', 'sequencing_platform'),
                fld('sequencing_model', 'sequencing_model'),
                fld('library_construction_protocol', 'library_construction_protocol'),
                fld('library_strategy', 'library_strategy'),
                fld('bait_set_name', 'bait_set_name'),
                fld('bait_set_reference', 'bait_set_reference'),
                fld('library_selection', 'library_selection'),
                fld('library_source', 'library_source'),
                fld('library_prep_date', 'library_prep_date', coerce=ingest_utils.get_date_isoformat),
                fld('library_prepared_by', 'library_prepared_by'),
                fld('library_location', 'library_location'),
                fld('library_comments', 'library_comments'),
                fld('dna_treatment', 'dna_treatment'),
                fld('library_index_id', 'library_index_id'),
                fld('library_index_seq', 'library_index_seq'),
                fld('library_oligo_sequence', 'library_oligo_sequence'),
                fld('library_index_id_dual', 'library_index_id_dual'),
                fld('library_index_seq_dual', 'library_index_seq_dual'),
                fld('library_oligo_sequence_dual', 'library_oligo_sequence_dual'),
                fld('insert_size_range', 'insert_size_range'),
                fld('library_ng_ul', 'library_ng_ul'),
                fld('library_pcr_cycles', 'library_pcr_cycles'),
                fld('library_pcr_reps', 'library_pcr_reps'),
                fld('n_libraries_pooled', 'n_libraries_pooled'),
                fld('flowcell_type', 'flowcell_type'),
                fld('flowcell_id', 'flowcell_id'),
                fld('cell_postion', 'cell_postion'),
                fld('movie_length', 'movie_length'),
                fld('sequencing_kit_chemistry_version', 'sequencing_kit_chemistry_version'),
                fld('analysis_software', 'analysis_software'),
                fld('experimental_design', 'experimental_design'),
                fld('fast5_compression', 'fast5_compression'),
                fld('model_base_caller', 'model_base_caller'),

            ],
            "options": {
                "sheet_name": [
                    "libmetadata",
                    "library_genomics",
                    "library_metadata",
                    "Sequencing metadata",
                    "Library metadata"
                ],
                "header_length": 1,
                "column_name_row_index": 0,
            },
        }
        md5 = {
            "match": [files.ont_promethion_re,
                      files.ont_promethion_common_re,
                      ],
            "skip": [
                re.compile(r"^.*_metadata.*\.xlsx$"),
                re.compile(r"^.*SampleSheet.*"),
                re.compile(r"^.*TestFiles\.exe.*"),
            ],
        }
        common_files_match = [
            files.ont_promethion_common_re,
        ]
        common_files_linkage = ("flowcell_id", "run_number")

        description = "ONT PromethION"
        tag_names = ["ont-promethion"]

        def _get_packages(self):
            packages = self._get_common_packages()
            for package in packages:
                self.track_xlsx_resource(package, package["filename"])
                del package["filename"]
            return packages

        def _add_datatype_specific_info_to_package(self, obj, row, filename):
            run_number = re.match(r"^.*_([^_]+)_metadata.*\.xlsx", filename).groups()[0]
            if run_number is None or row.flowcell_id == run_number:
                run_number = "1"
            else:
                run_number = run_number.split("Run")[-1]
            obj.update(
                {
                    "run_number": run_number,
                    "library_id": row.bioplatforms_library_id.split("/")[-1],
                    "filename": filename,  # this is removed, it is only added for resource linkage tracking.
                }
            )

        def _get_resources(self):
            resources = self._get_common_resources()
            common_resources = self.generate_common_files_resources(resources)
            return resources + common_resources + self.generate_xlsx_resources()

        def _add_datatype_specific_info_to_resource(self, resource, md5_file):
            if "library_id" in resource and resource["library_id"] is not None:
                resource["bioplatforms_library_id"] = ingest_utils.extract_ands_id(
                    self._logger, resource["library_id"]
                )
            if "run_number" not in resource or resource["run_number"] is None:
                resource["run_number"] = "1"
            return

        def _build_resource_linkage(self, xlsx_info, resource, file_info):
            return (
                resource["bioplatforms_library_id"],
                resource["flow_cell_id"],
                resource["run_number"],
            )

        def _build_common_files_linkage(self, xlsx_info, resource, file_info):
            return (
                resource["flow_cell_id"],
                resource["run_number"],
            )



