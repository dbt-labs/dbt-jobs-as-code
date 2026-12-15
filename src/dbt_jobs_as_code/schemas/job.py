import re
from dataclasses import dataclass
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)

from dbt_jobs_as_code.schemas.common_types import (
    Execution,
    JobCompletionTriggerCondition,
    Schedule,
    Settings,
    Triggers,
    field_mandatory_int_allowed_as_string_in_schema,
    field_optional_int_allowed_as_string_in_schema,
)
from dbt_jobs_as_code.schemas.custom_environment_variable import CustomEnvironmentVariable

JOB_TYPES_WITHOUT_SCHEDULE = ["ci", "merge"]
DEFAULT_CRON = "0 0 1 1 *"

# Characters allowed in a YAML identifier key (embedded as [[identifier]] in job names).
# Must match the character class used when extracting identifiers from job names.
VALID_IDENTIFIER_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
DESCRIPTION_MAX_LENGTH = 255


@dataclass
class IdentifierInfo:
    """Information extracted from a job identifier."""

    identifier: str | None
    import_filter: str | None
    raw_identifier: str


def filter_jobs_by_import_filter(
    jobs: list["JobDefinition"], filter_value: str | None
) -> list["JobDefinition"]:
    """Filter jobs based on their identifier prefix.

    Args:
        jobs: List of jobs to filter
        filter_value: The filter value to match against. If None or empty, returns all jobs.

    Returns:
        List of jobs that match the filter criteria:
        - Jobs where filter_value is contained in _filter_import
        - Jobs with empty _filter_import
        - Jobs with _filter_import = "*"
    """
    if not filter_value:
        return jobs

    return [
        job
        for job in jobs
        if not job._filter_import  # empty filter
        or job._filter_import == "*"  # wildcard filter
        or filter_value in job._filter_import  # filter matches
    ]


def _job_definition_json_schema_extra(schema: dict) -> None:
    """Make 'schedule' required only for jobs that use one (not CI/merge jobs, and not
    jobs whose schedule trigger is off), and forbid setting both self_deferring and
    deferring_job_definition_id -- mirrors validate_self_deferring_exclusive() so
    IDEs/`jsonschema` can catch the conflict without running Python.

    A templated trigger (a string) is not known to be off, so it still requires a schedule."""
    schema["if"] = {
        "anyOf": [
            {
                "properties": {"job_type": {"enum": JOB_TYPES_WITHOUT_SCHEDULE}},
                "required": ["job_type"],
            },
            {"properties": {"triggers": {"properties": {"schedule": {"const": False}}}}},
        ]
    }
    schema["then"] = {}
    schema["else"] = {"required": ["schedule"]}
    schema["not"] = {
        "allOf": [
            {
                "properties": {"self_deferring": {"const": True}},
                "required": ["self_deferring"],
            },
            {
                "properties": {"deferring_job_definition_id": {"not": {"type": "null"}}},
                "required": ["deferring_job_definition_id"],
            },
        ]
    }


# Main model for loader
class JobDefinition(BaseModel):
    """A definition for a dbt Cloud job."""

    model_config = ConfigDict(json_schema_extra=_job_definition_json_schema_extra)

    linked_id: int | None = Field(
        default=None,
        description="The ID of the existing job in dbt Cloud that this job refers to. Used by the 'link' command (to start managing the job with identifiers) and by the 'update-jobs' command (to update the job in place).",
    )
    id: int | None = None
    identifier: str | None = Field(
        default=None,
        description="The internal job identifier for the job for dbt-jobs-as-code. Will be added at the end of the job name.",
    )
    _filter_import: str | None = None
    account_id: int = field_mandatory_int_allowed_as_string_in_schema
    project_id: int = field_mandatory_int_allowed_as_string_in_schema
    environment_id: int = field_mandatory_int_allowed_as_string_in_schema
    dbt_version: str | None = None
    name: str
    settings: Settings
    execution: Execution = Execution()
    deferring_job_definition_id: int | None = field_optional_int_allowed_as_string_in_schema
    deferring_environment_id: int | None = field_optional_int_allowed_as_string_in_schema
    self_deferring: bool = Field(
        default=False,
        description="Defer this job to its own last successful run ('This Job' in the dbt Cloud UI). Mutually exclusive with deferring_job_definition_id.",
    )
    run_generate_sources: bool
    run_lint: bool | None = False
    errors_on_lint_failure: bool | None = True
    execute_steps: list[str]
    generate_docs: bool
    schedule: Schedule | None = None
    triggers: Triggers
    description: str = Field(default="", max_length=DESCRIPTION_MAX_LENGTH)
    state: int = 1
    run_compare_changes: bool = False
    compare_changes_flags: str = "--select state:modified"
    # we don't want to enforce the list in case we add more, but still want to get those in the JSON schema
    job_type: str = Field(
        json_schema_extra={"enum": ["scheduled", "merge", "ci", "other"]},
        default="scheduled",
    )
    cost_optimization_features: list[str] = Field(
        default=[],
        json_schema_extra={
            "items": {"enum": ["state_aware_orchestration", "efficient_testing", "dbt_state"]},
        },
    )
    triggers_on_draft_pr: bool = False
    job_completion_trigger_condition: JobCompletionTriggerCondition | None = None
    custom_environment_variables: list[CustomEnvironmentVariable] = Field(
        default=[],
        json_schema_extra={
            "items": {
                "type": "object",
                "patternProperties": {
                    "^DBT_": {
                        "oneOf": [
                            {"type": "string"},
                            {"type": "number"},
                            {"type": "boolean"},
                        ]
                    },
                },
                "additionalProperties": False,
            },
        },
        description="Dictionary of custom environment variables name and value for the job. The env var name must start with DBT_.",
    )

    def __init__(self, **data: Any):
        # Check if `name` includes an identifier. If yes, set the identifier in the object. Remove the identifier from
        # the name.
        identifier_info = self._extract_identifier_from_name(data["name"])
        _filter_import = identifier_info.import_filter
        if identifier_info.identifier:
            data["identifier"] = identifier_info.identifier
            data["name"] = data["name"].replace(f" [[{identifier_info.raw_identifier}]]", "")

        # Rewrite custom environment variables to include account and project id
        environment_variables = data.get("custom_environment_variables")
        if environment_variables:
            data["custom_environment_variables"] = [
                {
                    "name": next(iter(variable.keys())),
                    "value": next(iter(variable.values())),
                    "project_id": data["project_id"],
                    "account_id": data["account_id"],
                }
                for variable in environment_variables
            ]
        else:
            data["custom_environment_variables"] = []

        super().__init__(**data)
        self._filter_import = _filter_import

    @staticmethod
    def _extract_identifier_from_name(name: str) -> IdentifierInfo:
        """Extract identifier and import filter from job name.

        Args:
            name: Job name that may contain an identifier in [[identifier]] format

        Returns:
            IdentifierInfo containing identifier details

        Raises:
            ValueError: If identifier format is invalid
        """
        matches = re.search(r"\[\[([*:a-zA-Z0-9_-]+)\]\]", name)
        if matches is None:
            return IdentifierInfo(identifier=None, import_filter="", raw_identifier="")

        raw_identifier = matches.groups()[0]
        num_colons = raw_identifier.count(":")

        if num_colons == 0:
            return IdentifierInfo(
                identifier=raw_identifier, import_filter="", raw_identifier=raw_identifier
            )
        elif num_colons == 1:
            import_filter, identifier = raw_identifier.split(":")
            return IdentifierInfo(
                identifier=identifier, import_filter=import_filter, raw_identifier=raw_identifier
            )
        else:
            raise ValueError(f"Invalid job identifier - More than 1 colon: '{raw_identifier}'")

    _extract_identifier_from_description = _extract_identifier_from_name

    def to_payload(self, use_desc_for_id: bool = False):
        """Create a dbt Cloud API payload for a JobDefinition."""

        # Rewrite the job name (or description) to embed the job ID from job.yml
        payload = self.model_copy()
        # if there is an identifier, add it to the name or description
        # otherwise, it means that we are "unlinking" the job from the job.yml
        if self.identifier:
            if use_desc_for_id:
                stored_desc = (
                    f"{self.description} [[{self.identifier}]]"
                    if self.description
                    else f"[[{self.identifier}]]"
                )
                if len(stored_desc) > DESCRIPTION_MAX_LENGTH:
                    raise ValueError(
                        f"Job description too long: '{stored_desc[:50]}...' is {len(stored_desc)} chars (max {DESCRIPTION_MAX_LENGTH})"
                    )
                payload.description = stored_desc
            else:
                payload.name = f"{self.name} [[{self.identifier}]]"
        # self_deferring isn't a dbt Cloud API field: it's a client-side alias for
        # "point deferring_job_definition_id at this job's own id". If the id isn't
        # known yet (brand-new job, not created on dbt Cloud), there's nothing to
        # self-reference yet, so it's sent as null.
        if self.self_deferring:
            payload.deferring_job_definition_id = self.id
        return payload.model_dump_json(
            exclude={
                "linked_id",
                "identifier",
                "custom_environment_variables",
                "self_deferring",
            }
        )

    def to_load_format(self, include_linked_id: bool = False):
        """Generate a dict following our YML format to dump as YML later."""

        # A job self-deferring via a literal id (set before self_deferring existed,
        # e.g. by hand in the dbt Cloud UI) must be exported using the new flag, not
        # the job's own numeric id -- a YAML file tied to one job's id isn't portable
        # to another project/environment, which defeats the point of importing it.
        is_legacy_self_deferring = (
            self.id is not None and self.deferring_job_definition_id == self.id
        )

        self.linked_id = self.id
        exclude_dict = {
            "identifier": True,
            "schedule": {
                "date": True,
                "time": True,
            },
            "id": True,
            "custom_environment_variables": True,
            "state": True,
        }
        if not include_linked_id:
            exclude_dict["linked_id"] = True

        data = self.model_dump(exclude=exclude_dict)
        if is_legacy_self_deferring:
            data["self_deferring"] = True
            data["deferring_job_definition_id"] = None
        data["custom_environment_variables"] = []
        for env_var in self.custom_environment_variables:
            data["custom_environment_variables"].append({env_var.name: env_var.value})
        return data

    def to_url(self, account_url: str) -> str:
        """Generate a URL for the job in dbt Cloud."""
        return f"{account_url}/deploy/{self.account_id}/projects/{self.project_id}/jobs/{self.id}"

    @model_validator(mode="after")
    def validate_self_deferring_exclusive(self):
        """self_deferring and deferring_job_definition_id both point at the deferral
        target; only one of them can be the source of truth for a given job."""
        if self.self_deferring and self.deferring_job_definition_id is not None:
            raise ValueError(
                "'self_deferring' and 'deferring_job_definition_id' are mutually exclusive"
            )
        return self

    @model_validator(mode="after")
    def default_schedule_when_not_needed(self):
        """Default the schedule of jobs that don't use one: CI and merge jobs, and jobs
        whose schedule trigger is off. It is required when the schedule trigger is on."""
        if self.schedule is None:
            if self.job_type in JOB_TYPES_WITHOUT_SCHEDULE or not self.triggers.schedule:
                self.schedule = Schedule(cron=DEFAULT_CRON)
            else:
                raise ValueError(
                    f"'schedule' is required for '{self.job_type}' jobs when 'triggers.schedule' is true"
                )
        return self

    @model_validator(mode="after")
    def validate_cron_expression(self):
        """Validate the cron expression and include job ID in error message if invalid."""
        assert self.schedule is not None, (
            "default_schedule_when_not_needed runs first and always sets a schedule or raises"
        )
        if not Schedule.validate_cron(self.schedule.cron):
            job_id_str = f" (Job ID: {self.id})" if self.id is not None else ""
            identifier_str = f" (Identifier: {self.identifier})" if self.identifier else ""
            project_id_str = (
                f" (Project ID: {self.project_id})" if self.project_id is not None else ""
            )
            environment_id_str = (
                f" (Environment ID: {self.environment_id})"
                if self.environment_id is not None
                else ""
            )
            raise ValueError(
                f"The cron expression '{self.schedule.cron}' is not valid{job_id_str}{identifier_str}{project_id_str}{environment_id_str}"
            )
        return self


class JobMissingFields(JobDefinition):
    """This class can be used to identify when there are new fields added to jobs
    We don't add the not needed fields to the JobDefinition model to prevent the tool from breaking with any API change
    """

    model_config = ConfigDict(extra="forbid")

    # when adding fields we also need to update the test for pytest

    # TODO: Add to JobDefinition model when the feature is out
    force_node_selection: bool | None = True

    # Fusion-related fields
    is_fusion_ready_override: bool | None = False
    fusion_readiness: Any | None = None

    # Unneeded read-only fields
    raw_dbt_version: str | None = None
    deactivation_reason: Any | None = None
    created_at: str = ""
    updated_at: str = ""
    deactivated: bool
    run_failure_count: int = 0
    lifecycle_webhooks: bool = False
    lifecycle_webhooks_url: str | None = None
    is_deferrable: bool = False
    generate_sources: bool = False
    cron_humanized: str = ""
    next_run: str | None = ""
    next_run_humanized: str | None = ""
    is_system: bool
    account: Any
    project: Any
    environment: Any
    most_recent_run: Any
    most_recent_completed_run: Any
