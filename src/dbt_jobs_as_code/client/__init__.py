import os
import re
from typing import Any

import requests
from importlib_metadata import version
from loguru import logger
from pydantic import ValidationError
from urllib3.exceptions import InsecureRequestWarning

from dbt_jobs_as_code.schemas.custom_environment_variable import (
    CustomEnvironmentVariable,
    CustomEnvironmentVariablePayload,
)
from dbt_jobs_as_code.schemas.job import JobDefinition, JobMissingFields

VERSION = f"v{version('dbt-jobs-as-code')}" if os.getenv("DBT_JOB_ID", "") == "" else "dev"


class DBTCloudException(Exception):
    pass


class DBTCloudParamsException(Exception):
    pass


class DBTCloud:
    """A minimalistic API client for fetching dbt Cloud data."""

    def __init__(
        self,
        account_id: int,
        api_key: str | None,
        base_url: str = "https://cloud.getdbt.com",
        disable_ssl_verification: bool = False,
        use_desc_for_id: bool = False,
    ) -> None:
        self.account_id = account_id
        self._api_key = api_key
        self._use_desc_for_id = use_desc_for_id
        self._environment_variable_cache: dict[
            int, dict[str, CustomEnvironmentVariablePayload]
        ] = {}
        self._created_job_ids: dict[str, int] = {}

        self.base_url = base_url.rstrip("/")
        self._headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
            "User-Agent": f"dbt-jobs-as-code/{VERSION}",
        }
        self._verify = not disable_ssl_verification
        if not self._verify:
            requests.packages.urllib3.disable_warnings(category=InsecureRequestWarning)  # type: ignore
            logger.warning(
                "SSL verification is disabled. This is not recommended unless you absolutely need this config."
            )
        self._session = requests.Session()

    def _clear_env_var_cache(self, job_definition_id: int | None) -> None:
        """Clear out any cached environment variables for a given job."""
        if job_definition_id in self._environment_variable_cache:
            del self._environment_variable_cache[job_definition_id]

    @staticmethod
    def _pre_process_job_data(data: dict) -> dict:
        """Move [[identifier]] from description back to name for internal processing."""
        description = data.get("description", "")
        if not description:
            return data

        identifier_info = JobDefinition._extract_identifier_from_description(description)
        if not identifier_info.identifier:
            return data

        data = dict(data)  # shallow copy to avoid mutating caller's dict
        raw_id = identifier_info.raw_identifier
        # Strip " [[raw_id]]" or "[[raw_id]]" from description (first occurrence only)
        data["description"] = re.sub(
            r" ?\[\[" + re.escape(raw_id) + r"\]\]",
            "",
            description,
            count=1,
        )
        # Move identifier to name (where JobDefinition.__init__ expects it)
        data["name"] = f"{data['name']} [[{raw_id}]]"
        return data

    def _check_for_creds(self):
        """Confirm the presence of credentials"""
        if not self._api_key:
            raise DBTCloudParamsException("An API key is required to get dbt Cloud jobs.")

        if not self.account_id:
            raise DBTCloudParamsException("An account_id is required to get dbt Cloud jobs.")

    def build_mapping_job_identifier_job_id(self, cloud_jobs: list[JobDefinition] | None = None):
        if cloud_jobs is None:
            # TODO, we should filter things here at least if we call it often
            cloud_jobs = self.get_jobs()

        mapping_job_identifier_job_id = {}
        for job in cloud_jobs:
            if job.identifier is not None:
                mapping_job_identifier_job_id[job.identifier] = job.id

        return mapping_job_identifier_job_id

    def update_job(self, job: JobDefinition) -> JobDefinition:
        """Update an existing dbt Cloud job using a new JobDefinition"""

        logger.debug("Updating {job_name}. {job}", job_name=job.name, job=job)

        response = self._session.post(  # Yes, it's actually a POST. Ew.
            url=f"{self.base_url}/api/v2/accounts/{self.account_id}/jobs/{job.id}/",
            headers=self._headers,
            data=job.to_payload(use_desc_for_id=self._use_desc_for_id),
            verify=self._verify,
        )

        if response.status_code >= 400:
            logger.error(response.json())
            raise DBTCloudException(f"Error updating job {job.name}")
        else:
            logger.success("Job updated successfully.")

        raw_data = response.json()["data"]
        if self._use_desc_for_id:
            raw_data = DBTCloud._pre_process_job_data(raw_data)
            return JobDefinition(**raw_data)
        return JobDefinition(**raw_data, identifier=job.identifier)

    def create_job(self, job: JobDefinition) -> JobDefinition | None:
        """Create a dbt Cloud Job using a JobDefinition"""

        logger.debug("Creating {job_name}. {job}", job_name=job.name, job=job)

        response = self._session.post(
            url=f"{self.base_url}/api/v2/accounts/{self.account_id}/jobs/",
            headers=self._headers,
            data=job.to_payload(use_desc_for_id=self._use_desc_for_id),
            verify=self._verify,
        )

        if response.status_code >= 400:
            logger.error(response.json())
            raise DBTCloudException(f"Error creating job {job.name}")
        else:
            logger.success("Job created successfully.")

        raw_data = response.json()["data"]
        if self._use_desc_for_id:
            raw_data = DBTCloud._pre_process_job_data(raw_data)
            created_job = JobDefinition(**raw_data)
        else:
            created_job = JobDefinition(**raw_data, identifier=job.identifier)

        if job.identifier and created_job.id is not None:
            self._created_job_ids[job.identifier] = created_job.id
        return created_job

    def set_self_deferring(self, job: JobDefinition, identifier: str) -> JobDefinition:
        """Point a self-deferring job's deferral at itself.

        Used right after creating a brand-new self-deferring job: its id didn't exist
        yet when the create payload was built, so `deferring_job_definition_id` was
        sent as null. Take the now-real id from the create response and patch it in.
        """
        job_id = self._created_job_ids.get(identifier)
        if job_id is None:
            # Most likely the preceding "create job" change failed, so there's
            # nothing in dbt Cloud to point at itself yet. Raise the same exception
            # type as the rest of this client so ChangeSet.apply() records this as
            # one failed change instead of an unhandled error that aborts the run.
            raise DBTCloudException(
                f"Could not set up self-deferring for job '{identifier}': "
                "the job was not found in dbt Cloud (did its creation fail?)"
            )
        job.id = job_id
        logger.info("Setting '{job_name}' to compare against itself (This Job)", job_name=job.name)
        return self.update_job(job)

    def delete_job(self, job: JobDefinition) -> None:
        """Delete a dbt Cloud job."""

        logger.debug("Deleting {job_name}. {job}", job_name=job.name, job=job)

        response = self._session.delete(
            url=f"{self.base_url}/api/v2/accounts/{self.account_id}/jobs/{job.id}/",
            headers=self._headers,
            verify=self._verify,
        )

        if response.status_code >= 400:
            logger.error(response.json())
            raise DBTCloudException(f"Error deleting job {job.name}")
        else:
            logger.success("Job deleted successfully.")

    def get_job(self, job_id: int) -> JobDefinition:
        """Generate a Job based on a dbt Cloud job."""

        self._check_for_creds()

        response = self._session.get(
            url=(f"{self.base_url}/api/v2/accounts/{self.account_id}/jobs/{job_id}/"),
            headers=self._headers,
            verify=self._verify,
        )
        if response.status_code > 200:
            logger.error(f"Issue getting the job {job_id}")
            raise DBTCloudException(f"Error getting the job {job_id}")
        raw_data = response.json()["data"]
        if self._use_desc_for_id:
            raw_data = DBTCloud._pre_process_job_data(raw_data)
        return JobDefinition(**raw_data)

    def get_job_missing_fields(self, job_id: int) -> JobMissingFields | None:
        """Generate a Job based on a dbt Cloud job."""

        self._check_for_creds()

        response = self._session.get(
            url=(f"{self.base_url}/api/v2/accounts/{self.account_id}/jobs/{job_id}/"),
            headers=self._headers,
            verify=self._verify,
        )
        if response.status_code > 200:
            logger.error(f"Issue getting the job {job_id}")
            raise DBTCloudException(f"Error getting the job {job_id}")
        return JobMissingFields(**response.json()["data"])

    def get_jobs(
        self,
        project_ids: list[int] | None = None,
        environment_ids: list[int] | None = None,
    ) -> list[JobDefinition]:
        """Return a list of Jobs for all the dbt Cloud jobs in an environment."""

        self._check_for_creds()
        project_ids = project_ids or []
        environment_ids = environment_ids or []

        jobs: list[dict] = []
        if len(environment_ids) > 1:
            for env_id in environment_ids:
                jobs.extend(self._fetch_jobs(project_ids, env_id))
        elif len(environment_ids) == 1:
            jobs = self._fetch_jobs(project_ids, environment_ids[0])
        else:
            jobs = self._fetch_jobs(project_ids, None)

        if self._use_desc_for_id:
            jobs = [DBTCloud._pre_process_job_data(job) for job in jobs]

        return self._build_job_definitions(jobs)

    @staticmethod
    def _build_job_definitions(raw_jobs: list[dict]) -> list[JobDefinition]:
        """Turn the jobs returned by the API into JobDefinitions.

        A job that fails validation is skipped with a warning, unless it has an
        [[identifier]] (meaning dbt-jobs-as-code manages it): those raise, listing all of them.
        """
        valid_jobs: list[JobDefinition] = []
        invalid_managed_jobs: list[str] = []
        for raw_job in raw_jobs:
            try:
                valid_jobs.append(JobDefinition(**raw_job))
            except ValueError as e:
                summary = DBTCloud._describe_invalid_job(raw_job, e)
                if DBTCloud._is_managed(raw_job):
                    invalid_managed_jobs.append(summary)
                else:
                    logger.warning(
                        f"Skipping a job that is not managed by dbt-jobs-as-code: {summary}"
                    )

        if invalid_managed_jobs:
            raise DBTCloudException(
                "Some jobs managed by dbt-jobs-as-code are invalid in dbt Cloud:\n"
                + "\n".join(invalid_managed_jobs)
            )
        return valid_jobs

    @staticmethod
    def _is_managed(raw_job: dict) -> bool:
        """True if the job name has an [[identifier]] tag, which dbt-jobs-as-code adds to the jobs it manages.

        A tag that can't be parsed, like [[a:b:c]], still counts: the job was tagged by the tool.
        """
        try:
            return (
                JobDefinition._extract_identifier_from_name(raw_job.get("name") or "").identifier
                is not None
            )
        except ValueError:
            return True

    @staticmethod
    def _describe_invalid_job(raw_job: dict, error: ValueError) -> str:
        reasons = (
            "; ".join(e["msg"] for e in error.errors())
            if isinstance(error, ValidationError)
            else str(error)
        )
        return (
            f"job {raw_job.get('id')} '{raw_job.get('name')}' "
            f"(project {raw_job.get('project_id')}, environment {raw_job.get('environment_id')}): {reasons}"
        )

    def _fetch_jobs(self, project_ids: list[int], environment_id: int | None) -> list[dict]:
        offset = 0
        jobs: list[dict] = []

        while True:
            parameters = self._build_parameters(project_ids, environment_id, offset)
            job_data = self._make_request(parameters)

            if not job_data:
                return []

            jobs.extend(job_data["data"])

            if (
                job_data["extra"]["filters"]["limit"] + job_data["extra"]["filters"]["offset"]
                >= job_data["extra"]["pagination"]["total_count"]
            ):
                break

            offset += job_data["extra"]["filters"]["limit"]

        return jobs

    def _build_parameters(
        self, project_ids: list[int], environment_id: int | None, offset
    ) -> dict[str, Any]:
        parameters = {"offset": offset}

        if len(project_ids) == 1:
            parameters["project_id"] = project_ids[0]
        elif len(project_ids) > 1:
            project_id_str = [str(i) for i in project_ids]
            parameters["project_id__in"] = f"[{','.join(project_id_str)}]"

        if environment_id is not None:
            parameters["environment_id"] = environment_id

        logger.debug(f"Request parameters {parameters}")
        return parameters

    def _make_request(self, parameters: dict[str, Any]):
        response = self._session.get(
            url=f"{self.base_url}/api/v2/accounts/{self.account_id}/jobs/",
            params=parameters,
            headers=self._headers,
            verify=self._verify,
        )

        if response.status_code >= 400:
            error_data = response.json()
            logger.error(error_data)

            if response.status_code == 401:
                raise DBTCloudException(
                    "401 Unauthorized -- Check your API key and dbt Cloud parameters"
                )

            raise DBTCloudException(f"Error fetching jobs (HTTP {response.status_code})")

        return response.json()

    def get_env_vars(
        self, project_id: int, job_id: int
    ) -> dict[str, CustomEnvironmentVariablePayload]:
        """Get the existing env vars job overwrite in dbt Cloud."""

        if job_id in self._environment_variable_cache:
            return self._environment_variable_cache[job_id]

        self._check_for_creds()

        response = self._session.get(
            url=(
                f"{self.base_url}/api/v3/accounts/{self.account_id}/projects/{project_id}/environment-variables/job/?job_definition_id={job_id}"
            ),
            headers=self._headers,
            verify=self._verify,
        )

        variables = {
            name: CustomEnvironmentVariablePayload(
                id=variable_data.get("job", {}).get("id"),
                name=name,
                value=variable_data.get("job", {}).get("value"),
                job_definition_id=job_id,
                project_id=project_id,
                account_id=self.account_id,
            )
            for name, variable_data in response.json()["data"].items()
        }
        self._environment_variable_cache[job_id] = variables

        return variables

    def create_env_var(
        self, env_var: CustomEnvironmentVariablePayload
    ) -> CustomEnvironmentVariablePayload:
        """Create a new Custom Environment Variable in dbt Cloud."""

        response = self._session.post(
            f"{self.base_url}/api/v3/accounts/{self.account_id}/projects/{env_var.project_id}/environment-variables/",
            headers=self._headers,
            data=env_var.model_dump_json(),
            verify=self._verify,
        )
        logger.debug(response.json())

        if response.status_code >= 400:
            logger.error(response.json())
            raise DBTCloudException(f"Error creating the env var {env_var.name}")

        # If the new environment variables has a job_definition_id, then clear the EnvVar cache.
        self._clear_env_var_cache(job_definition_id=env_var.job_definition_id)

        return response.json()["data"]

    def update_env_var(
        self,
        custom_env_var: CustomEnvironmentVariable,
        project_id: int,
        job_id: int | None,
        env_var_id: int | None,
        yml_job_identifier: str | None = None,
    ) -> CustomEnvironmentVariablePayload | None:
        """Update env vars job overwrite in dbt Cloud."""

        self._check_for_creds()

        # handle the case where the job was not created when we queued the function call
        if yml_job_identifier and not job_id:
            job_id = self._created_job_ids.get(yml_job_identifier)
            if job_id is None:
                raise DBTCloudException(
                    f"Could not create the env var {custom_env_var.name} for job "
                    f"'{yml_job_identifier}': the job was not found in dbt Cloud "
                    "(did its creation fail?)"
                )
            custom_env_var.job_definition_id = job_id

        # the endpoint is different for updating an overwrite vs creating one
        if env_var_id:
            url = f"{self.base_url}/api/v3/accounts/{self.account_id}/projects/{project_id}/environment-variables/{env_var_id}/"
        else:
            url = f"{self.base_url}/api/v3/accounts/{self.account_id}/projects/{project_id}/environment-variables/"

        payload = CustomEnvironmentVariablePayload(
            account_id=self.account_id,
            project_id=project_id,
            id=env_var_id,
            **custom_env_var.model_dump(),
        )

        response = self._session.post(
            url=url, headers=self._headers, data=payload.model_dump_json(), verify=self._verify
        )

        if response.status_code >= 400:
            logger.error(response.json())
            raise DBTCloudException(f"Error updating the env var {custom_env_var.name}")

        self._clear_env_var_cache(job_definition_id=payload.job_definition_id)

        logger.success(f"Updated the env_var {custom_env_var.name} for job {job_id}")
        return CustomEnvironmentVariablePayload(**(response.json()["data"]))

    def delete_env_var(self, project_id: int, env_var_id: int) -> None:
        """Delete env_var job overwrite in dbt Cloud."""

        logger.debug(f"Deleting env var id {env_var_id}")

        response = self._session.delete(
            url=f"{self.base_url}/api/v3/accounts/{self.account_id}/projects/{project_id}/environment-variables/{env_var_id}/",
            headers=self._headers,
            verify=self._verify,
        )

        if response.status_code >= 400:
            logger.error(response.json())
            raise DBTCloudException(f"Error deleting the env var {env_var_id}")

        logger.success("Env Var Job Overwrite deleted successfully.")

    def _fetch_environment(self, url) -> list[dict]:
        response = self._session.get(
            url=url,
            headers=self._headers,
            verify=self._verify,
        )

        if response.status_code >= 400:
            logger.error(response.json())
            logger.error(f"Does the Account ID {self.account_id} exist?")
            return []

        return response.json()["data"]

    def get_environments(self, project_ids: list[int]) -> list[dict]:
        """Return a list of Environments for all the dbt Cloud jobs in an account"""

        self._check_for_creds()

        all_envs = []
        for project_id in project_ids:
            url = (
                f"{self.base_url}/api/v3/accounts/"
                f"{self.account_id}/environments/?project_id={project_id}"
            )
            all_envs.extend(self._fetch_environment(url))
        return all_envs
