import json
from unittest.mock import MagicMock

import pytest

from dbt_jobs_as_code.client import DBTCloud, DBTCloudException
from dbt_jobs_as_code.schemas.custom_environment_variable import CustomEnvironmentVariable
from dbt_jobs_as_code.schemas.job import JobDefinition


def _make_job(**overrides) -> JobDefinition:
    defaults = dict(
        name="Job",
        project_id=100,
        environment_id=200,
        account_id=300,
        settings={},
        run_generate_sources=False,
        execute_steps=[],
        generate_docs=False,
        schedule={"cron": "0 0 * * *"},
        triggers={},
        identifier="my-job",
    )
    return JobDefinition(**{**defaults, **overrides})


def _created_response(job: JobDefinition, job_id: int) -> MagicMock:
    raw = json.loads(job.to_payload())
    raw["id"] = job_id
    raw["state"] = 1
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = {"data": raw}
    return response


def _env_var_response() -> MagicMock:
    response = MagicMock()
    response.status_code = 200
    response.json.return_value = {
        "data": {
            "id": 1,
            "account_id": 300,
            "project_id": 100,
            "name": "DBT_FOO",
            "type": "job",
            "value": "bar",
            "display_value": "bar",
            "job_definition_id": 555,
        }
    }
    return response


def _env_var() -> CustomEnvironmentVariable:
    return CustomEnvironmentVariable(name="DBT_FOO", type="job", value="bar")


def test_create_job_remembers_the_id_of_the_created_job():
    client = DBTCloud(account_id=300, api_key="test")
    job = _make_job()
    client._session.post = MagicMock(return_value=_created_response(job, 555))

    client.create_job(job)

    assert client._created_job_ids == {"my-job": 555}


def test_create_job_does_not_remember_jobs_without_identifier():
    client = DBTCloud(account_id=300, api_key="test")
    job = _make_job(identifier=None)
    client._session.post = MagicMock(return_value=_created_response(job, 555))

    client.create_job(job)

    assert client._created_job_ids == {}


def test_update_env_var_for_a_job_created_in_this_run_does_not_list_jobs():
    client = DBTCloud(account_id=300, api_key="test")
    client._created_job_ids["my-job"] = 555
    client.get_jobs = MagicMock()
    client._session.post = MagicMock(return_value=_env_var_response())

    result = client.update_env_var(
        custom_env_var=_env_var(),
        project_id=100,
        job_id=None,
        env_var_id=None,
        yml_job_identifier="my-job",
    )

    client.get_jobs.assert_not_called()
    sent = json.loads(client._session.post.call_args.kwargs["data"])
    assert sent["job_definition_id"] == 555
    assert result is not None


def test_update_env_var_raises_dbt_cloud_exception_when_the_job_was_never_created():
    client = DBTCloud(account_id=300, api_key="test")
    client.get_jobs = MagicMock()
    client._session.post = MagicMock()

    with pytest.raises(DBTCloudException):
        client.update_env_var(
            custom_env_var=_env_var(),
            project_id=100,
            job_id=None,
            env_var_id=None,
            yml_job_identifier="my-job",
        )

    client.get_jobs.assert_not_called()
    client._session.post.assert_not_called()
