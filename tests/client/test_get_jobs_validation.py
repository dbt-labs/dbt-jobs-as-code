from unittest.mock import MagicMock

import pytest
from loguru import logger

from dbt_jobs_as_code.client import DBTCloud, DBTCloudException
from dbt_jobs_as_code.schemas.job import JobDefinition


def _raw_job(job_id: int, name: str = "Job", description: str = "", cron: str = "0 0 * * *"):
    job = JobDefinition(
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
    )
    raw = job.model_dump(mode="json")
    raw["id"] = job_id
    raw["name"] = name
    raw["description"] = description
    raw["schedule"]["cron"] = cron
    return raw


def _client(raw_jobs: list[dict], use_desc_for_id: bool = False) -> DBTCloud:
    client = DBTCloud(account_id=300, api_key="test", use_desc_for_id=use_desc_for_id)
    client._fetch_jobs = MagicMock(return_value=raw_jobs)
    return client


@pytest.fixture
def warnings():
    messages: list[str] = []
    handler_id = logger.add(messages.append, level="WARNING", format="{message}")
    yield messages
    logger.remove(handler_id)


def test_get_jobs_skips_unmanaged_jobs_that_fail_validation_and_warns_for_each(warnings):
    client = _client(
        [
            _raw_job(1, name="Valid"),
            _raw_job(2, name="Created in the UI", cron=""),
            _raw_job(3, name="Also created in the UI", cron=""),
        ]
    )

    jobs = client.get_jobs()

    assert [job.id for job in jobs] == [1]
    assert len(warnings) == 2
    assert "Created in the UI" in warnings[0] and "2" in warnings[0]
    assert "Also created in the UI" in warnings[1] and "3" in warnings[1]


def test_get_jobs_skips_unmanaged_jobs_that_fail_validation_in_description_mode(warnings):
    client = _client(
        [
            _raw_job(1, name="Valid", description="Managed [[valid-job]]"),
            _raw_job(2, name="Created in the UI", cron=""),
        ],
        use_desc_for_id=True,
    )

    jobs = client.get_jobs()

    assert [job.id for job in jobs] == [1]
    assert len(warnings) == 1


def test_get_jobs_raises_for_managed_jobs_that_fail_validation_and_lists_all_of_them():
    client = _client(
        [
            _raw_job(1, name="Valid"),
            _raw_job(2, name="Managed one [[job-a]]", cron=""),
            _raw_job(3, name="Managed two [[job-b]]", cron=""),
        ]
    )

    with pytest.raises(DBTCloudException) as exc_info:
        client.get_jobs()

    message = str(exc_info.value)
    assert "job-a" in message and "job-b" in message


def test_get_jobs_raises_for_managed_jobs_that_fail_validation_in_description_mode():
    client = _client(
        [_raw_job(2, name="Managed", description="Managed [[job-a]]", cron="")],
        use_desc_for_id=True,
    )

    with pytest.raises(DBTCloudException, match="job-a"):
        client.get_jobs()


def test_get_jobs_treats_a_malformed_identifier_as_managed_instead_of_crashing():
    client = _client([_raw_job(2, name="Odd [[a:b:c]]", cron="")])

    with pytest.raises(DBTCloudException):
        client.get_jobs()
