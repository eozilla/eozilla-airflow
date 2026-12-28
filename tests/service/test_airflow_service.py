#  Copyright (c) 2025-2026 by the Eozilla team and contributors
#  Permissions are hereby granted under the terms of the Apache 2.0 License:
#  https://opensource.org/license/apache-2-0.

import unittest
import warnings
from unittest import IsolatedAsyncioTestCase, TestCase
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import fastapi
import requests
from airflow_client.client import ApiException, DAGRunResponse
from fastapi.testclient import TestClient

from eozilla_airflow.service import DEFAULT_AIRFLOW_BASE_URL, AirflowService, service
from gavicore.models.core import (
    Capabilities,
    ConformanceDeclaration,
    DataType,
    ProcessDescription,
    ProcessList,
)
from gavicore.util.testing import set_env
from wraptile.exceptions import ServiceException
from wraptile.main import app
from wraptile.provider import ServiceProvider, get_service
from wraptile.services.base import ServiceBase


class ParamToInputDescriptionTest(TestCase):
    def test_string_param(self):
        result = AirflowService._param_to_input_description(
            "scene_name",
            {
                "value": "scene",
                "description": "Scene id name.",
                "schema": {"type": "string", "title": "Scene Name"},
            },
        )
        self.assertIsNotNone(result)
        self.assertEqual(result.title, "Scene Name")
        self.assertEqual(result.description, "Scene id name.")
        self.assertEqual(result.schema_.type, DataType.string)
        self.assertEqual(result.schema_.default, "scene")
        self.assertEqual(result.minOccurs, 1)

    def test_number_param(self):
        result = AirflowService._param_to_input_description(
            "target_lat",
            {
                "value": 41.808,
                "description": "Target's center latitude.",
                "schema": {"type": "number", "title": "Target Lat"},
            },
        )
        self.assertIsNotNone(result)
        self.assertEqual(result.schema_.type, DataType.number)
        self.assertEqual(result.schema_.default, 41.808)
        self.assertEqual(result.minOccurs, 1)

    def test_integer_param(self):
        result = AirflowService._param_to_input_description(
            "spp",
            {
                "value": 8,
                "description": "Number of Monte Carlo samples.",
                "schema": {"type": "integer", "title": "Spp"},
            },
        )
        self.assertIsNotNone(result)
        self.assertEqual(result.schema_.type, DataType.integer)
        self.assertEqual(result.schema_.default, 8)

    def test_nullable_object_param(self):
        result = AirflowService._param_to_input_description(
            "config_output_dir_generation",
            {
                "value": {"value": "s3://output/gen_config", "cid": "s3ovh"},
                "description": "Generation configuration output directory.",
                "schema": {
                    "type": "object",
                    "nullable": True,
                    "properties": {
                        "value": {
                            "type": "string",
                            "title": "Value",
                            "description": "Full path URI",
                        },
                        "cid": {"title": "Cid", "description": "Credential ID"},
                    },
                    "required": ["value"],
                },
            },
        )
        self.assertIsNotNone(result)
        self.assertEqual(result.schema_.type, DataType.object)
        self.assertTrue(result.schema_.nullable)
        self.assertEqual(result.minOccurs, 0)
        self.assertIsNotNone(result.schema_.properties)
        self.assertIn("value", result.schema_.properties)
        self.assertIn("cid", result.schema_.properties)
        self.assertEqual(result.schema_.properties["value"].type, DataType.string)
        self.assertEqual(result.schema_.required, ["value"])
        self.assertEqual(
            result.schema_.default,
            {"value": "s3://output/gen_config", "cid": "s3ovh"},
        )

    def test_title_is_none_when_absent_from_schema(self):
        # When schema has no title, we leave it None so gavicore's _make_label
        # can produce a pretty label (e.g. "my_param" → "My Param").
        result = AirflowService._param_to_input_description(
            "my_param",
            {"value": 1, "description": "desc", "schema": {"type": "integer"}},
        )
        self.assertIsNotNone(result)
        self.assertIsNone(result.title)
        self.assertIsNone(result.schema_.title)

    def test_description_falls_back_to_schema_description(self):
        result = AirflowService._param_to_input_description(
            "my_param",
            {"value": 1, "schema": {"type": "integer", "description": "from schema"}},
        )
        self.assertIsNotNone(result)
        self.assertEqual(result.description, "from schema")

    def test_non_dict_param_returns_none(self):
        result = AirflowService._param_to_input_description("bad_param", "not a dict")
        self.assertIsNone(result)

    def test_missing_schema_key(self):
        result = AirflowService._param_to_input_description(
            "bare_param",
            {"value": 42},
        )
        self.assertIsNotNone(result)
        self.assertIsNone(result.schema_.type)
        self.assertEqual(result.schema_.default, 42)


class AirflowTokenProviderWiringTest(TestCase):
    """The service delegates bearer-token retrieval to a TokenProvider."""

    @patch.dict("os.environ", {}, clear=True)
    @patch("eozilla_airflow.service.airflow_service.create_token_provider")
    def test_provider_created_once_and_reused(self, mock_create):
        mock_create.return_value = MagicMock(
            **{"get_token.return_value": "tok"},
        )
        service = AirflowService(title="t")
        service.configure(airflow_password="pw")  # noqa: S106

        self.assertIs(service.airflow_client, service.airflow_client)
        # The provider is built lazily, once, and re-consulted for each client
        # access so an expired token gets refreshed.
        mock_create.assert_called_once()
        self.assertEqual(mock_create.call_args.args[0], DEFAULT_AIRFLOW_BASE_URL)
        self.assertEqual(mock_create.return_value.get_token.call_count, 2)


class JobResultsTest(IsolatedAsyncioTestCase):
    """The service reads job results from XComs of the final task."""

    async def get_results(self, xcoms: dict):
        def get_xcom_entry(*, xcom_key, **_kwargs):
            value = xcoms.get(xcom_key, ApiException(status=404, reason="Not Found"))
            if isinstance(value, ApiException):
                raise value
            return MagicMock(**{"actual_instance.value": value})

        api = MagicMock(**{"get_xcom_entry.side_effect": get_xcom_entry})
        with patch.object(AirflowService, "airflow_xcom_api", api):
            results = await AirflowService(title="t").get_job_results("dag:run_1")
        return results.model_dump(mode="json")

    async def test_named_outputs(self):
        outputs = {"a": 1, "b": "x"}
        results = await self.get_results(
            {"job_results": outputs, "return_value": outputs}
        )
        self.assertEqual(results, outputs)

    async def test_plain_return_value(self):
        for value in ([2, 3], {"threshold": 0.5}):
            with self.subTest(value=value):
                results = await self.get_results({"return_value": value})
                self.assertEqual(results, {"return_value": value})

    async def test_api_errors(self):
        for xcoms, status in (
            ({}, 404),
            ({"job_results": ApiException(status=403, reason="Forbidden")}, 403),
        ):
            with self.subTest(status=status):
                with self.assertRaises(ServiceException) as cm:
                    await self.get_results(xcoms)
                self.assertEqual(cm.exception.status_code, status)


class FakeAirflow:
    """Stand-in for the DAG and DAG run APIs with Airflow's page limits."""

    def __init__(self, runs: dict[str, list[str]]):
        self.dag_ids = sorted(runs)
        self.runs = [(dag_id, run_id) for dag_id in runs for run_id in runs[dag_id]]
        self.num_requests = 0

    def _get_page(self, items: list, limit: int | None, offset: int | None) -> list:
        self.num_requests += 1
        offset = offset or 0
        return items[offset : offset + min(limit or 50, 100)]

    def get_dags(self, *, limit=None, offset=None, **_kwargs):
        dags = [
            SimpleNamespace(dag_id=dag_id, dag_display_name=dag_id, description=None)
            for dag_id in self._get_page(self.dag_ids, limit, offset)
        ]
        return SimpleNamespace(dags=dags, total_entries=len(self.dag_ids))

    def get_dag_runs(self, dag_id, *, limit=None, offset=None, **_kwargs):
        runs = [run for run in self.runs if dag_id in ("~", run[0])]
        page = [self._new_run(*run) for run in self._get_page(runs, limit, offset)]
        return SimpleNamespace(dag_runs=page, total_entries=len(runs))

    def get_dag_run(self, dag_id, dag_run_id):
        if (dag_id, dag_run_id) not in self.runs:
            raise ApiException(status=404, reason="Not Found")
        return self._new_run(dag_id, dag_run_id)

    def patch_dag_run(self, dag_id, dag_run_id, _body):
        return self.get_dag_run(dag_id, dag_run_id)

    def trigger_dag_run(self, dag_id, body):
        self.runs.append((dag_id, body.dag_run_id))
        return self._new_run(dag_id, body.dag_run_id)

    def get_xcom_entry(self, *, dag_id, dag_run_id, **_kwargs):
        self.get_dag_run(dag_id, dag_run_id)
        value = {"run": [dag_id, dag_run_id]}
        return SimpleNamespace(actual_instance=SimpleNamespace(value=value))

    @staticmethod
    def _new_run(dag_id, dag_run_id):
        return DAGRunResponse.model_construct(
            dag_id=dag_id, dag_run_id=dag_run_id, state="success"
        )


class JobsAndProcessesTest(TestCase):
    """Test the service through Wraptile's HTTP API."""

    def start(self, runs: dict[str, list[str]]) -> tuple[FakeAirflow, TestClient]:
        airflow = FakeAirflow(runs)
        for name in ("airflow_dag_api", "airflow_dag_run_api", "airflow_xcom_api"):
            patcher = patch.object(AirflowService, name, airflow)
            patcher.start()
            self.addCleanup(patcher.stop)
        app.dependency_overrides[get_service] = lambda: AirflowService(title="t")
        self.addCleanup(app.dependency_overrides.pop, get_service, None)
        return airflow, TestClient(app)

    def test_every_listed_job_can_be_used(self):
        manual_run = "manual__2026-12-28T15:00:00.123456+00:00"
        runs = {"primes": [manual_run, "run_1"], "my__dag": [manual_run, "my__dag__1"]}
        _, client = self.start(runs)

        jobs = client.get("/jobs").json()["jobs"]

        self.assertEqual(len({job["jobID"] for job in jobs}), 4)
        for job in jobs:
            with self.subTest(job_id=job["jobID"]):
                url = f"/jobs/{job['jobID']}"
                dag_id, run_id = job["jobID"].split(":", 1)
                self.assertEqual(job["processID"], dag_id)
                self.assertEqual(client.get(url).json()["jobID"], job["jobID"])
                self.assertEqual(
                    client.get(f"{url}/results").json(), {"run": [dag_id, run_id]}
                )
                dismissed = client.delete(url).json()
                self.assertEqual(dismissed["jobID"], job["jobID"])
                self.assertEqual(dismissed["status"], "dismissed")

    def test_started_job_can_be_found(self):
        _, client = self.start({"my__dag": []})
        response = client.post("/processes/my__dag/execution", json={"inputs": {}})
        job_id = response.json()["jobID"]
        self.assertTrue(job_id.startswith("my__dag:"))
        self.assertEqual(client.get(f"/jobs/{job_id}").status_code, 200)

    def test_invalid_job_ids(self):
        _, client = self.start({"primes": ["run_1"]})
        for job_id in ("primes", "primes:", ":run_1", "primes:run_2"):
            with self.subTest(job_id=job_id):
                self.assertEqual(client.get(f"/jobs/{job_id}").status_code, 404)

    def test_lists_are_complete(self):
        for count, num_requests in ((0, 1), (1, 1), (100, 1), (101, 2), (250, 3)):
            with self.subTest(count=count):
                runs = {f"dag_{i:03}": ["run_1"] for i in range(count)}
                airflow, client = self.start(runs)

                processes = client.get("/processes").json()["processes"]
                self.assertEqual([p["id"] for p in processes], list(runs))
                self.assertEqual(airflow.num_requests, num_requests)

                jobs = client.get("/jobs").json()["jobs"]
                self.assertEqual([j["processID"] for j in jobs], list(runs))
                self.assertEqual(airflow.num_requests, 2 * num_requests)

    def test_listing_errors(self):
        airflow, client = self.start({})
        error = ApiException(status=403, reason="Forbidden")
        airflow.get_dags = airflow.get_dag_runs = MagicMock(side_effect=error)
        for path in ("/processes", "/jobs"):
            with self.subTest(path=path):
                self.assertEqual(client.get(path).status_code, 403)


class ServiceRegistrationTest(TestCase):
    def test_service_is_available_by_name(self):
        for reference in ("airflow", "eozilla_airflow.service:service"):
            with self.subTest(reference=reference):
                restore_env = set_env(EOZILLA_SERVICE=reference)
                self.addCleanup(restore_env)
                self.assertIs(ServiceBase.load(), service)


def is_airflow_running(url: str, timeout: float = 1.0) -> bool:
    try:
        response = requests.head(url, allow_redirects=True, timeout=timeout)
        return response.ok
    except requests.RequestException:
        return False


@unittest.skipUnless(
    is_airflow_running(DEFAULT_AIRFLOW_BASE_URL),
    reason=f"No Airflow server running on {DEFAULT_AIRFLOW_BASE_URL}",
)
class AirflowServiceTest(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.app = app
        self.restore_env = set_env(
            EOZILLA_SERVICE="airflow",
        )
        ServiceProvider._service = None
        self.service = get_service()
        self.assertIsInstance(self.service, AirflowService)
        self.service.configure()

    async def asyncTearDown(self):
        self.restore_env()
        # comment out to check generated DAGs
        # shutil.rmtree(EOZILLA_AIRFLOW_DAGS_FOLDER, ignore_errors=True)

    def get_request(self) -> fastapi.Request:
        return fastapi.Request({"type": "http", "app": self.app, "headers": {}})

    async def test_get_capabilities(self):
        caps = await self.service.get_capabilities(request=self.get_request())
        self.assertIsInstance(caps, Capabilities)

    async def test_get_conformance(self):
        conf = await self.service.get_conformance(request=self.get_request())
        self.assertIsInstance(conf, ConformanceDeclaration)

    async def test_get_processes(self):
        processes = await self.service.get_processes(request=self.get_request())
        self.assertIsInstance(processes, ProcessList)

    async def test_get_process(self):
        process_list = await self.service.get_processes(request=self.get_request())
        processes = process_list.processes
        if not processes:
            warnings.warn("Skipping test; no Airflow processes found")
            return

        process = await self.service.get_process(
            process_id=processes[0].id, request=self.get_request()
        )
        self.assertIsInstance(process, ProcessDescription)
