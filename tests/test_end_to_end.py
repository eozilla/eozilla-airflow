#  Copyright (c) 2026 by the Eozilla team and contributors
#  Permissions are hereby granted under the terms of the Apache 2.0 License:
#  https://opensource.org/license/apache-2-0.

"""Run generated DAGs from the job inputs to the job results.

Airflow and Kubernetes are replaced by minimal stand-ins. The generated code, its
Jinja templates, the step runner, and the Airflow service are the real ones.
"""

import asyncio
import json
import sys
from types import ModuleType, SimpleNamespace
from typing import Any, Optional
from unittest.mock import patch

import pytest
from airflow_client.client import ApiException
from jinja2 import Environment, StrictUndefined
from pydantic import BaseModel, Field

from eozilla_airflow.constants import RUN_STEP_PATH
from eozilla_airflow.generators import run_step
from eozilla_airflow.generators.gen_dockerfile import generate
from eozilla_airflow.generators.gen_workflow_dag import gen_workflow_dag
from eozilla_airflow.service import AirflowService
from procodile import ProcessRegistry
from procodile.workflow import FINAL_STEP_ID, FromMain

registry = ProcessRegistry()


class Scene(BaseModel):
    name: str
    factor: float | None = None


@registry.main(id="echo")
def echo(
    flag: bool,
    count: Optional[int],
    names: list[str],
    text: str,
    scene: Scene,
) -> dict:
    assert isinstance(scene, Scene)
    return {
        "flag": flag,
        "count": count,
        "names": names,
        "text": text,
        "scene": scene.model_dump(),
    }


@registry.main(id="split", outputs={"head": Field(), "tail": Field()})
def split(items: list[str]) -> tuple[str, list[str]]:
    return items[0], items[1:]


@registry.main(id="chain", outputs={"text": Field()})
def chain(text: str) -> str:
    return text


@chain.step(id="wrap", inputs={"text": FromMain(output="text")})
def wrap(text: str) -> list[str]:
    return [text]


class FakeOperator:
    def __init__(self, *, task_id: str, **kwargs):
        self.task_id = task_id
        self.kwargs = kwargs
        self.upstream: list[FakeOperator] = []

    def __rshift__(self, other: "FakeOperator") -> "FakeOperator":
        other.upstream.append(self)
        return other


class FakeDAG:
    def __init__(self, **kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass


class FakeTaskInstance:
    def __init__(self, task_id: str, xcoms: dict[tuple[str, str], Any]):
        self.task_id = task_id
        self.xcoms = xcoms

    def xcom_pull(self, task_ids: str) -> Any:
        return self.xcoms[task_ids, "return_value"]

    def xcom_push(self, key: str, value: Any) -> None:
        self.xcoms[self.task_id, key] = json.loads(json.dumps(value))


def load_tasks(process_id: str) -> dict[str, FakeOperator]:
    dag_code = gen_workflow_dag(
        dag_id=process_id,
        registry=registry.get_workflow(process_id).registry,
        image="test:v1",
    )
    names = {
        "airflow": {"DAG": FakeDAG},
        "airflow.models.param": {"Param": dict},
        "airflow.providers.standard.operators.python": {"PythonOperator": FakeOperator},
        "airflow.providers.cncf.kubernetes.operators.pod": {
            "KubernetesPodOperator": FakeOperator
        },
    }
    modules = {}
    for name, attributes in names.items():
        parts = name.split(".")
        for i in range(1, len(parts) + 1):
            parent = ".".join(parts[:i])
            modules.setdefault(parent, ModuleType(parent))
        vars(modules[name]).update(attributes)
    namespace: dict[str, Any] = {}
    with patch.dict(sys.modules, modules):
        exec(compile(dag_code, f"{process_id}.py", "exec"), namespace)  # noqa: S102
    return namespace["tasks"]


def run_job(process_id: str, inputs: dict[str, Any], tmp_path, monkeypatch) -> Any:
    """Run all tasks of the generated DAG and get the results from the service."""
    monkeypatch.setenv("AIRFLOW_XCOM_DIR", str(tmp_path))
    xcoms: dict[tuple[str, str], Any] = {}
    done: set[str] = set()

    def run(task: FakeOperator) -> None:
        if task.task_id in done:
            return
        for upstream in task.upstream:
            run(upstream)
        ti = FakeTaskInstance(task.task_id, xcoms)
        if "python_callable" in task.kwargs:
            result = task.kwargs["python_callable"](ti=ti, **task.kwargs["op_kwargs"])
        else:
            assert task.kwargs["cmds"] == ["python", RUN_STEP_PATH]
            (template,) = task.kwargs["arguments"]
            environment = Environment(undefined=StrictUndefined)  # noqa: S701
            argument = environment.from_string(template).render(params=inputs, ti=ti)
            run_step.main(**json.loads(argument))
            result = json.loads((tmp_path / "return.json").read_text())
        ti.xcom_push("return_value", result)
        done.add(task.task_id)

    for task in load_tasks(process_id).values():
        run(task)

    def get_xcom_entry(*, task_id: str, xcom_key: str, **_kwargs):
        if (task_id, xcom_key) not in xcoms:
            raise ApiException(status=404, reason="Not Found")
        value = xcoms[task_id, xcom_key]
        return SimpleNamespace(actual_instance=SimpleNamespace(value=value))

    assert FINAL_STEP_ID in done
    api = SimpleNamespace(get_xcom_entry=get_xcom_entry)
    with patch.object(AirflowService, "airflow_xcom_api", api):
        results = asyncio.run(
            AirflowService(title="test").get_job_results(f"{process_id}:run_1")
        )
    return results.model_dump(mode="json")


@pytest.mark.parametrize(
    "changes",
    [
        {},
        {"flag": True, "count": 3},
        {"text": "123"},
        {"text": "null"},
        {"text": ""},
        {"text": """say "hi", it's <b>&amp;</b>"""},
        {"text": "C:\\new\nline\tä {{ params }}"},
        {"names": []},
        {"scene": {"name": "it's", "factor": 0.5}},
    ],
)
def test_inputs_reach_the_step_unchanged(changes, tmp_path, monkeypatch):
    inputs = {
        "flag": False,
        "count": None,
        "names": ["a", "b"],
        "text": "plain",
        "scene": {"name": "s", "factor": None},
        **changes,
    }
    results = run_job("echo", inputs, tmp_path, monkeypatch)
    assert results == {"return_value": inputs}


def test_named_outputs(tmp_path, monkeypatch):
    results = run_job("split", {"items": ["a", "b", "c"]}, tmp_path, monkeypatch)
    assert results == {"head": "a", "tail": ["b", "c"]}


def test_values_pass_between_steps_unchanged(tmp_path, monkeypatch):
    text = """7 "quoted"\nit's"""
    results = run_job("chain", {"text": text}, tmp_path, monkeypatch)
    assert results == {"return_value": [text]}


def test_dockerfile_provides_the_step_runner(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "pyproject.toml").write_text("")
    (tmp_path / "pixi.lock").write_text("")
    dockerfile = generate(output_dir=tmp_path / "image").read_text()
    assert f"COPY ./run_step.py {RUN_STEP_PATH}" in dockerfile
