#  Copyright (c) 2026 by the Eozilla team and contributors
#  Permissions are hereby granted under the terms of the Apache 2.0 License:
#  https://opensource.org/license/apache-2-0.

"""Conventions shared by generated DAGs, their images, and the Airflow service."""

from typing import Final

RUN_STEP_PATH: Final = "/app/run_step.py"
"""Path of the step runner in every image that runs generated DAGs."""

JOB_RESULTS_XCOM_KEY: Final = "job_results"
"""XCom key under which the final task pushes a mapping of output names to values."""
