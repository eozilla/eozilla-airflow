## Changes in version 0.5.0 (in development)

- Moved the Airflow code out of Eozilla's `appligator` and `wraptile` packages
  into the new `eozilla-airflow` package.
  ([eozilla #274](https://github.com/eozilla/eozilla/issues/274),
  [eozilla #203](https://github.com/eozilla/eozilla/issues/203))
  - Wraptile service `airflow`, formerly `wraptile.services.airflow:service`.
  - Appligator generators `airflow-dag` and `airflow-image`, which replace the
    `airflow` generator and its `--skip-build` option.
  - Local Airflow workspace with demo DAGs in `demo/`.
- `airflow-dag` writes to `dags` in the working directory by default.
- `airflow-image` builds one image for the whole registry and installs
  packages given by `--local-package` and `--requirement`.
  It no longer looks for Eozilla packages in the working directory.
- Generated DAGs pass inputs to their steps as JSON. This fixes `False`, `None`,
  lists, and strings that contain quotes, line breaks, or numbers.
  Regenerate existing DAGs and rebuild their images together.
- The main task of a generated DAG runs only the main step. Before, it ran all
  steps of the workflow, which then ran again in their own tasks.
- Generated Dockerfiles now place `run_step.py` in `/app`, where generated DAGs
  expect it, instead of in `workdir`.
- The results of jobs that run generated DAGs are keyed by output name and no
  longer nested in an additional `return_value`.

