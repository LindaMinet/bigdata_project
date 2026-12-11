# Orchestration with Apache Hop

`commute_pipeline.hwf` runs the whole pipeline in order: check of the project folder, `00_extract`, `01_upload_raw`, `02_silver`, `03_gold`, `04_verify_duckdb`. Each step is a Shell action run from the project folder. A failing step (non-zero exit code) follows its red hop to an *Abort* action that names the step and its likely cause, and the workflow stops there with exit code 1.

Parameters (nothing is hard-coded):

| Parameter | Default | Meaning |
|---|---|---|
| `PROJECT_DIR` | `${PROJECT_HOME}/../..` | Root of the repository (contains `src/` and `.venv/`) |
| `BUCKET` | empty (default of `src/01_upload_raw.sh`) | S3 bucket for the raw upload |

Secrets are never stored in the workflow: `POLARIS_CREDENTIAL` and the S3 keys are read from the environment of the shell that starts Hop.

## Import

This folder is a Hop project (`project-config.json`, run configuration `local` in `metadata/`). With the Hop client (2.20, Java 21) installed in `~/hop`, from the repository root:

```bash
~/hop/hop-conf.sh --project-create --project bigdata_project --project-home "$PWD/src/hop"
```

In Hop GUI or Hop Web, the same project can be opened with *Add project* and the file `src/hop/commute_pipeline.hwf`.

## Run

```bash
export POLARIS_CREDENTIAL=...   # client_id:client_secret, read from the secret trino-polaris-oauth
HOP_OPTIONS=-Xmx512m ~/hop/hop-run.sh -j bigdata_project -r local \
  -f "$PWD/src/hop/commute_pipeline.hwf" -p PROJECT_DIR="$PWD"
```

`HOP_OPTIONS=-Xmx512m` keeps Hop's memory low on the 2 GiB pod, which Spark also needs. Add `-p BUCKET=<bucket>` to upload to another bucket.
