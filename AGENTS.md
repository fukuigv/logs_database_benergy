# AGENTS.md

Tiny, early-stage telemetry ETL: converts a Benergy Racing CSV log to ASAM MDF4 and uploads the raw file to a MinIO `bronze` bucket, then decodes it to Parquet in `silver` and cleans it in `gold`. Managed with **uv** (`pyproject.toml` + `uv.lock`, Python 3.12 via `.python-version`; Airflow 3.4 excludes 3.15). No tests, lint, CI, or git repo.

## Environment (uv)

- `uv sync` — create/refresh `.venv` from `uv.lock` (Python 3.12 per `.python-version`). This is the only supported setup path; do not `pip install` into `.venv`.
- `uv add <pkg>` — add a dependency (updates `pyproject.toml` + `uv.lock`).
- `uv run python <script>.py` — run with the locked environment.
- `uv run airflow <cmd>` — Airflow CLI from that venv (`airflow` is not global).
- `.env` (gitignored, mode 600) holds local `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD`/`MINIO_ENDPOINT`; Docker Compose loads it automatically, but `uv run` does **not**: use `uv run --env-file .env python <script>.py` or export the vars.
- `.gitignore` excludes `.env`, `.venv/`, `.airflow/`, caches, logs; `data/` stays tracked. `.dockerignore` excludes `.env`, `.venv`, `.airflow` from image builds.

## Run from the repo root

All paths are cwd-relative (`data/...`). Running from elsewhere fails.

- `uv run python ingest_to_bronze.py` — uploads raw `data/autoX_fsae_v2.mf4` to `bronze` (verified; idempotent).
- `uv run python bronze_to_silver.py` — decodes the bronze `.mf4` and writes `autoX_fsae_v2.parquet` to `silver`.
- `uv run python silver_to_gold.py` — cleans the silver Parquet and writes `autoX_fsae_v2_clean.parquet` to `gold`.
- `uv run python minio_setup.py` — provisions buckets; requires a live MinIO server, see below.
- `uv run python main.py` — **not a working command right now**: user WIP decode experiment calling `mdf.signals` / `mdf.timestamps`, which asammdf does not expose → `AttributeError`. The CSV→MF4 conversion code is no longer in `main.py`.
- `make up` — build images and start the whole stack (MinIO + Airflow) with Docker Compose.
- `make help` — list compose wrappers: `build`, `up`, `down`, `stop`, `restart`, `ps`, `logs`, `shell`, `trigger`, `dag-test`, `clean`.

## Docker Compose (`compose.yaml`, `Makefile`)

- `make up` builds `benergy/minio:local` (from `Dockerfile`) + `benergy/airflow:local` (from `Dockerfile.airflow`, base `apache/airflow:3.4.0-python3.12`), starts `benergy-minio-1` (:9000/:9001) and `benergy-airflow-1` (:8080, `airflow standalone`), and creates the `benergy_minio_data` volume.
- Compose reaches rootless podman via its Docker-compatible socket: the Makefile exports `DOCKER_HOST=unix:///run/user/$(id -u)/podman/podman.sock` and starts `podman.socket`. A bare `docker compose` without that socket fails.
- Inside compose `MINIO_ENDPOINT=minio:9000`; scripts default to `localhost:9000` on the host. Endpoint is the only difference — same scripts in both.
- Airflow metadata is ephemeral (no volume): run history is lost when the container is recreated. DAGs/scripts are **baked into the image**, so rerun `make up` (builds) after editing them.
- Host-level MinIO/Airflow must be stopped first; ports 9000/9001/8080 conflict.
- `make clean` = `docker compose down -v` → **deletes** the `benergy_minio_data` volume (all buckets).
- In the Airflow image, pip must run as the `airflow` user; the base image aborts root pip installs. `Dockerfile.airflow` switches user before installing. Root is used only for the `/app` copies and the `/opt/airflow/dags -> /app/dags` symlink.

## Airflow (`dags/benergy_pipeline.py`)

```bash
export AIRFLOW_HOME="$PWD/.airflow"

uv sync
uv run airflow db migrate                                  # once
uv run airflow dags test benergy_telemetry_pipeline 2026-12-08   # synchronous full run
uv run airflow dags trigger benergy_telemetry_pipeline     # queue run for scheduler
uv run airflow standalone                                  # scheduler + API on :8080
```

- `uv run` puts `.venv/bin` on `PATH`, so `airflow standalone` can spawn its own `airflow` subprocesses; before uv, a bare `airflow` call failed with `FileNotFoundError`.

- DAG: `benergy_telemetry_pipeline`, three BashOperators `ingest_to_bronze >> bronze_to_silver >> silver_to_gold`, `schedule=None` (manual trigger), `max_active_runs=1`, 1 retry.
- Tasks run `cd <repo> && <Airflow interpreter> <script>.py` via `sys.executable`; MinIO must be reachable via `MINIO_ENDPOINT` (:9000 by default).
- Airflow 3 discovers DAGs through the `dags-folder` bundle (`[dag_processor] dag_bundle_config_list`), whose path is `$AIRFLOW_HOME/dags`. `.airflow/dags` is a symlink to `../dags`; setting `AIRFLOW__CORE__DAGS_FOLDER` alone does **not** make the DAG visible. `airflow dags test -f <file>` bypasses discovery.
- `airflow dags test` exits 0 but prints a `sqlalchemy.exc.MissingGreenlet` traceback during sqlite/aiosqlite teardown — ignore it.
- UI login: `admin`, password written to `.airflow/simple_auth_manager_passwords.json.generated` (also printed in `.airflow/standalone.log`). `airflow standalone` also loads bundled example DAGs.
- `.venv/` and `.airflow/` are generated (Airflow 3.4, sqlite DB, logs). Never edit or grep them.

## Pipeline quirks

- `ingest_to_bronze.py` uploads the raw `.mf4` byte-for-byte; it does not decode or transform. Missing source file → `FileNotFoundError`.
- `bronze_to_silver.py` reads the object from MinIO (no local file), decodes with `time_from_zero=False`, stores `time_s` as the Parquet index, and keeps units as JSON under schema metadata key `b"units"`.
- **Parquet metadata gotcha:** when adding `b"units"`, merge into `table.schema.metadata`; `replace_schema_metadata` with only the new key wipes pandas' `b"pandas"` entry and `pd.read_parquet` loses the `time_s` index.
- `silver_to_gold.py` cleaning is conservative: sort by time, drop duplicate timestamps, drop any-NaN rows, cast to float64. No threshold clipping. Units metadata is passed through.
- `main.py` has module-level side effects and no `__main__` guard: importing it executes the WIP decode snippet.
- Decoding: `MDF.to_dataframe(time_from_zero=False)` keeps the original 21.35615 s start; default `time_from_zero=True` re-bases the index to 0. Drops units (read via `mdf.get(name).unit`). `mdf.signals` / `mdf.timestamps` do not exist — use `to_dataframe()` or `iter_channels()`.
- Parquet needs `pyarrow` (installed in user site here). Without it `to_parquet`/`read_parquet` fail with `ModuleNotFoundError`.
- Input CSV (`data/autoX_fsae_v2.csv`) is `;`-separated with **decimal commas** and CRLF (`sep=";", decimal=","`). `Date` is `DD/MM/YYYY` and unused; `time_s` starts at ~21 s, not 0 — timestamps are elapsed, not normalized.
- Column names are inconsistent: `accX_g` / `accY_g` lowercase but `AccZ_g` capital `A`. Match CSV headers exactly when adding channels.
- Output is MDF **4.10** with one signal per channel; `asammdf` adds a `time` master channel. Units are embedded per signal in the `.mf4`.
- `data/test-file.txt` is the MinIO upload fixture; `data/autoX_fsae_v2.mf4` is generated output.

## MinIO caveats (`minio_setup.py`, `Dockerfile`)

- Client endpoint comes from `MINIO_ENDPOINT` (`localhost:9000` default, `minio:9000` in compose), `secure=False` (plain HTTP), creds from `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`, defaulting to `minioadmin`/`minioadmin`.
- MinIO OSS is archived: `minio/minio` images are gone from Docker Hub / quay / dl.min.io (410 Gone), so `Dockerfile` compiles the pinned source commit (Go 1.24) in a multi-stage build. First build downloads modules and takes minutes.
- **Rootless podman + bind mount fails**: container uid 1000 maps to a subuid, so `-v /host/dir:/data` gives "file access denied". Use a named volume (`-v minio-data:/data`), `:U`, or `--userns=keep-id`.
- Podman's default OCI format drops `HEALTHCHECK` (warning in build output); it works with `--format docker` or real Docker. Server health: `curl localhost:9000/minio/health/live`.
- Console is plain HTTP on 9001 (`http://localhost:9001`); the SDK only needs 9000.
- Uploads `data/test-file.txt` (resolved from the script file, so cwd-independent) to bucket `bronze` as `my-test-file.txt`; bucket created if missing. Run is idempotent.
- `BUCKETS = ("bronze", "silver", "gold")` — `minio_setup.py` provisions all medallion buckets and uploads only the test fixture to `bronze`. Real data flows `ingest_to_bronze.py` → `bronze_to_silver.py` → `silver_to_gold.py`.
- No Python `.env` loader: scripts only read process env. Compose loads `.env` for substitution; for host runs use `uv run --env-file .env ...` or export `MINIO_ENDPOINT`/`MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD`.
