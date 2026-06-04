# Structural Changes Proposal

> **Role:** Authored as an experienced AI/ML Architect after auditing the existing
> repository and cross-checking against current (2026) best practices for ML
> forecasting projects targeting AWS.
>
> **Scope of this document (Step 1):** scaffolding and dependency management
> recommendations only. Each recommendation states *what* to change, *why*, and
> the *priority*. No code is changed in this step — this is the plan that
> subsequent steps will execute against.

---

## 1. Executive summary

The project has a solid conceptual foundation: a clean `src/` layout, a packaged
module (`bixi-availability-prediction`), a real GBFS ingestion pipeline with
tests, a sensible AWS target architecture, and a baseline-first modelling
philosophy. The gaps that most threaten reproducibility and a smooth AWS
deployment are concentrated in **dependency management**, **repository hygiene
(data/artifacts in git)**, and **a not-yet-complete package layout** (empty
model module, missing serving layer, Docker entrypoint pointing at a
non-existent module).

The highest-leverage fixes, in order:

1. **Rebuild dependency management** around `pyproject.toml` + a committed lock
   file, with separated dependency groups (core / dev / notebooks / serving).
   The current `requirements.txt` contains *conflicting duplicate pins* and is
   effectively unusable for a reproducible build.
2. **Get data, virtualenvs, and artifacts out of git** and into S3 / DVC.
3. **Complete the package skeleton** (models, serving, pipelines) and fix the
   Docker entrypoint so the container actually runs.
4. **Add CI, linting, and a single source of configuration.**
5. **Introduce lightweight experiment/model tracking and IaC** before the AWS
   rollout matures.

---

## 2. What exists today (audit)

| Area | Current state | Assessment |
|---|---|---|
| Package layout | `src/bixi_availability_prediction/{config,data,models}` + `utils.py` | Good `src/` choice; layering incomplete |
| Data ingestion | `data/etl.py` (rides scraper) + `data/ingest_station_status.py` (GBFS, env-aware S3/local) | Real, tested, well-structured |
| Modelling | `models/baseline.py` is **empty** | Not started |
| Serving | No FastAPI app despite architecture calling for one | Missing |
| Tests | Good unit coverage for ingestion + utils; `tests/{integration,data_validation}` empty | Strong start |
| Packaging | `pyproject.toml` declares **no dependencies** | Incomplete |
| Dependencies | `requirements.txt` (235 lines, full env freeze) + `requirements-prod.txt` (hand-curated) | **Broken** (see §3) |
| Container | `Dockerfile` `CMD` references `data.ingest_station_status` module that isn't the runnable entrypoint module path used elsewhere | Will fail to run as written |
| Repo hygiene | `.venv/`, `src/data/*.parquet`, archive CSVs, `.coverage` present/tracked | Bloats repo, hurts reproducibility |
| Config/secrets | `.env` with AWS keys; constants split across `config/constants.py` and env vars | Needs consolidation + secret strategy |
| CI/CD | None in repo (GitHub Actions only described in README) | Missing |

---

## 3. Dependency management (highest priority)

### 3.1 The problem

`requirements.txt` is a frozen dump of an entire environment, **with duplicate
and mutually contradictory pins**. Examples found in the current file:

- `numpy==1.26.4` *and* `numpy==2.2.6`
- `pandas==2.2.1` *and* `pandas==2.3.3`
- `pytest==8.1.1` *and* `pytest==9.0.2`
- duplicate entries for `Babel`, `click`, `colorama`, `tomli`, `urllib3`, etc.
- unrelated system/OS packages (`dbus-python`, `systemd-python`,
  `ubuntu-advantage-tools`, `python-apt`, `command-not-found`) that will not
  install in a clean container and signal the file was generated from a system
  Python, not a project venv.

It also mixes loose ranges (`pandas>=0.17.1`) at the top with hard pins at the
bottom, and bundles notebook tooling (jupyter, nbdime), dev tooling (black,
coverage), and runtime deps together. Meanwhile `pyproject.toml` declares **zero
dependencies**, so the package metadata is not the source of truth. A separate
`requirements-prod.txt` is hand-maintained, creating drift risk between what
tests run against and what ships in the image.

**Net effect:** the build is not reproducible, and a clean `pip install -r
requirements.txt` will fail or resolve nondeterministically.

### 3.2 Recommendation

Adopt **`pyproject.toml` as the single source of truth** for dependencies, with
a **committed lock file**, and split dependencies into groups.

**Tooling choice — `uv`** (recommended): in 2026 `uv` is the de-facto standard
for new Python projects — Rust-fast, resolves + locks deterministically
(`uv.lock`), drop-in compatible with `pyproject.toml` and pip workflows, and
trivial to use in Docker and CI. It also makes editable installs and dependency
groups first-class. Poetry or pip-tools (`pip-compile`) are acceptable
fallbacks; the non-negotiable part is *declared deps in `pyproject.toml` + a
committed lock file*, not the specific tool.

**Proposed dependency groups:**

```toml
[project]
dependencies = [
  "pandas>=2.2",
  "pyarrow>=15.0",
  "requests>=2.31",
  "beautifulsoup4>=4.12",
  "python-dotenv>=1.0",
  "boto3>=1.34",
  "scikit-learn>=1.4",
  "skforecast>=0.14",      # methodology in README relies on it; not yet a dep
]

[dependency-groups]            # PEP 735 / uv dependency groups (dev-only)
dev = ["pytest>=8", "pytest-cov>=4", "black", "ruff", "mypy"]
notebooks = ["jupyter", "matplotlib", "seaborn", "watermark", "ipykernel"]
serving = ["fastapi>=0.110", "uvicorn[standard]>=0.29"]
```

**Why grouped:** the production image should install only `dependencies`
(+ `serving` for the API container), keeping the image small and the attack
surface low; contributors get `dev`/`notebooks` locally. This also removes the
need to hand-maintain `requirements-prod.txt`.

### 3.3 Concrete actions

1. Delete the current `requirements.txt`; move real runtime deps into
   `pyproject.toml`'s `[project].dependencies`.
2. Add `skforecast` (the README's stated methodology depends on it but it is not
   currently declared anywhere).
3. Define `dev`, `notebooks`, and `serving` dependency groups.
4. Generate and **commit a lock file** (`uv.lock`) for reproducible builds.
5. In the `Dockerfile`, install from the lock file (e.g.
   `uv sync --frozen --no-dev`) so the image matches what was tested.
6. Keep a thin generated `requirements.txt` *only* if a non-uv consumer needs it
   (`uv export`), generated from the lock — never hand-edited.

---

## 4. Repository hygiene & data/artifact management (high priority)

### 4.1 Problems

- `.venv/` is present in the working tree — virtualenvs must never live in the
  repo.
- `src/data/` contains committed `*.parquet` snapshots and a large
  `archive/.../*.csv` tree, plus `ingest.log`. Notebooks also carry `.csv`
  datasets. This bloats clones and couples code history to data.
- `.coverage` was tracked (now being removed). Generated artifacts should never
  be committed.
- `CLAUDE.md` is currently in `.gitignore`, which hides the project's own
  instruction file from collaborators.

### 4.2 Recommendations

1. **Never commit data or artifacts.** Data already has an S3 home in the
   architecture; rely on it. For datasets that must be version-pinned to code
   (e.g. a training snapshot), introduce **DVC** with an S3 remote — it gives
   git-like versioning of large data while keeping only small pointer files in
   git, and is the standard pairing with AWS for reproducibility.
2. **Tighten `.gitignore`**: ensure `.venv/`, `src/data/`, `*.parquet`, `*.csv`,
   `*.log`, `.coverage`, `__pycache__/`, `*.egg-info/`, `.ipynb_checkpoints/`
   are all ignored; **un-ignore `CLAUDE.md`** so the plan travels with the repo.
3. **Strip notebook outputs** on commit (e.g. `nbstripout` pre-commit hook) to
   avoid noisy diffs and accidental data leakage.
4. Remove already-tracked artifacts from history if size becomes a problem
   (`git rm --cached`, optionally history rewrite later).

---

## 5. Package layout & scaffolding (high priority)

### 5.1 Problems

- `models/baseline.py` is empty; there is no model training/registry/inference
  code despite the methodology being described in the README.
- No serving package, although the architecture requires a FastAPI
  `GET /predict` + `GET /health`.
- The `Dockerfile` `CMD` runs
  `python -m bixi_availability_prediction.data.ingest_station_status`, but the
  ingestion's runnable entrypoint logic lives in `etl.py` / the
  `ingest_station_status.py` `__main__` — the image as written will not do the
  intended thing. There is no single dispatch entrypoint for the
  "one image, multiple jobs (ingest/train/serve)" pattern the README describes.
- `RAW_DATA_DIRECTORY = '/data'` (absolute root path) in `constants.py` is
  container-hostile and inconsistent with `LOCAL_DATA_DIR` in the ingestion
  module.

### 5.2 Proposed target layout

```
src/bixi_availability_prediction/
  config/        # settings + constants (single source, see §6)
  data/          # ingestion + ETL (exists)
  features/      # feature engineering for skforecast (lags, calendar, exog)
  models/        # baseline.py (fill in), train.py, predict.py, registry.py
  serving/       # app.py (FastAPI), schemas.py
  pipelines/     # orchestration: run_ingest / run_train / run_batch_predict
  cli.py         # single entrypoint dispatching subcommands (ingest|train|serve)
tests/
  unit/ data_validation/ integration/   # populate the empty ones
infra/           # IaC (see §8)
.github/workflows/  # CI (see §7)
```

### 5.3 Recommendations

1. Implement `models/baseline.py` first (the README's *t − 7 days* naive
   baseline via `skforecast`) and lock in an evaluation harness before adding
   tree-based models. Baseline-first is correct; make it real and measured.
2. Add a `serving/` FastAPI app (`/predict`, `/health`) — required by the App
   Runner component and currently absent.
3. Introduce a **single CLI dispatch entrypoint** (`cli.py` with
   `ingest|train|serve` subcommands) so one Docker image can fulfil all three
   roles via arguments, exactly as the README's deployment step 1 intends. Point
   the Docker `CMD`/`ENTRYPOINT` at this.
4. Add a `features/` module so feature engineering is reusable and identical
   between training and inference (prevents train/serve skew).
5. Populate `tests/data_validation/` (schema/range checks on ingested data, e.g.
   with `pandera` or the already-present `engarde`) and `tests/integration/`
   (end-to-end ingest → save round-trip).

---

## 6. Configuration & secrets (medium priority)

### 6.1 Problems

- Config is split between `config/constants.py` (URLs, column maps,
  `RAW_DATA_DIRECTORY`) and ad-hoc `os.environ.get(...)` reads scattered in
  `etl.py` / `ingest_station_status.py`.
- `.env` holds raw `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`. There are also
  overlapping/duplicated env names (`REGION` vs `AWS_DEFAULT_REGION`,
  `AWS_BUCKET_NAME` vs `BIXI_S3_BUCKET_*`).

### 6.2 Recommendations

1. Centralise configuration in a typed settings object
   (`pydantic-settings`/`BaseSettings`) under `config/`, reading from env with
   validation and sane defaults. This removes scattered `os.environ.get` calls
   and makes missing config fail fast.
2. Make all paths relative/configurable; replace the absolute
   `RAW_DATA_DIRECTORY = '/data'` with a project-relative default.
3. **Do not ship long-lived AWS keys.** On AWS, use **IAM task roles** (ECS
   Fargate task role, App Runner instance role) so `boto3` picks up credentials
   automatically — no keys in `.env` or the image. Keep `.env` for local dev
   only, and provide a committed `.env.example` documenting the variable names
   (no values). Deduplicate the region/bucket variables.

---

## 7. CI/CD, linting & quality gates (medium priority)

### 7.1 Problems

`black` is installed but there is no formatter/linter configuration, no
pre-commit, and no CI workflow in the repo (the README only describes one).

### 7.2 Recommendations

1. Add **`ruff`** (lint + import-sort, fast) and **`black`** (format) configured
   in `pyproject.toml`; optionally `mypy` for the typed surfaces.
2. Add a **`pre-commit`** config (ruff, black, nbstripout, end-of-file/trailing
   whitespace) so issues are caught before commit.
3. Add a **GitHub Actions CI** workflow: install via `uv sync --frozen`, run
   ruff/black checks, run `pytest --cov`, and (on merge to `main`) build + push
   the image to ECR and trigger redeploy — matching the README's described
   pipeline. Keep build and deploy as separate jobs/stages.

---

## 8. AWS readiness: IaC, tracking & registry (medium / forward-looking)

The target architecture (ECR, App Runner, ECS Fargate + EventBridge, S3) is
sound for a scale-to-zero forecasting service. To make it reproducible and
operable:

1. **Infrastructure as Code:** define the AWS resources with **Terraform** (or
   AWS CDK/SAM) under `infra/` rather than click-ops, so environments
   (dev/prod) are reproducible and reviewable. The existing
   `scripts/push_to_ecr.sh` is fine as a dev convenience but should not be the
   deployment mechanism.
2. **Experiment & model tracking:** introduce lightweight tracking now so model
   iterations are comparable and reproducible. **MLflow** (self-hosted or via
   SageMaker-managed MLflow) covers experiment tracking + a model registry with
   minimal overhead; for this project's scale, even a structured
   `models/` prefix in S3 with versioned metadata is an acceptable v1, but a
   real registry is preferred before tree-based models multiply.
3. **Model artifact contract:** standardise model artifacts (`.joblib` +
   a metadata JSON: training window, metrics, code git SHA, data/DVC hash) in
   `s3://.../models/` so the App Runner service can load a known-good, traceable
   model. Tie the artifact's recorded git SHA + data hash together for full
   reproducibility.
4. **Data validation in the pipeline:** run schema/freshness checks on each
   ingestion (pandera/engarde) and fail loudly — cheap insurance for a job that
   runs unattended every 15 minutes.

---

## 9. Prioritised roadmap

| # | Change | Priority | Why it's ranked here |
|---|---|---|---|
| 1 | Rebuild deps in `pyproject.toml` + commit lock file; group deps | **Critical** | Current `requirements.txt` is non-reproducible/broken |
| 2 | Remove data/venv/artifacts from git; tighten `.gitignore`; un-ignore `CLAUDE.md`; add DVC | **High** | Reproducibility + repo health; blocks clean Docker builds |
| 3 | Fix Docker entrypoint; add CLI dispatch; install from lock | **High** | Image currently won't run the intended job |
| 4 | Complete package skeleton (models/serving/features/pipelines); fill empty tests | **High** | Required for the forecasting + serving the project promises |
| 5 | Centralise config (pydantic-settings); move to IAM roles; `.env.example` | **Medium** | Security + maintainability before AWS rollout |
| 6 | Add ruff/black/pre-commit + GitHub Actions CI | **Medium** | Quality gate; matches described CI/CD |
| 7 | IaC (Terraform) + MLflow tracking/registry + artifact contract | **Medium** | Operability & reproducibility as modelling matures |

---

## 10. References

- [How I Set Up a Machine Learning Project with `uv` and `pyproject.toml` — Sarah Glasmacher](https://www.sarahglasmacher.com/how-i-set-up-a-machine-learning-project-with-uv-and-pyproject-toml/)
- [Adding a `src/` Folder to an Existing ML Project — Sarah Glasmacher](https://www.sarahglasmacher.com/adding-src-folder-to-ml-project-step-by-step-guide/)
- [Mastering Python Project Management with uv, Part 3 — MLOps (Thomas Bury)](https://bury-thomas.medium.com/mastering-python-project-management-with-uv-part-3-mlops-4906965f45a2)
- [Python Dependency Management in 2026 — Cuttlesoft](https://cuttlesoft.com/blog/2026/01/27/python-dependency-management-in-2026/)
- [Dependency Management best practices — Real Python](https://realpython.com/ref/best-practices/dependency-management/)
- [FastAPI for MLOps: Project Structure and API Best Practices — PyImageSearch](https://pyimagesearch.com/2026/04/13/fastapi-for-mlops-python-project-structure-and-api-best-practices/)
- [MLOps on AWS: A Practical Architecture & Best-Practices Guide (Medium)](https://medium.com/platform-engineer/mlops-on-aws-a-practical-architecture-best-practices-guide-ff1d003cd4a5)
- [Model Registry — Amazon SageMaker AI docs](https://docs.aws.amazon.com/sagemaker/latest/dg/model-registry.html)
- [Track ML experiments with DVC and Amazon SageMaker Experiments — AWS Blog](https://aws.amazon.com/blogs/machine-learning/track-your-ml-experiments-end-to-end-with-data-version-control-and-amazon-sagemaker-experiments/)
- [From Tracking to Deployment: Managing ML Experiments with MLflow — OSFY](https://www.opensourceforu.com/2026/03/from-tracking-to-deployment-managing-ml-experiments-with-mlflow/)
