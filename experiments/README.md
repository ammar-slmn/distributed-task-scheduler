# Experiment Harness

Phase 8 uses this Python harness to run repeatable RQ1-RQ3 experiments against the real Docker Compose stack.

The harness starts a clean stack, submits tasks through the API, captures authoritative task outcomes from Postgres, collects aggregate Prometheus metrics, and writes dissertation-ready summaries.

## Setup

From the repository root:

```powershell
python -m venv experiments/.venv
.\experiments\.venv\Scripts\Activate.ps1
pip install -r experiments/requirements.txt
```

Run harness commands from the repository root so imports resolve consistently. IDEs should open the repository root, not the `experiments/` folder; `pyrightconfig.json` configures the repo root as the Python source path.

## Smoke Run

```powershell
python experiments/run_experiment.py --scenario experiments/scenarios/smoke_happy_path.yaml
```

Successful non-debug runs write a lean artifact set:

- `run.env`
- `run_metadata.json`
- `tasks_snapshot.csv`
- `summary.json`

Raw client responses, Prometheus samples, and Docker logs are written only on failure or when `--debug-artifacts` is supplied:

```powershell
python experiments/run_experiment.py --scenario experiments/scenarios/smoke_happy_path.yaml --debug-artifacts
```

## Matrix Runs

Small calibration scenarios live under `experiments/scenarios/calibration/`. Use these for harness checks before final evaluation:

```powershell
python experiments/run_matrix.py --scenario-dir experiments/scenarios/calibration --continue-on-failure
```

Full-size one-pass scenario variants live under `experiments/scenarios/full/`:

```powershell
python experiments/run_matrix.py --scenario-dir experiments/scenarios/full --run-prefix full --continue-on-failure
```

The current completed final report evidence set is:

```text
experiments/results/final-rq-20260513/
```

It contains the clean 27-run RQ matrix, final analysis CSVs, report plots, and debug Prometheus samples for queue-depth evidence. Use this folder for write-up tables and figures.

Future final report runs should use three repeats after calibration is clean. Add `--debug-artifacts` only when raw Prometheus samples, client responses, and logs are needed for extra audit or queue-depth time-series evidence:

```powershell
python experiments/run_matrix.py --scenario-dir experiments/scenarios/full --run-prefix final-rq --matrix-id final-rq-<date> --repeat 3 --continue-on-failure
```

Matrix results are written under:

```text
experiments/results/<matrix_id>/
```

Each matrix folder contains:

- `runs/<run_id>/...` per-run artifacts
- `matrix_summary.json`
- `matrix_summary.csv`
- `analysis/*.csv`
- `analysis/plots/*.png`

When `--debug-artifacts` is used, each run also keeps `prometheus_samples.csv`, `prometheus_metrics.json`, `client_responses.csv`, `submissions.csv`, and `logs/compose.log`. The analysis step derives `queue_depth_by_run.csv` and queue-depth plots from those Prometheus samples.

`dlq_count` is a DLQ publish counter, not a unique dead-task counter. In the worker replay path, an already-dead ready record can be republished to the DLQ before the Kafka record is acknowledged, so `dlq_count` can exceed Postgres `dead_count`. Use Postgres `dead_count`/`dead_reason_breakdown` as the authoritative unique task outcome evidence.

Use `--matrix-id <name>` to choose the result folder explicitly. Use `--debug-artifacts` to keep raw artifacts for every run. Final report evidence should come from a single final matrix folder, not from the top-level `experiments/results` directory, because the top-level directory can contain smoke, probe, and calibration outputs.

## Analysis

Matrix runs automatically generate combined analysis CSVs and plots. To analyse existing results manually:

```powershell
python experiments/analysis/analyse_results.py --results experiments/results
python experiments/analysis/plot_results.py --analysis-dir experiments/results/analysis
```

For the current final report dataset, use the already-generated artifacts under:

```text
experiments/results/final-rq-20260513/analysis/
```

Generated result folders are ignored by Git. Do not commit experiment outputs.
