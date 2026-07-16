# Jabuti Monitoring System Evaluation Data

This repository contains the dataset and chart-generation script used in the experimental evaluation of the Jabuti Monitoring System. The focus of the repository is the `data/` folder, which preserves the metadata, raw execution outputs, and derived throughput values used to produce the figure reported in the paper.

## Data

The `data/` folder is the main artifact in this repository:

- `data/metadata.csv` records the execution manifest for each run, including the scenario identifier, event rate, consumer count, repetition, and other experiment parameters.
- `data/metadata.json` defines the experiment configuration template used to generate the runs.
- `data/data.csv` stores the derived throughput summary for each scenario and repetition.
- `data/raw-data/` contains the raw parquet outputs grouped by scenario and repetition.

## Chart Generation

[`main.py`](main.py) reads the metadata, loads each scenario repetition from `data/raw-data/`, calculates throughput for every run, aggregates the values per scenario, and writes the chart to `throughput.eps`.

To regenerate the figure, run:

```bash
uv run .\main.py
```

## Repository Layout

- `main.py` - script that generates the throughput chart.
- `pyproject.toml` - Python dependencies and project metadata.
- `data/` - experiment metadata, raw outputs, and derived throughput results.
