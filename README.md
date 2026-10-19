# Jabuti Monitoring System Evaluation Data

Dataset and chart-generation script for the experimental evaluation of the Jabuti Monitoring System for URUCON 2026.

## Data

- `data/scenarios.csv` lists the experiment scenarios and run parameters.
- `data/<scenario-id>/` contains Parquet files for each repetition: event records (`0001.parquet`), queue metrics (`0001.queues.parquet`), and resource metrics (`0001.resources.parquet`).

## Chart Generation

Requires Python 3.12 or newer and `uv`. From the repository root, run:

```sh
uv run main.py
```

The script generates charts in EPS and SVG format in the repository root:

- Throughput (`throughput.*`).
- Mean, p50, p95, and p99 end-to-end latency (`*-end-to-end-latency.*`).
- Queue backlog size (`backlog-size.*`).
