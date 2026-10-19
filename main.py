import pandas as pd
import duckdb
import numpy as np
import glob
import re
import matplotlib.pyplot as plt
import matplotlib as mpl
import seaborn as sns
import os

def plot(data: pd.DataFrame, config: dict) -> None:
  data_copy = data.copy()

  # Extract parameters from config dict
  x_column = config.get("x_column")
  y_column = config.get("y_column")
  x_label = config.get("x_label", "")
  y_label = config.get("y_label", "")
  figure = config.get("figure", None)

  # Get unique sorted event rates
  unique_events = sorted(data_copy['events'].dropna().unique())

  data_copy["events"] = pd.Categorical(
    data_copy["events"],
    categories=unique_events,
    ordered=True,
  )

  data_copy = data_copy.sort_values(["consumers", "events"])

  plt.rcParams.update({
    "font.family": "serif",
    "font.size": 14,
    "axes.labelsize": 14,
    "xtick.labelsize": 14,
    "ytick.labelsize": 14,
    "legend.fontsize": 12,
    "legend.title_fontsize": 12,
  })

  _, ax = plt.subplots(figsize=(7, 4))

  markers = {
    50: "o",
    100: "X",
    150: "s",
    200: "P",
  }

  dashes = [
      (1, 0),
      (5, 2),
      (2, 2),
      (3, 1)
  ]

  colors = {
    50: "#000000",
    100: "#404040",
    150: "#707070",
    200: "#A0A0A0",
  }

  sns.lineplot(
    data=data_copy,
    x=x_column,
    y=y_column,
    hue="consumers",
    style="consumers",
    palette=colors,
    markers=markers,
    dashes=dashes,
    linewidth=1,
    markersize=7,
    markeredgecolor="black",
    markeredgewidth=0.7,
    sort=False,
    ax=ax,
  )

  ax.set_xlabel(x_label)
  ax.set_ylabel(y_label)

  min_val = int(min(unique_events))
  max_val = int(max(unique_events))
  ax.set_xticks(np.arange(min_val, max_val + 25, 25))

  ax.grid(True, linestyle="-", linewidth=0.5, color="#E5E5E5")

  ax.legend(
    title="Consumers",
    loc=config.get("legend_position", None),
    frameon=True,
    facecolor="white",
    edgecolor="black",
    framealpha=1,
    ncol=1,
  )

  plt.tight_layout()

  if figure is not None:
    mpl.rcParams['ps.fonttype'] = 42
    mpl.rcParams['pdf.fonttype'] = 42
    plt.savefig(f"{figure}.eps", format="eps", bbox_inches="tight")
    plt.savefig(f"{figure}.svg", format="svg", bbox_inches="tight")

  #plt.show()

  return plt

def throughput(base_path: str):

  all_folders = [f for f in glob.glob(os.path.join(base_path, '*')) if os.path.isdir(f)]

  parquet_files = []

  for folder in all_folders:
    for f in glob.glob(os.path.join(folder, '*.parquet')):
        filename = os.path.basename(f)
        stem, extension = os.path.splitext(filename)

        if extension == '.parquet' and stem.isdigit():
            parquet_files.append(f)

  parquet_files = sorted(parquet_files)

  with duckdb.connect() as con:

    query = """
      SELECT
        repetition,
        events,
        consumers,
        COUNT(*) AS total,
        COUNT(*)::DOUBLE / epoch(measurement_ended_at - measurement_started_at) AS throughput
      FROM
        read_parquet(?)
      WHERE
            status = 'PROCESSED'
        AND outbound_queue_processed >= measurement_started_at
        AND outbound_queue_processed < measurement_ended_at
      GROUP BY
        repetition,
        events,
        consumers,
        measurement_started_at,
        measurement_ended_at
    """

    return con.execute(query, [parquet_files])\
      .df()\
      .groupby(['events', 'consumers'])['throughput']\
      .agg(['mean', 'std'])\
      .reset_index()

def latency(base_path: str):
  all_folders = [f for f in glob.glob(os.path.join(base_path, '*')) if os.path.isdir(f)]

  parquet_files = []

  for folder in all_folders:
      for f in glob.glob(os.path.join(folder, '*.parquet')):
          filename = os.path.basename(f)
          stem, extension = os.path.splitext(filename)
  
          if extension == '.parquet' and stem.isdigit():
              parquet_files.append(f)

  parquet_files = sorted(parquet_files)

  with duckdb.connect() as con:

    query = """
      SELECT
        repetition,
        events,
        consumers,
        epoch(outbound_queue_processed - inbound_queue_published) AS latency,
      FROM
        read_parquet(?)
      WHERE
            status = 'PROCESSED'
        AND outbound_queue_processed >= measurement_started_at
        AND outbound_queue_processed < measurement_ended_at
    """

    data_latency = con.execute(
        query,
        [parquet_files]
    ).df()

    data_latency_by_repetition = (
        data_latency
        .groupby(['events', 'consumers', 'repetition'])['latency']
        .agg(
            mean='mean',
            std='std',
            p50=lambda x: x.quantile(0.50),
            p95=lambda x: x.quantile(0.95),
            p99=lambda x: x.quantile(0.99),
        )
        .reset_index()
    )

    return (
        data_latency_by_repetition
        .groupby(['events', 'consumers'])
        .agg(
            mean=('mean', 'mean'),
            mean_std=('mean', 'std'),

            p50=('p50', 'mean'),
            p50_std=('p50', 'std'),

            p95=('p95', 'mean'),
            p95_std=('p95', 'std'),

            p99=('p99', 'mean'),
            p99_std=('p99', 'std'),
        )
        .reset_index()
    )

def queue(base_path: str):
  all_folders = [f for f in glob.glob(os.path.join(base_path, '*')) if os.path.isdir(f)]

  parquet_files = []

  for folder in all_folders:
      parquet_files.extend([
          f for f in glob.glob(os.path.join(folder, '*.parquet'))
          if re.search(r'queues.parquet$', f)
      ])

  parquet_files = sorted(parquet_files)

  con = duckdb.connect()

  query = """
    SELECT
      *
    FROM
      read_parquet(?)
  """

  data_queues = con.execute(query, [parquet_files]).df()

  scenarios_df = pd.read_csv(f'{base_path}/scenarios.csv')

  # Normalize columns to lowercase and rename 'scenarioid' to match 'scenario_id' in data_queues
  scenarios_df.columns = scenarios_df.columns.str.lower()
  scenarios_df = scenarios_df.rename(columns={'scenarioid': 'scenario_id'})

  # Merge events and consumers into the data_queues DataFrame based on scenario_id
  data_queues_merged = data_queues.merge(
      scenarios_df[['scenario_id', 'events', 'consumers']],
      on='scenario_id',
      how='left'
  )

  queue_metrics_grouped = (
      data_queues_merged[data_queues_merged['queue_name'] == 'smart-contract.execution.queue']
      .groupby(['queue_name', 'events', 'consumers'])[
          ['messages', 'messages_ready', 'messages_unacknowledged']
      ]
      .agg(['mean', 'std'])
      .reset_index()
  )

  # Flatten column multi-index resulting from agg(['mean', 'std'])
  queue_metrics_grouped.columns = [
      '_'.join(col).strip('_') if isinstance(col, tuple) else col
      for col in queue_metrics_grouped.columns.values
  ]

  return queue_metrics_grouped.sort_values(by=['queue_name', 'consumers', 'events'])

throughput_config = {
    "x_column": "events",
    "y_column": "mean",
    "x_label": "Event generation rate (events/s)",
    "y_label": "Throughput (events/s)",
    "figure": "throughput",
    "legend_position": "upper left"
}

latency_p99_config = {
    "x_column": "events",
    "y_column": "p99",
    "x_label": "Event generation rate (events/s)",
    "y_label": "p99 End-to-End Latency (s)",
    "legend_position": "upper left",
    "figure": "p99-end-to-end-latency"
}

latency_p95_config = {
    "x_column": "events",
    "y_column": "p95",
    "x_label": "Event generation rate (events/s)",
    "y_label": "p95 End-to-End Latency (s)",
    "legend_position": "upper left",
    "figure": "p95-end-to-end-latency"
}

latency_p50_config = {
    "x_column": "events",
    "y_column": "p50",
    "x_label": "Event generation rate (events/s)",
    "y_label": "p50 End-to-End Latency (s)",
    "legend_position": "upper left",
    "figure": "p50-end-to-end-latency"
}

latency_mean_config = {
    "x_column": "events",
    "y_column": "mean",
    "x_label": "Event generation rate (events/s)",
    "y_label": "Mean End-to-End Latency (s)",
    "legend_position": "upper left",
    "figure": "mean-end-to-end-latency"
}

queue_config = {
    "x_column": "events",
    "y_column": "messages_mean",
    "x_label": "Event generation rate (events/s)",
    "y_label": "Backlog Size (events)",
    "legend_position": "upper left",
    "figure": "backlog-size"
}

base_path = 'data'

plot(throughput(base_path), throughput_config)
plot(latency(base_path), latency_p99_config)
plot(latency(base_path), latency_p95_config)
plot(latency(base_path), latency_p50_config)
plot(latency(base_path), latency_mean_config)
plot(queue(base_path), queue_config)
