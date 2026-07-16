from pathlib import Path

import pandas as pd

import matplotlib.pyplot as plt
import seaborn as sns

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"

metadata = pd.read_csv(DATA_DIR / "metadata.csv")


def plot(chart_data: list[dict[str, int | float]]):
  df = pd.DataFrame(chart_data)

  event_order = [1, 10, 20, 25, 50]

  df["Events"] = pd.Categorical(
    df["Events"],
    categories=event_order,
    ordered=True,
  )

  df = df.sort_values(["Consumers", "Events"])

  plt.rcParams.update({
    "font.family": "serif",
    "font.size": 14,
    "axes.labelsize": 16,
    "xtick.labelsize": 14,
    "ytick.labelsize": 14,
    "legend.fontsize": 12,
    "legend.title_fontsize": 12,
  })

  _, ax = plt.subplots(figsize=(7, 4))

  markers = {
    1: "o",
    10: "X",
    20: "s",
    25: "P",
    50: "D",
  }
  dashes = [(1, 0), (5, 2), (2, 2), (5, 1, 1, 1), (3, 1)]
  colors = {
    1: "#000000",
    10: "#404040",
    20: "#707070",
    25: "#A0A0A0",
    50: "#C8C8C8",
  }

  sns.lineplot(
    data=df,
    x="Events",
    y="Throughput",
    hue="Consumers",
    style="Consumers",
    palette=colors,
    markers=markers,
    dashes=dashes,
    linewidth=2.2,
    markersize=7,
    sort=False,
    ax=ax,
  )

  ax.set_xlabel("Event generation rate (events/s)")
  ax.set_ylabel("Throughput (events/s)")

  ax.legend(
    title="Queue consumers",
    loc="lower right",
    frameon=True,
    facecolor="white",
    edgecolor="black",
    framealpha=1,
    ncol=1,
  )

  plt.tight_layout()
  plt.savefig("throughput.eps", format="eps", bbox_inches="tight")
  plt.show()

def load_data(metadata):
  data = []
  raw_data_dir = DATA_DIR / "raw-data"

  for row in metadata.itertuples(index=False):
    scenario_id = row.ScenarioId
    repetition = row.Repetition

    df = pd.read_parquet(raw_data_dir / scenario_id / f"{repetition}.parquet")

    processed = df[df["status"] == "PROCESSED"]

    if processed.empty:
      continue

    mint = processed["inbound_queue_published"].min()
    maxt = processed["execution_queue_processed"].max()
    number_of_events = len(processed)
    interval = ((maxt - mint).total_seconds())

    if interval <= 0:
      continue

    throughput = number_of_events / interval

    data.append({'scenario_id': scenario_id, 'repetition': repetition, 'event_rate': row.Events, 'consumers': row.Consumers, 'number_of_events': number_of_events, 'interval': interval, 'throughput': throughput})

  data.sort(key=lambda x: x['scenario_id'])
  return data

def calculate_throughput_per_scenario(data):
  throughput_per_scenario = {}

  for item in data:
    key = item['scenario_id']

    if not key in throughput_per_scenario:
      throughput_per_scenario[key] = []

    throughput_per_scenario[key].append(item['throughput'])

  return throughput_per_scenario

data = load_data(metadata)

df = pd.DataFrame(data)
df = df.sort_values(['scenario_id', 'repetition'])

throughput_per_scenario = calculate_throughput_per_scenario(data)

chart_data = []

for _, row in metadata[metadata["Repetition"] == 1].iterrows():
    scenario_id = row["ScenarioId"]

    if scenario_id not in throughput_per_scenario:
        continue

    throughput = sum(throughput_per_scenario[scenario_id]) / len(throughput_per_scenario[scenario_id])

    chart_data.append({
      "Events": row["Events"],
      "Consumers": row["Consumers"],
      "Throughput": throughput,
    })

plot(chart_data)