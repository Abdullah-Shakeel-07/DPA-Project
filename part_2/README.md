# DPA Project Part 2: Velocity

Group: Abdullah Shakeel, Salma Ellouxe

All Part 2 files are in this `part_2` folder. Part 2 has its own `compose.yaml`. so it is run from this folder.

## Question

Using live FAA airport delays which US airports have a delay spike compared to their usual level in Part 1 and how soon can we flag it?

## Data

1. **FAA NAS Status API** (https://nasstatus.faa.gov/api/airport-status-information). It gives the current delays at US airports in XML and is updated about every minute. It is published by the US Federal Aviation Administration and is public.
2. **Recorded sample** (`recorded/faa_sample.jsonl`). We recorded the API every minute from 28 November to 1 December 2026( 3,472 responses) for about 58 hours. This is a different period from Part 1 (2023 and 2024).
3. **Part 1 tables** (`baseline/`). `airport_hour_baseline` has the usual departure delay per airport and hour (UTC) from the Part 1 flights. `airports` has the US airport codes from OurAirports. They are made by `notebooks/baseline.ipynb` from the Part 1 data and we have already pushed it so no need to run the part 1.

## How it works

```
FAA API  ->  faa_producer.py  ->  Kafka topic "faa-delays"  ->  Spark Structured Streaming  ->  Parquet + results
                  |
                  v
        recorded/faa_live.jsonl (recording)
```

* **Kafka**: one broker (`apache/kafka:3.8.1`, no ZooKeeper). Address `kafka:9092` inside Docker and `localhost:9094` from the laptop. The `kafka-init` service creates the topic `faa-delays` (3 partitions) at start-up.
* **Producer** (`producer/faa_producer.py`): one JSON message per airport delay. The key is the airport code. The event time is the FAA update time (`Update_Time`), not the time the message is sent. It has three modes:
  * `live`: calls the API every minute and sends the delays to Kafka and saves every response in `recorded/faa_live.jsonl`.
  * `replay`: sends the recorded sample `recorded/faa_sample.jsonl` again with the original FAA times. `--late-prob` moves a part of the events back in time for the late data experiment.
  * `auto` (default): live mode and it switches to replay mode by itself when the API fails 3 times in a row.
* **Spark** (JupyterLab on http://localhost:8889): reads the topic with an explicit schema, cleans the stream, joins it with the Part 1 baseline and groups it in one hour event time windows.

Example message:

```
{"event_time": "2026-11-28T16:24:22Z", "airport": "SAN", "delay_type": "General Arrival/Departure Delay Info",
 "direction": "Departure", "reason": "VOL:Compacted Demand", "min_delay": "16 minutes", "max_delay": "30 minutes",
 "avg_delay": null, "trend": "Increasing", "fetched_at": "2026-11-28T16:24:41Z", "mode": "live"}
```

## How to run

The first build downloads the images and the Spark Kafka connector which takes a few minutes.

### 1. Start Kafka and Spark

If the Part 1 containers are running stop them first because both parts use port 8889:

```
docker compose down
```

Then from the repository root:

```
cd part_2
docker compose up -d --build kafka kafka-init notebook
```

### 2. Send the recorded sample into Kafka (to get our results)

```
docker compose run --rm faa-producer --mode replay --rate 200
```

Wait until it prints `end of the recorded file` .

### 3. Run the notebooks

Open http://localhost:8889 and go to `project/part_2/notebooks/`. Run them in this order:

1. `stream_cleaning_window.ipynb`: reads Kafka with an explicit schema, cleans the stream with the row count after each step and groups the delays in one hour windows.
2. `analysis.ipynb`: measures how late the events arrive and chooses the watermark, joins the stream with the Part 1 baseline, flags the delay spikes, writes them to Parquet with a checkpoint, stops and restarts from the checkpoint and runs the late data experiment.

Before section 4 of `analysis.ipynb` (late data experiment), run this once in the terminal, from the `part_2` folder and wait for done message:

```
docker compose run --rm faa-producer --mode replay --topic faa-late --rate 500 --late-prob 0.2 --limit 3000
```

`notebooks/baseline.ipynb` does not need to be run because its tables are already in `baseline/`. It needs the Part 1 data in `data/`.

### Live mode

To start everything with the live API (the producer runs in `auto` mode):

```
docker compose up -d --build
docker logs -f faa-producer
```

It prints `API ok: N delays` every minute. If the API does not answer then it prints `switching to replay mode` and sends the recorded sample instead.
Use a fresh Kafka for live mode (`docker compose down` first) because live events are newer than the recorded ones.
The producer can also be tested without Kafka: `docker compose run --rm --no-deps faa-producer --mode live --dry-run --limit 5`.

### Stop and start again

```
docker compose down          # stops everything (the Kafka messages are deleted)
rm -rf output checkpoints    # deletes the Spark output and checkpoint before a new run
```

## Results

The result files are in `results/`.

* `stream_cleaning_counts.csv`: 29,372 messages read and 10,800 clean delays left. Most removed messages are airport closures (18,172), which are notices and not delays.
* `event_delay_seconds.csv`: 99% of the events reach the producer less than 58 seconds after the FAA update so the watermark is 2 minutes.
* `delay_spikes.csv`: 69 of 148 airport hours were at least 30 minutes above the usual delay. SFO had the most (25 hours), then SAN (13) and RSW (11).
* `late_data_experiment.csv`: with 73 late events a 1 minute watermark dropped 2, a 2 minute watermark dropped 1 and a 15 minute watermark dropped 0. The late events are chosen at random so these numbers change a little from run to run.

In live mode a spike is flagged about 2 minutes after the end of its hour (the watermark plus one 10 second trigger).

## Folder layout

```
part_2/
  compose.yaml       Kafka, topic creation, producer and JupyterLab
  Dockerfile         Spark image of Part 1 plus the Kafka connector
  producer/          faa_producer.py and its Dockerfile
  recorded/          faa_sample.jsonl (recorded sample)
  baseline/          Part 1 tables used in the stream
  notebooks/         baseline, stream_cleaning_window and analysis
  results/           CSV results
```
