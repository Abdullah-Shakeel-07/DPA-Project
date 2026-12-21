# DPA Project Part 3: Graph analysis (GraphFrames)

Group: Abdullah Shakeel, Salma Ellouxe

All Part 3 files are in this `part_3` folder. It has its own `Dockerfile` and `compose.yaml` (same setup as the GraphFrames practical: Spark 3.5.3 + GraphFrames 0.8.4).

## Question

Overarching question: which US airports matter most in the flight network and do their delays spread to other airports more than past data and local weather predict?

Part 3: which airports are the main hubs of the route network, and do the late planes of these hubs cause more delay for the next flight?

## Short answer

The hubs (weighted PageRank) are led by DFW, DEN, ATL, ORD and CLT. Late planes at hubs do **not** pass on more delay: about 45 extra minutes at the top 20 hubs against 57 at other airports. The same holds with the top 10 or top 30 as hubs. This is a comparison, not a proof of cause, and weather is not controlled.

## Graph model

- **Vertices:** one per US airport, `id` = IATA code (the code used in the Part 1 flights).
- **Edges:** one **directed** edge per route (`src` = origin, `dst` = destination), all flights of 2023-2024 added up.
- **Weight:** `n_flights`.
- **Final size:** 346 vertices, 6,603 edges, density 0.055.

### Where every attribute comes from

Data sources (both open, no other data is downloaded):

| Dataset | Used for | Licence |
|---|---|---|
| [BTS On-Time Performance](https://www.transtats.bts.gov) | flights, delays, distance | US government work, public domain |
| [OurAirports](https://ourairports.com/data/) | airport names, codes, positions | public domain |

Vertex attributes:

| Attribute | Source |
|---|---|
| `id` | OurAirports `iata_code` (PBI is repaired by rule R1) |
| `icao_code`, `name`, `type`, `municipality`, `elevation_ft` | OurAirports, through Part 1 `data/clean/airports` |
| `state` | OurAirports `iso_region` without `US-` |
| `lat`, `lon` | OurAirports `latitude_deg`, `longitude_deg` |
| `departures`, `arrivals` | number of BTS flights leaving / arriving (recomputed from the clean edges, rule R2) |
| `avg_dep_delay`, `avg_arr_delay` | mean BTS `DepDelay` / `ArrDelay` in minutes (recomputed, rule R2) |
| `turnarounds` | planes that arrive and leave again the same day, same rule as Part 1 (recomputed, rule R2) |
| `alt_iata` | the OurAirports code of a merged airport (rule R1) |

Edge attributes (all from Part 1 `data/clean/flights`):

| Attribute | Source |
|---|---|
| `src`, `dst` | BTS `Origin`, `Dest` |
| `n_flights` | number of flights on the route |
| `avg_dep_delay`, `avg_arr_delay` | mean `DepDelay`, `ArrDelay` |
| `distance` | mean `Distance` (miles) |
| `share_arr_delay15` | share of flights with `ArrDel15` = 1 |
| `late_aircraft_share` | `LateAircraftDelay` minutes / arrival delay minutes of the late flights |
| `n_airlines` | number of different `Reporting_Airline` |
| `n_turnarounds`, `n_turn_late` | turnarounds after this route, and those where the plane arrived more than 15 min late |
| `next_dep_delay_if_late`, `next_dep_delay_if_ontime` | mean delay of the plane's next departure in those two cases |

## Files

```
Dockerfile, compose.yaml        Spark + Jupyter + GraphFrames (port 8890)
scripts/build_graph.py          Part 1 clean tables -> raw vertices and edges
notebooks/cleaning.ipynb        structural cleaning, one step at a time, with counts
notebooks/data_quality.ipynb    quality rules R1-R3, same cleaning on the repaired graph -> final graph
notebooks/analysis.ipynb        degrees, motifs, PageRank, sensitivity, delay spread, link to Part 2
graph_tables/                   vertices and edges (raw, clean, final) as Parquet
results/                        csv tables and charts
```

## Install GraphFrames

Nothing to install by hand. Docker is the only requirement. The `Dockerfile` starts from `quay.io/jupyter/pyspark-notebook:spark-3.5.3`, installs `pyspark==3.5.3` and downloads the Spark package `graphframes:graphframes:0.8.4-spark3.5-s_2.12` while building. The first build needs internet and takes a few minutes.

## How to run

### 1. Start the container

From the repository root:

```
cd part_3
docker compose up -d --build
```

Jupyter is on http://localhost:8890 (no password, only reachable from your machine).

### 2. Build the graph from the Part 1 outputs

The graph tables are already committed in `graph_tables/`, so you can **skip to step 3**.

To rebuild them, you need the Part 1 tables `data/clean/flights` and `data/clean/airports`. If you do not have them, run Part 1 first, from the repository root:

```
docker compose up -d --build
docker compose exec notebook python project/scripts/download_data.py
docker compose exec notebook python project/scripts/ingest.py
```

Then open http://localhost:8889, run `project/notebooks/data_cleaning.ipynb` (Run All), and stop Part 1 with `docker compose down`.

Then, from the `part_3` folder:

```
docker compose exec pyspark-gf python project/part_3/scripts/build_graph.py
```

### 3. Run the notebooks

Open http://localhost:8890, go to `project/part_3/notebooks/` and run them in this order (Run All):

1. `cleaning.ipynb`
2. `data_quality.ipynb`
3. `analysis.ipynb` (also reads `part_2/results/delay_spikes.csv`, which is in the repo)

### Stop

From the `part_3` folder:

```
docker compose down
```
