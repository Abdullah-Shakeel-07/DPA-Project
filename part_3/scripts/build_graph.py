import argparse
import os

import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))

ap = argparse.ArgumentParser()
ap.add_argument("--root", default=REPO, help="repository root (where data/clean is)")
ap.add_argument("--out", default=os.path.join(REPO, "part_3", "graph_tables"))
ap.add_argument("--results", default=os.path.join(REPO, "part_3", "results"))
ap.add_argument("--driver-memory", default="4g")
args = ap.parse_args()

CLEAN = os.path.join(args.root, "data", "clean")
os.makedirs(args.out, exist_ok=True)
os.makedirs(args.results, exist_ok=True)

spark = (SparkSession.builder.appName("dpa-graph-build")
         .config("spark.driver.memory", args.driver_memory)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", 16)
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

counts = []   # (step, rows)


def save_count(step, df):
    n = df.count()
    counts.append((step, n))
    print(step, ":", n)
    return n


# Part 1 tables
flights = spark.read.parquet(os.path.join(CLEAN, "flights"))
airports = spark.read.parquet(os.path.join(CLEAN, "airports"))
save_count("clean flights read (Part 1)", flights)
save_count("clean airports read (Part 1)", airports)

# turnarounds 
fl = (flights
      .withColumn("dep_str", F.lpad("CRSDepTime", 4, "0"))
      .withColumn("arr_str", F.lpad("CRSArrTime", 4, "0")))

w = Window.partitionBy("Tail_Number").orderBy("FlightDate", "dep_str")
fl = (fl.withColumn("next_origin", F.lead("Origin").over(w))
        .withColumn("next_date", F.lead("FlightDate").over(w))
        .withColumn("next_dep_str", F.lead("dep_str").over(w))
        .withColumn("next_dep_delay", F.lead("DepDelay").over(w)))


def minutes(c):
    return F.substring(c, 1, 2).cast("int") * 60 + F.substring(c, 3, 2).cast("int")


fl = fl.withColumn("ground_minutes", minutes(F.col("next_dep_str")) - minutes(F.col("arr_str")))
fl = fl.withColumn("is_turn", ((F.col("next_origin") == F.col("Dest"))
                               & (F.col("next_date") == F.col("FlightDate"))
                               & (F.col("ground_minutes") > 0)))
fl = fl.withColumn("arr_late", F.col("ArrDelay") > 15)   # same threshold as Part 1

# one row per route and year (sums and counts)
turn_late = F.col("is_turn") & F.col("arr_late")
turn_ok = F.col("is_turn") & ~F.col("arr_late")

by_year = (fl.groupBy(F.col("Origin").alias("src"), F.col("Dest").alias("dst"), "Year")
             .agg(F.count("*").alias("n_flights"),
                  F.sum("DepDelay").alias("sum_dep_delay"),
                  F.sum("ArrDelay").alias("sum_arr_delay"),
                  F.sum("Distance").alias("sum_distance"),
                  F.sum(F.col("ArrDel15").cast("int")).alias("n_arr_delay15"),
                  F.sum(F.when(F.col("ArrDel15") == 1, F.col("ArrDelay")).otherwise(0)).alias("delay_minutes_15"),
                  F.sum(F.coalesce(F.col("LateAircraftDelay"), F.lit(0.0))).alias("late_aircraft_minutes"),
                  F.sum(F.col("is_turn").cast("int")).alias("n_turnarounds"),
                  F.sum(turn_late.cast("int")).alias("n_turn_late"),
                  F.sum(F.when(turn_late, F.col("next_dep_delay")).otherwise(0.0)).alias("sum_next_dep_late"),
                  F.sum(turn_ok.cast("int")).alias("n_turn_ontime"),
                  F.sum(F.when(turn_ok, F.col("next_dep_delay")).otherwise(0.0)).alias("sum_next_dep_ontime")))
by_year = by_year.cache()
save_count("route-year rows", by_year)

airlines = (flights.groupBy(F.col("Origin").alias("src"), F.col("Dest").alias("dst"))
                   .agg(F.countDistinct("Reporting_Airline").alias("n_airlines")))


def finalize(df):
    """from sums and counts to the edge attributes"""
    return (df
            .withColumn("avg_dep_delay", F.round(F.col("sum_dep_delay") / F.col("n_flights"), 2))
            .withColumn("avg_arr_delay", F.round(F.col("sum_arr_delay") / F.col("n_flights"), 2))
            .withColumn("distance", F.round(F.col("sum_distance") / F.col("n_flights"), 1))
            .withColumn("share_arr_delay15", F.round(F.col("n_arr_delay15") / F.col("n_flights"), 4))
            .withColumn("late_aircraft_share",
                        F.when(F.col("delay_minutes_15") > 0,
                               F.round(F.col("late_aircraft_minutes") / F.col("delay_minutes_15"), 4)))
            .withColumn("next_dep_delay_if_late",
                        F.when(F.col("n_turn_late") > 0, F.round(F.col("sum_next_dep_late") / F.col("n_turn_late"), 2)))
            .withColumn("next_dep_delay_if_ontime",
                        F.when(F.col("n_turn_ontime") > 0, F.round(F.col("sum_next_dep_ontime") / F.col("n_turn_ontime"), 2))))


keep = ["src", "dst", "n_flights", "avg_dep_delay", "avg_arr_delay", "distance", "share_arr_delay15",
        "late_aircraft_share", "n_turnarounds", "n_turn_late", "next_dep_delay_if_late", "next_dep_delay_if_ontime"]

edges_year = finalize(by_year).select("Year", *keep)
edges_year.write.mode("overwrite").parquet(os.path.join(args.out, "edges_year"))

# one row per route (all years)
sum_cols = [c for c in by_year.columns if c.startswith("sum_") or c.startswith("n_") or c in
            ("delay_minutes_15", "late_aircraft_minutes")]
edges = by_year.groupBy("src", "dst").agg(*[F.sum(c).alias(c) for c in sum_cols])
edges = finalize(edges).join(airlines, ["src", "dst"], "left")
edges = edges.select(*keep, "n_airlines")
edges.write.mode("overwrite").parquet(os.path.join(args.out, "edges_raw"))
edges = spark.read.parquet(os.path.join(args.out, "edges_raw"))
n_edges = save_count("edges (one per route)", edges)
counts.append(("flights covered by the edges", edges.agg(F.sum("n_flights")).first()[0]))

# vertices: part 1 airports and ths statistics from the flights
dep = (flights.groupBy(F.col("Origin").alias("id"))
              .agg(F.count("*").alias("departures"), F.round(F.avg("DepDelay"), 2).alias("avg_dep_delay")))
arr = (flights.groupBy(F.col("Dest").alias("id"))
              .agg(F.count("*").alias("arrivals"), F.round(F.avg("ArrDelay"), 2).alias("avg_arr_delay")))
turn = (by_year.groupBy(F.col("dst").alias("id")).agg(F.sum("n_turnarounds").alias("turnarounds")))

vertices = (airports.select(F.col("iata_code").alias("id"), "icao_code", "name", "type", "municipality",
                            F.regexp_replace("iso_region", "US-", "").alias("state"),
                            F.col("latitude_deg").alias("lat"), F.col("longitude_deg").alias("lon"),
                            F.col("elevation_ft").alias("elevation_ft"))
            .join(dep, "id", "left").join(arr, "id", "left").join(turn, "id", "left")
            .fillna({"departures": 0, "arrivals": 0, "turnarounds": 0}))
vertices.write.mode("overwrite").parquet(os.path.join(args.out, "vertices_raw"))
vertices = spark.read.parquet(os.path.join(args.out, "vertices_raw"))
save_count("vertices (one per airport)", vertices)

# checks
ids = vertices.count()
distinct_ids = vertices.select("id").distinct().count()
print("vertex ids unique:", ids == distinct_ids)
dups = edges.groupBy("src", "dst").count().filter("count > 1").count()
print("duplicated (src, dst) pairs in the edges:", dups)

summary = pd.DataFrame(counts, columns=["step", "value"])
summary.to_csv(os.path.join(args.results, "graph_construction_counts.csv"), index=False)
print(summary)
spark.stop()
