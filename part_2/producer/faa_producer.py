"""
FAA producer: sends live US airport delays to Kafka.

The FAA publishes the current delays at US airports here:
    https://nasstatus.faa.gov/api/airport-status-information   (XML)

This script has three modes:
live : ask the FAA API every minute send each delay to Kafka and save every raw response in a file (the recording)
replay : read a recorded file and send the same delays again with their original FAA time as event time
auto : start in live mode, and switch to replay mode when the API does not answer (this is the default)

"""
import argparse
import json
import os
import random
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

import requests

API_URL = "https://nasstatus.faa.gov/api/airport-status-information"
FOLDER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "recorded")
RECORD_FILE = os.path.join(FOLDER, "faa_live.jsonl")
SAMPLE_FILE = os.path.join(FOLDER, "faa_sample.jsonl")
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def now():
    return datetime.now(timezone.utc).strftime(TIME_FORMAT)


def read_delays(xml_text, fetched_at, mode):
    root = ET.fromstring(xml_text.replace("&#34;", '"'))
    update_time = datetime.strptime(root.findtext("Update_Time"), "%a %b %d %H:%M:%S %Y GMT")
    delays = []
    for delay_type in root.iter("Delay_type"):
        for item in delay_type.iter():
            if item.find("ARPT") is None:
                continue
            direction = item.find("Arrival_Departure")
            delays.append({
                "event_time": update_time.strftime(TIME_FORMAT),
                "airport": item.findtext("ARPT"),
                "delay_type": delay_type.findtext("Name"),
                "direction": direction.get("Type") if direction is not None else None,
                "reason": item.findtext("Reason"),
                "min_delay": item.findtext(".//Min"),
                "max_delay": item.findtext(".//Max"),
                "avg_delay": item.findtext(".//Avg"),
                "trend": item.findtext(".//Trend"),
                "fetched_at": fetched_at,
                "mode": mode,
            })
    return delays


def live_delays(max_errors):
    errors = 0
    while True:
        try:
            resp = requests.get(API_URL, timeout=30, headers={"User-Agent": "DPA-student-project"})
            resp.raise_for_status()
            fetched_at = now()
            delays = read_delays(resp.text, fetched_at, "live")
            with open(RECORD_FILE, "a") as f:
                f.write(json.dumps({"fetched_at": fetched_at, "xml": resp.text}) + "\n")
            print(fetched_at, "API ok:", len(delays), "delays")
            errors = 0
            yield from delays
        except Exception as err:
            errors += 1
            print("API error:", err)
            if errors == max_errors:
                print("the API does not answer")
                return
        time.sleep(60)


def replay_delays(late_prob):
    with open(SAMPLE_FILE) as f:
        for line in f:
            saved = json.loads(line)
            for delay in read_delays(saved["xml"], saved["fetched_at"], "replay"):
                if random.random() < late_prob:
                    t = datetime.strptime(delay["event_time"], TIME_FORMAT)
                    t = t - timedelta(seconds=random.uniform(60, 600))
                    delay["event_time"] = t.strftime(TIME_FORMAT)
                    delay["mode"] = "replay-late"
                yield delay


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--topic", default="faa-delays")
    ap.add_argument("--mode", default=os.getenv("MODE", "auto"), choices=["auto", "live", "replay"])
    ap.add_argument("--rate", type=float, default=float(os.getenv("RATE", "20")))
    ap.add_argument("--late-prob", type=float, default=float(os.getenv("LATE_PROB", "0")))
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": args.bootstrap})
        print("sending FAA delays to topic", args.topic, "in", args.mode, "mode")

    sent = 0

    def send(delay):
        nonlocal sent
        value = json.dumps(delay)
        if producer is None:
            print(value)
        else:
            producer.produce(args.topic, key=delay["airport"], value=value)
            producer.poll(0)
        sent += 1
        return args.limit and sent >= args.limit

    try:
        if args.mode in ("auto", "live"):
            max_errors = 3 if args.mode == "auto" else 0
            for delay in live_delays(max_errors):
                if send(delay):
                    return
            if args.mode == "live":
                return
            print("switching to replay mode")

        if not os.path.exists(SAMPLE_FILE):
            print("no recorded file found:", SAMPLE_FILE)
            return

        for delay in replay_delays(args.late_prob):
            if send(delay):
                return
            time.sleep(1 / args.rate)
        print("end of the recorded file")
    except KeyboardInterrupt:
        pass
    finally:
        if producer is not None:
            producer.flush(10)
        print("done:", sent, "messages")


if __name__ == "__main__":
    main()