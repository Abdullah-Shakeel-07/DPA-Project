"""
FAA producer: sends live US airport delays to Kafka.

The FAA publishes the current delays at US airports here:
    https://nasstatus.faa.gov/api/airport-status-information   (XML)

Live mode: ask the FAA API every minute, send each delay to Kafka,
and save every raw response in a file (the recording).

One JSON message is sent per delay, for example:

    {"event_time": "2026-11-24T14:06:21Z", "airport": "BWI",
     "delay_type": "General Arrival/Departure Delay Info", "direction": "Departure",
     "reason": "VOL:Compacted Demand", "min_delay": "16 minutes", "max_delay": "30 minutes",
     "avg_delay": null, "trend": "Increasing", "fetched_at": "2026-11-24T14:06:40Z", "mode": "live"}

The message key is the airport code (e.g. "BWI").

    python faa_producer.py                                  # topic "faa-delays"
    python faa_producer.py --dry-run --limit 10             # print instead of sending

From your laptop (outside Docker): pip install confluent-kafka requests, then add --bootstrap localhost:9094
Stop it with Ctrl-C.
"""
import argparse
import json
import os
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import requests

API_URL = "https://nasstatus.faa.gov/api/airport-status-information"
HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_RECORD = os.path.join(HERE, "..", "recorded", "faa_live.jsonl")     # written in live mode


def now_iso():
    """Current UTC time in ISO-8601, e.g. 2026-11-24T14:06:40Z"""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def faa_time_to_iso(text):
    """'Tue Nov 24 14:06:21 2026 GMT' -> '2026-11-24T14:06:21Z'"""
    t = datetime.strptime(text.strip(), "%a %b %d %H:%M:%S %Y GMT")
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_response(xml_text, fetched_at, mode):
    """Turn one FAA XML response into a list of events (one dict per delay)."""
    root = ET.fromstring(xml_text.replace("&#34;", '"'))
    event_time = faa_time_to_iso(root.findtext("Update_Time"))
    events = []
    for delay_type in root.iter("Delay_type"):
        name = delay_type.findtext("Name")
        for item in delay_type.iter():
            if item.find("ARPT") is None:        # every delay has an airport code
                continue
            direction = item.find("Arrival_Departure")
            events.append({
                "event_time": event_time,           # when the FAA updated the status (UTC)
                "airport": item.findtext("ARPT"),
                "delay_type": name,
                "direction": direction.get("Type") if direction is not None else None,
                "reason": item.findtext("Reason"),
                "min_delay": item.findtext(".//Min"),
                "max_delay": item.findtext(".//Max"),
                "avg_delay": item.findtext(".//Avg"),
                "trend": item.findtext(".//Trend"),
                "fetched_at": fetched_at,           # when our producer received it (UTC)
                "mode": mode,
            })
    return events


def live_events(record_file, every=60, max_errors=3):
    """Ask the API every `every` seconds and yield the events.
    Every raw response is also saved in record_file (one JSON line per response).
    Stops (returns) after max_errors failed calls in a row (0 = never stop, keep trying)."""
    errors = 0
    while True:
        try:
            resp = requests.get(API_URL, timeout=30,
                                headers={"User-Agent": "DPA-student-project/1.0 (university course)"})
            resp.raise_for_status()
            fetched_at = now_iso()
            events = parse_response(resp.text, fetched_at, "live")
            with open(record_file, "a") as f:
                f.write(json.dumps({"fetched_at": fetched_at, "xml": resp.text}) + "\n")
            print(f"{fetched_at} API ok: {len(events)} delays")
            errors = 0
            for event in events:
                yield event
        except Exception as err:
            errors += 1
            print(f"API error ({errors} in a row): {err!r}")
            if max_errors and errors >= max_errors:
                print("the API does not answer")
                return
        time.sleep(every)


def delivery_report(err, msg):
    if err is not None:
        print(f"delivery failed (key={msg.key()}): {err}")


def main():
    ap = argparse.ArgumentParser(description="Send FAA airport delays to a Kafka topic")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                    help="Kafka address (kafka:9092 inside Docker, localhost:9094 from your laptop)")
    ap.add_argument("--topic", default="faa-delays")
    ap.add_argument("--every", type=float, default=60, help="live mode: seconds between two API calls")
    ap.add_argument("--record-file", default=DEFAULT_RECORD, help="live mode: where the responses are saved")
    ap.add_argument("--limit", type=int, default=0, help="stop after N messages (0 = never)")
    ap.add_argument("--dry-run", action="store_true", help="print the messages, do not send them")
    args = ap.parse_args()

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": args.bootstrap, "client.id": "faa-producer"})
        print(f"sending FAA delays to topic '{args.topic}' on {args.bootstrap} — Ctrl-C to stop")

    def send(event):
        value = json.dumps(event)
        if producer is None:
            print(f"key={event['airport']} value={value}")
            return
        while True:
            try:
                producer.produce(args.topic, key=event["airport"], value=value, callback=delivery_report)
                break
            except BufferError:              # local buffer full: wait for deliveries
                producer.poll(1)
        producer.poll(0)                     # serve delivery callbacks

    sent = 0
    try:
        for event in live_events(args.record_file, args.every, 0):   # 0 = keep trying
            send(event)
            sent += 1
            if args.limit and sent >= args.limit:
                break
    except KeyboardInterrupt:
        pass
    finally:
        if producer is not None:
            producer.flush(10)               # send what is still buffered
        print(f"done: {sent} messages")


if __name__ == "__main__":
    main()
