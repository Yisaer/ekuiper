"""Replay one minute of interleaved PLC samples through NanoMQ and verify every stored row."""

import json
import os
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import paho.mqtt.client as mqtt
import psycopg2

DEVICES = 50
TICKS = 600
SCANS = 84
TICK_MS = 100
TOPIC = "test/sanling/scan"
RULE = "sanling"
STATIC_VALUES = {
    "PRODUCT_CD": "04465-02220-A1-012", "SHIFTS_NO": "01", "CLASS_NO": "02",
    "EMPLOYEE_NO": "00000001", "LINE_NO": "03", "LOT_KBN": "01", "STATUS_NO": "01",
    "CHANGE_POINT_H_1": "08", "CHANGE_POINT_L_1": "30",
    "CHANGE_POINT_H_2": "20", "CHANGE_POINT_L_2": "00",
}
COLUMNS = (
    "station_no", "machine_no", "sample_ts_ms", "source_node", "source_group",
    "model_no", "parts_no", "work_date", *(key.lower() for key in STATIC_VALUES),
)


def configure():
    stream = f'CREATE STREAM neuronStream () WITH (TYPE="mqtt", DATASOURCE="{TOPIC}", FORMAT="json")'
    rule = {
        "id": RULE, "sql": Path(__file__).with_name("rule.sql").read_text(),
        "actions": [{"sql": {"url": os.environ["PGURL"], "table": "plc_messages",
                             "fields": COLUMNS}}],
    }
    for endpoint, body in [("streams", {"sql": stream}), ("rules", rule)]:
        request = Request(f"http://127.0.0.1:9081/{endpoint}", data=json.dumps(body).encode(),
                          headers={"Content-Type": "application/json"})
        try:
            with urlopen(request, timeout=10) as response:
                print(response.read().decode())
        except HTTPError as err:
            raise RuntimeError(err.read().decode()) from err


def sample(device, timestamp, scan, high, work_date):
    values = dict(STATIC_VALUES, STATION_NO=f"ST-{device:05}", MACHINE_NO=f"MC-{device:05}",
                  MODEL_NO=f"2ZR-FE{scan:02}", Parts_NO=1233 + scan, WORK_DATE=work_date,
                  M1651=int(high), M1641=0, M1661=0)
    return {"timestamp": timestamp, "node": f"plc-{device:05}", "group": "scan",
            "values": values, "errors": {}, "metas": {}}


def expected_row(message):
    fields = {key.lower(): value for key, value in message["values"].items()}
    fields.update(sample_ts_ms=message["timestamp"], source_node=message["node"],
                  source_group=message["group"])
    return tuple(fields[column] for column in COLUMNS)


def publish(client, message):
    info = client.publish(TOPIC, json.dumps(message), qos=1)
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        raise RuntimeError(f"MQTT publish failed: {info.rc}")
    return info


def wait_for_ack(info):
    info.wait_for_publish(timeout=10)
    if not info.is_published():
        raise TimeoutError("NanoMQ did not acknowledge the publication")


def marker(client, cursor, timestamp, retry=False):
    # A separate partition lets us observe subscription readiness and the end of the stream.
    deadline = time.monotonic() + 30
    next_send = 0
    while time.monotonic() < deadline:
        if time.monotonic() >= next_send:
            for high in (False, True):
                wait_for_ack(publish(client, sample(0, timestamp, 1, high, "20260101000000")))
            next_send = time.monotonic() + 1 if retry else deadline
        cursor.execute("SELECT 1 FROM plc_messages WHERE station_no = 'ST-00000' "
                       "AND sample_ts_ms = %s", (timestamp,))
        if cursor.fetchone():
            return
        time.sleep(0.2)
    raise TimeoutError(f"Marker {timestamp} did not reach PostgreSQL")


def replay(client):
    expected = Counter()
    start_ms = time.time_ns() // 1_000_000
    # Tick zero is low. Each device sees this schedule shifted by up to three ticks.
    edges = {1 + n * TICKS // SCANS: n + 1 for n in range(SCANS)}
    last_scan = {}
    start = time.monotonic()
    for tick in range(TICKS):
        time.sleep(max(0, start + tick * TICK_MS / 1000 - time.monotonic()))
        batch = []
        for device in range(1, DEVICES + 1):
            local_tick = tick - device % 4
            if local_tick in edges:
                last_scan[device] = edges[local_tick], tick
            scan, edge_tick = last_scan.get(device, (0, -1))
            # Alternate a one-sample pulse with a two-sample plateau.
            high = scan > 0 and tick - edge_tick < 1 + scan % 2
            work_ms = start_ms + max(0, edge_tick) * TICK_MS
            work_date = datetime.fromtimestamp(work_ms / 1000, timezone.utc).strftime("%Y%m%d%H%M%S")
            message = sample(device, start_ms + tick * TICK_MS, scan, high, work_date)
            if tick == edge_tick:
                expected[expected_row(message)] += 1
            batch.append(publish(client, message))
        for info in batch:
            wait_for_ack(info)
    elapsed = time.monotonic() - start
    if sum(expected.values()) != DEVICES * SCANS:
        raise AssertionError("Generated workload does not contain the required number of scans")
    return expected, elapsed


def reconcile(cursor, expected, elapsed):
    cursor.execute(f"SELECT {', '.join(COLUMNS)} FROM plc_messages "
                   "WHERE station_no IS DISTINCT FROM 'ST-00000'")
    actual = Counter(cursor.fetchall())
    missing, extra = expected - actual, actual - expected
    counts = {
        "published": TICKS * DEVICES, "publish_seconds": round(elapsed, 2),
        "messages_per_second": round(TICKS * DEVICES / elapsed, 1),
        "expected_rows": sum(expected.values()), "stored_rows": sum(actual.values()),
        "missing_rows": sum(missing.values()), "unexpected_rows": sum(extra.values()),
        "duplicate_rows": sum(count - 1 for count in actual.values() if count > 1),
    }
    report = dict(counts, columns=COLUMNS, missing_examples=missing.most_common(5),
                  unexpected_examples=extra.most_common(5))
    Path("sanling-result.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report))
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            print("### Sanling MQTT to PostgreSQL\n\n| Metric | Value |\n|---|---:|", file=summary)
            for key, value in counts.items():
                print(f"| {key} | {value} |", file=summary)
    if missing or extra:
        raise AssertionError("PostgreSQL rows differ from the expected scans")


def main():
    configure()
    client = mqtt.Client(client_id="sanling-replay")
    client.connect("127.0.0.1", 1883)
    client.loop_start()
    try:
        with psycopg2.connect(os.environ["PGURL"]) as db, db.cursor() as cursor:
            db.autocommit = True
            marker(client, cursor, 1, retry=True)
            expected, elapsed = replay(client)
            marker(client, cursor, 2)
            reconcile(cursor, expected, elapsed)
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
