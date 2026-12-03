"""Observe real NeuronEX samples and reconcile each PLC scan with its PostgreSQL row."""

import json
import os
import time
from collections import Counter
from pathlib import Path
from queue import Queue
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import paho.mqtt.client as mqtt
import psycopg2

from configure_neuron import GROUP, NODE, TOPIC
from scan_cycle import OUTPUT, SCAN_COUNT

RULE = "sanling"
COLUMNS = (
    "station_no", "machine_no", "sample_ts_ms", "source_node", "source_group",
    "model_no", "parts_no", "work_date", "product_cd", "shifts_no", "class_no",
    "employee_no", "line_no", "lot_kbn", "status_no", "change_point_h_1",
    "change_point_l_1", "change_point_h_2", "change_point_l_2",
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


def expected_row(message):
    fields = {key.lower(): value for key, value in message["values"].items()}
    fields.update(sample_ts_ms=message["timestamp"], source_node=message["node"],
                  source_group=message["group"])
    return tuple(fields[column] for column in COLUMNS)


def observe(incoming):
    rises = []
    prior = None
    low_since = None
    samples = 0
    started = False
    deadline = time.monotonic() + 60
    with (OUTPUT / "mqtt.jsonl").open("w", buffering=1) as capture:
        while time.monotonic() < deadline:
            message = json.loads(incoming.get(timeout=10))
            print(json.dumps(message), file=capture)
            values = message["values"]
            if message.get("errors") or len(values) != 19:
                if not started:  # The driver may still be connecting.
                    continue
                raise AssertionError(f"Incomplete PLC read: {message}")
            assert message["node"] == NODE and message["group"] == GROUP
            high = values["M1651"]
            assert high in (0, 1)
            if not started:
                if high == 0:
                    (OUTPUT / "start").touch()
                    started = True
            elif high and prior == 0:
                rises.append(message)
                low_since = None
            elif high == 0 and len(rises) >= SCAN_COUNT:
                if low_since is None:
                    low_since = time.monotonic()
                if time.monotonic() - low_since >= 2:
                    return rises, samples + 1
            prior = high
            samples += 1
    raise TimeoutError(f"Captured {len(rises)} rising edges in {samples} complete samples")


def check_registers(messages):
    scans = [json.loads(line) for line in (OUTPUT / "plc.jsonl").read_text().splitlines()]
    assert len(messages) == len(scans) == SCAN_COUNT, (len(messages), len(scans))
    for scan, message in zip(scans, messages):
        # NeuronEX 3.8.1's .H settings in the supplied point table swap each
        # pair of ASCII bytes relative to this simulator. Preserve the wire data.
        expected = {
            name: "".join(value[i:i + 2][::-1] for i in range(0, len(value), 2))
            if isinstance(value, str) else value for name, value in scan.items()
        }
        if message["values"] != expected:
            raise AssertionError(f"PLC to MQTT mismatch: {expected} vs {message['values']}")


def reconcile(cursor, messages, samples):
    expected = Counter(expected_row(message) for message in messages)
    deadline = time.monotonic() + 15
    while True:
        cursor.execute(f"SELECT {', '.join(COLUMNS)} FROM plc_messages")
        actual = Counter(cursor.fetchall())
        if actual == expected or time.monotonic() >= deadline:
            break
        time.sleep(0.2)
    missing, extra = expected - actual, actual - expected
    report = {
        "configured_tags": 19, "mqtt_samples": samples, "plc_scans": SCAN_COUNT,
        "mqtt_rising_edges": len(messages), "stored_rows": sum(actual.values()),
        "missing_rows": sum(missing.values()), "unexpected_rows": sum(extra.values()),
        "duplicate_rows": sum(count - 1 for count in actual.values()),
    }
    print(json.dumps(report))
    (OUTPUT / "result.json").write_text(json.dumps(dict(report, columns=COLUMNS,
        missing_examples=missing.most_common(5), unexpected_examples=extra.most_common(5)), indent=2))
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            print("### Mitsubishi 3E → NeuronEX → NanoMQ → eKuiper → PostgreSQL\n", file=summary)
            print("| Metric | Value |\n|---|---:|", file=summary)
            for key, value in report.items():
                print(f"| {key} | {value} |", file=summary)
    if missing or extra:
        raise AssertionError("PostgreSQL records differ from the observed MQTT rising edges")


def main():
    configure()
    incoming = Queue()
    client = mqtt.Client(client_id="sanling-observer")
    client.on_connect = lambda c, userdata, flags, rc: c.subscribe(TOPIC, qos=1)
    client.on_message = lambda c, userdata, msg: incoming.put(msg.payload)
    client.connect("127.0.0.1", 1883)
    client.loop_start()
    try:
        messages, samples = observe(incoming)
        check_registers(messages)
        with psycopg2.connect(os.environ["PGURL"]) as db, db.cursor() as cursor:
            reconcile(cursor, messages, samples)
    finally:
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()
