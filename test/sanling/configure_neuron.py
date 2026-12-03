"""Configure the material's Mitsubishi 3E scan group and its MQTT subscription."""

import csv
import json
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

NODE = "plc-00001"
GROUP = "scan"
APP = "scan-mqtt"
TOPIC = "test/sanling/scan"
POINTS = Path(__file__).with_name("mitsubishi_points.csv")


def request(path, body, token=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(os.environ.get("NEURON_URL", "http://127.0.0.1:8085") + path,
                  data=json.dumps(body).encode(), headers=headers)
    try:
        with urlopen(req, timeout=10) as response:
            result = json.load(response)
    except HTTPError as exc:
        raise RuntimeError(f"{path}: HTTP {exc.code}: {exc.read().decode()}") from exc
    if result.get("error", 0):
        raise RuntimeError(f"{path}: {result['error']}")
    return result


def configure():
    token = request("/api/login", {"name": "admin", "pass": "0000"})["token"]

    def post(path, **body):
        return request("/api/neuron/" + path, body, token)

    post("node", name=NODE, plugin="Mitsubishi 3E")
    post("node/setting", node=NODE, params={"transport_mode": 0, "host": os.environ["PLC_IP"],
                                            "port": 2000, "timeout": 1500})
    with POINTS.open(encoding="utf-8-sig", newline="") as points:
        rows = list(csv.DictReader(points))
    post("group", node=NODE, group=GROUP, interval=int(rows[0]["interval"]))
    types = {"STRING": 13, "UINT16": 4, "BIT": 11}
    attributes = {"Read": 1, "Read Write": 3}
    tags = [
        {"name": r["name"], "address": r["address"], "attribute": attributes[r["attribute"]],
         "type": types[r["type"]], "decimal": int(r["decimal"]), "precision": int(r["precision"])}
        for r in rows
    ]
    for start in range(0, len(tags), 10):
        post("tags", node=NODE, group=GROUP, tags=tags[start:start + 10])
    post("node", name=APP, plugin="MQTT")
    post("node/setting", node=APP, params={
        "client-id": APP, "version": 4, "qos": 1, "format": 0, "upload_err": True,
        "host": "nanomq", "port": 1883, "ssl": False, "offline-cache": False,
        "write-req-topic": APP + "/write/req", "write-resp-topic": APP + "/write/resp",
    })
    post("subscribe", app=APP, driver=NODE, group=GROUP, params={"topic": TOPIC})


if __name__ == "__main__":
    configure()
