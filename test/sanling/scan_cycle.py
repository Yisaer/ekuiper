"""Run the supplied MC simulator for a finite, observable correctness test."""

import asyncio
import json
import time
from pathlib import Path

import simulator

SCAN_COUNT = 5
SCAN_PERIOD = 3.0
PULSE_MS = 500
OUTPUT = Path("sanling-out")


def snapshot(plc):
    values = {}
    for name, address, length in simulator.FIELDS:
        words = plc.read_words(simulator.ZR, int(address, 16), (length + 1) // 2)
        values[name] = b"".join(word.to_bytes(2, "big") for word in words)[:length].decode("ascii")
    values["Parts_NO"] = plc.read_words(simulator.ZR, 0x34024, 1)[0]
    for bit in (1651, 1661, 1641):
        values[f"M{bit}"] = plc.bits.get(bit, 0)
    return values


async def run():
    simulator.SCAN_PERIOD = SCAN_PERIOD
    plc = simulator.PLC("ST-00001", "MC-00001", PULSE_MS)
    # Seed the registers and hold the signal low while both MQTT subscribers connect.
    plc.scan(time.monotonic())
    plc.bits[1651] = 0
    plc.scans = 0
    server = await asyncio.start_server(lambda r, w: simulator.handle(r, w, plc), "0.0.0.0", 2000)
    async with server:
        while not (OUTPUT / "start").exists():
            await asyncio.sleep(0.1)
        with (OUTPUT / "plc.jsonl").open("w", buffering=1) as ledger:
            while True:
                previous = plc.scans
                plc.tick(time.monotonic())
                if plc.scans != previous:
                    print(json.dumps(snapshot(plc)), file=ledger)
                    if plc.scans == SCAN_COUNT:
                        plc.next_scan = float("inf")
                await asyncio.sleep(simulator.TICK)


if __name__ == "__main__":
    asyncio.run(run())
