#!/usr/bin/env python3
"""A small Q-series MC 3E binary TCP simulator for the configured point set."""
import asyncio
import logging
import os
import struct
import time
from datetime import datetime

LOG = logging.getLogger("plc")
ZR = 0xB0
M = 0x90
MAX_ADDRESS = 0xFFFFFF
SCAN_PERIOD = 60 / 84
TICK = 0.020
ZR_COMPAT_START = 0x4000
ZR_COMPAT_END = 0x4055
ZR_COMPAT_OFFSET = 0x30000

# ZR addresses are hexadecimal in MC protocol.
FIELDS = (
    ("PRODUCT_CD", "34000", 18),
    ("MODEL_NO", "34010", 8),
    ("SHIFTS_NO", "34015", 2),
    ("CLASS_NO", "34017", 2),
    ("EMPLOYEE_NO", "34019", 8),
    ("WORK_DATE", "34025", 14),
    ("LINE_NO", "34033", 2),
    ("CHANGE_POINT_H_1", "34035", 2),
    ("CHANGE_POINT_L_1", "34037", 2),
    ("CHANGE_POINT_H_2", "34039", 2),
    ("CHANGE_POINT_L_2", "34041", 2),
    ("LOT_KBN", "34043", 2),
    ("MACHINE_NO", "34045", 8),
    ("STATION_NO", "34050", 8),
    ("STATUS_NO", "34055", 2),
)


class ProtocolError(Exception):
    pass


class PLC:
    def __init__(self, station, machine, pulse_ms=100):
        for name, value in (("STATION_NO", station), ("MACHINE_NO", machine)):
            try:
                encoded = value.encode("ascii")
            except UnicodeEncodeError as exc:
                raise ValueError(f"{name} must be ASCII") from exc
            if not encoded or len(encoded) > 8:
                raise ValueError(f"{name} must contain 1 to 8 ASCII characters")
        if not 20 <= pulse_ms <= int((SCAN_PERIOD - 2 * TICK) * 1000):
            raise ValueError("PULSE_MS must be between 20 and 674")
        self.station, self.machine = station, machine
        self.pulse_seconds = pulse_ms / 1000
        self.words = {}
        self.bits = {}
        self.scans = 0
        self.started = None
        self.next_scan = None
        self.pulse_end = None

    def put_string(self, address, length, value):
        raw = value.encode("ascii")
        if len(raw) > length:
            raise ValueError("string exceeds point length")
        raw = raw.ljust(length, b"\x00")
        if len(raw) % 2:
            raw += b"\x00"
        for i in range(0, len(raw), 2):
            self.words[int(address, 16) + i // 2] = int.from_bytes(raw[i:i + 2], "big")

    def scan(self, now):
        n = self.scans
        values = {
            "PRODUCT_CD": f"04465-02220-A1-{(12 + n // 84) % 1000:03d}",
            "MODEL_NO": f"2ZR-FE{n % 84 + 1:02d}",
            "SHIFTS_NO": "01", "CLASS_NO": "02", "EMPLOYEE_NO": "10012345",
            "WORK_DATE": datetime.now().strftime("%Y%m%d%H%M%S"),
            "LINE_NO": "03", "CHANGE_POINT_H_1": "08", "CHANGE_POINT_L_1": "30",
            "CHANGE_POINT_H_2": "20", "CHANGE_POINT_L_2": "00", "LOT_KBN": "01",
            "MACHINE_NO": self.machine, "STATION_NO": self.station, "STATUS_NO": "01",
        }
        for name, address, length in FIELDS:
            self.put_string(address, length, values[name])
        self.words[int("34024", 16)] = 1234 + n % 84
        self.bits[1651] = 1
        self.pulse_end = now + self.pulse_seconds
        self.scans += 1

    def tick(self, now):
        if self.started is None:
            self.started = now
            self.next_scan = now
        if self.pulse_end is not None and now >= self.pulse_end:
            self.bits[1651] = 0
            self.pulse_end = None
        if now >= self.next_scan:
            self.scan(now)
            self.next_scan = self.started + self.scans * SCAN_PERIOD
            if self.next_scan <= now:
                LOG.warning("Simulation is behind schedule; resynchronizing without replaying missed scans")
                self.started = now - (self.scans - 1) * SCAN_PERIOD
                self.next_scan = now + SCAN_PERIOD

    def read_words(self, code, address, count):
        check_range(code, address, count, False)
        if code == ZR:
            return [self.words.get(zr_address(address + i), 0) for i in range(count)]
        return [sum(self.bits.get(address + i * 16 + bit, 0) << bit
                    for bit in range(16)) for i in range(count)]

    def write_words(self, code, address, values):
        check_range(code, address, len(values), False)
        if code == ZR:
            self.words.update((zr_address(address + i), value) for i, value in enumerate(values))
        else:
            for i, value in enumerate(values):
                for bit in range(16):
                    self.bits[address + i * 16 + bit] = (value >> bit) & 1


def zr_address(address):
    if ZR_COMPAT_START <= address <= ZR_COMPAT_END:
        return address + ZR_COMPAT_OFFSET
    return address


def check_range(code, address, count, bit_units):
    if code not in (ZR, M) or (bit_units and code != M):
        raise ProtocolError("unsupported device or unit")
    if not 1 <= count <= 960 or address + count * (16 if code == M and not bit_units else 1) - 1 > MAX_ADDRESS:
        raise ProtocolError("invalid device range")


def device(data):
    if len(data) != 4:
        raise ProtocolError("invalid device")
    return data[3], int.from_bytes(data[:3], "little")


def execute(plc, request):
    if len(request) < 6:
        raise ProtocolError("short request")
    command, sub = struct.unpack_from("<HH", request, 2)
    body = request[6:]
    if command in (0x0401, 0x1401) and sub in (0, 1):
        if len(body) < 6:
            raise ProtocolError("short batch request")
        code, address = device(body[:4])
        count = int.from_bytes(body[4:6], "little")
        check_range(code, address, count, sub == 1)
        data = body[6:]
        if command == 0x0401:
            if data:
                raise ProtocolError("unexpected batch read data")
            if sub == 0:
                return b"".join(struct.pack("<H", v) for v in plc.read_words(code, address, count))
            bits = [plc.bits.get(address + i, 0) for i in range(count)]
            return bytes((bits[i] << 4) | (bits[i + 1] if i + 1 < count else 0)
                         for i in range(0, count, 2))
        if sub == 0:
            if len(data) != count * 2:
                raise ProtocolError("invalid word write length")
            plc.write_words(code, address, struct.unpack(f"<{count}H", data))
        else:
            if len(data) != (count + 1) // 2:
                raise ProtocolError("invalid bit write length")
            values = [(data[i // 2] >> (4 if i % 2 == 0 else 0)) & 15 for i in range(count)]
            if any(value not in (0, 1) for value in values):
                raise ProtocolError("invalid bit value")
            plc.bits.update((address + i, value) for i, value in enumerate(values))
        return b""
    if command == 0x0403 and sub == 0:
        if len(body) < 2:
            raise ProtocolError("short random read")
        words, dwords = body[:2]
        if not words + dwords or len(body) != 2 + 4 * (words + dwords):
            raise ProtocolError("invalid random read length")
        out = []
        for i in range(words + dwords):
            code, address = device(body[2 + 4 * i:6 + 4 * i])
            out.extend(plc.read_words(code, address, 1 if i < words else 2))
        return b"".join(struct.pack("<H", value) for value in out)
    if command == 0x1402 and sub == 1:
        if not body or not body[0] or len(body) != 1 + body[0] * 5:
            raise ProtocolError("invalid random bit write length")
        changes = []
        for i in range(body[0]):
            item = body[1 + i * 5:6 + i * 5]
            code, address = device(item[:4])
            check_range(code, address, 1, True)
            if item[4] not in (0, 1):
                raise ProtocolError("invalid bit value")
            changes.append((address, item[4]))
        plc.bits.update(changes)
        return b""
    if command == 0x1402 and sub == 0:
        if len(body) < 2:
            raise ProtocolError("short random word write")
        words, dwords = body[:2]
        if not words + dwords or len(body) != 2 + words * 6 + dwords * 8:
            raise ProtocolError("invalid random word write length")
        changes = []
        offset = 2
        for i in range(words + dwords):
            code, address = device(body[offset:offset + 4])
            count = 1 if i < words else 2
            check_range(code, address, count, False)
            values = struct.unpack_from(f"<{count}H", body, offset + 4)
            changes.append((code, address, values))
            offset += 4 + count * 2
        for code, address, values in changes:
            plc.write_words(code, address, values)
        return b""
    raise ProtocolError(f"unsupported command {command:04X}/{sub:04X}")


async def handle(reader, writer, plc):
    peer = writer.get_extra_info("peername")
    try:
        while True:
            header = await reader.readexactly(9)
            if header[:2] != b"\x50\x00":
                LOG.warning("Invalid 3E header from %s", peer)
                break
            length = int.from_bytes(header[7:9], "little")
            if not 6 <= length <= 8192:
                LOG.warning("Invalid request length %s from %s", length, peer)
                break
            request = await reader.readexactly(length)
            try:
                data = execute(plc, request)
                result = b"\x00\x00" + data
            except ProtocolError as exc:
                LOG.warning("MC request from %s rejected: %s", peer, exc)
                result = struct.pack("<H", 0xC051)
            writer.write(b"\xd0\x00" + header[2:7] + struct.pack("<H", len(result)) + result)
            await writer.drain()
    except asyncio.IncompleteReadError:
        pass
    except (ConnectionError, OSError) as exc:
        LOG.warning("Connection %s: %s", peer, exc)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            LOG.debug("Connection %s already closed", peer)


async def run():
    plc = PLC(os.getenv("STATION_NO", "ST-00045"), os.getenv("MACHINE_NO", "MC-00123"),
              int(os.getenv("PULSE_MS", "100")))
    port = int(os.getenv("PORT", "2000"))
    server = await asyncio.start_server(lambda r, w: handle(r, w, plc), "0.0.0.0", port)
    LOG.info("Listening on port %d, station=%s machine=%s", port, plc.station, plc.machine)
    async with server:
        while True:
            plc.tick(time.monotonic())
            await asyncio.sleep(TICK)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(run())
