"""End-to-end tests without hardware: simulated inverter on a virtual serial port."""

import os
import struct
import threading
import tty
from pathlib import Path
from unittest.mock import Mock

import pytest

from deye2mqtt.modbus_ivg_reader import ModbusIVGReader
from deye2mqtt.modbus_rtu_decoder import crc16_modbus
from deye2mqtt.runner import Runner
from deye2mqtt.settings import Settings

CONFIGS = sorted((Path(__file__).parent.parent / "config").glob("*.yaml"))

UNIT = 7
REGISTERS = {586: 1154, 587: 3734, 588: 79, 590: 0xFFEC, 516: 5, 517: 1}
SENSORS = [
    {"key": "soc", "register": "holding", "address": 588, "type": "u16"},
    {"key": "voltage", "register": "holding", "address": 587, "type": "u16", "scale": 0.1},
    {"key": "power", "register": "holding", "address": 590, "type": "s16", "scale": 10},
    {"key": "temperature", "register": "holding", "address": 586, "type": "u16", "scale": 0.1, "offset": -100},
    {"key": "energy", "register": "holding", "address": 516, "type": "u32", "scale": 0.1, "word_swap": True},
]
EXPECTED = {
    "test/soc": 79,
    "test/voltage": 373.4,
    "test/power": -200,
    "test/temperature": 15.4,
    "test/energy": 6554.1,
}


def frame(body: bytes) -> bytes:
    return body + struct.pack("<H", crc16_modbus(body))


def response(address: int, count: int) -> bytes:
    data = b"".join(struct.pack(">H", REGISTERS.get(address + i, 0)) for i in range(count))
    return frame(bytes([UNIT, 3, len(data)]) + data)


def make_runner(mode: str, port: str = "/dev/null") -> Runner:
    runner = Runner(
        Settings(
            raw={
                "mode": {"type": mode},
                "mqtt": {"host": "localhost", "base_topic": "test"},
                "modbus": {"port": port, "baudrate": 19200, "unit_id": UNIT, "timeout_s": 1},
                "sensors": SENSORS,
            },
            config_path="",
        )
    )
    runner.mqtt._client = Mock()  # no broker needed, records what would be sent
    return runner


def published(runner: Runner) -> dict[str, float]:
    messages = {c.args[0]: c.args[1] for c in runner.mqtt._client.publish.call_args_list}
    return {t: float(v) for t, v in messages.items() if t.rsplit("/", 1)[-1] != "status"}


@pytest.fixture
def inverter():
    """Modbus RTU slave that answers read-holding requests for UNIT."""
    master, slave = os.openpty()
    tty.setraw(master)
    tty.setraw(slave)

    def serve():
        buf = b""
        while True:
            try:
                buf += os.read(master, 256)
            except OSError:
                return
            while len(buf) >= 8:
                request, buf = buf[:8], buf[8:]
                if request[:2] == bytes([UNIT, 3]) and frame(request[:6]) == request:
                    os.write(master, response(*struct.unpack(">HH", request[2:6])))

    threading.Thread(target=serve, daemon=True).start()
    yield os.ttyname(slave)
    os.close(slave)


@pytest.mark.parametrize("path", CONFIGS, ids=lambda p: p.name)
def test_example_configs_load(path):
    settings = Settings.load(str(path))
    runner = Runner(settings)
    assert runner.mode == settings.raw["mode"]["type"]
    assert len(runner._sensors) == len(settings.sensors)


def test_polling_publishes_values(inverter):
    runner = make_runner("polling", inverter)
    assert (runner.modbus.baudrate, runner.modbus.timeout) == (19200, 1)
    assert runner.modbus.connect()
    try:
        runner.poll_once(runner._iter_sensors())
    finally:
        runner.modbus.close()
    assert published(runner) == pytest.approx(EXPECTED)


def test_ivg_reader_publishes_values():
    runner = make_runner("ivg_reader")
    assert runner.modbus is None  # must never send on the bus
    runner.reader = ModbusIVGReader(runner.settings.modbus, unit_id=UNIT)
    for address, count in ((586, 5), (516, 2)):
        request = frame(struct.pack(">BBHH", UNIT, 3, address, count))
        runner.reader._consume_stream(request + response(address, count))
    runner.publish_reader_once(runner._iter_sensors())
    assert published(runner) == pytest.approx(EXPECTED)
