# SPDX-License-Identifier: MIT
"""Driver assertions used with the wired bw-board replay."""

import json
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
binding = root / "bindings" / "micropython"
sys.path.insert(0, str(binding if binding.is_dir() else root / "python"))
from nrf24 import NRF24


def request(*command):
    print(json.dumps(command), flush=True)
    reply = json.loads(sys.stdin.readline())
    if "error" in reply:
        raise RuntimeError(reply["error"])
    return reply["result"]


class Spi:
    def __init__(self, number):
        self.number = number
        self.corrupt_width = False
        self.fail_next = False
        self.hide_tx_status = False

    def write_readinto(self, tx, rx):
        if self.fail_next:
            self.fail_next = False
            raise OSError("test SPI transport failure")
        rx[:] = bytes(request("spi", self.number, list(tx)))
        if self.corrupt_width and tx[0] == 0x60:
            rx[1] = 33
        if self.hide_tx_status and tx[0] == 0xff:
            rx[0] &= ~0x30


def make_radio(bus, **settings):
    number = bus.number
    return NRF24(bus, lambda value: request("pin", number, "csn", value),
                 lambda value: request("pin", number, "ce", value),
                 sleep_us=lambda microseconds: request("advance", microseconds),
                 **settings)


def raises(expected, operation, *args):
    try:
        operation(*args)
    except expected:
        return
    raise AssertionError("expected " + expected.__name__)


send_spi, receive_spi = Spi(0), Spi(1)
sender = make_radio(send_spi, auto_ack=True, retries=5, retry_delay_us=4000)
receiver = make_radio(receive_spi, auto_ack=True)
short, long = b"\x0e", bytes(range(71, 103))
assert not sender.send(short)
assert request("retry-count", 0) == 5
receiver.listen()
assert receiver.receive() is None
assert sender.send(short)
assert receiver.receive() == short
raises(ValueError, sender.send, long)
raises(ValueError, receiver.set_dynamic_payloads)

receiver.listen(False)
receiver.set_dynamic_payloads()
receiver.listen()
assert not sender.send(short)
assert receiver.receive() is None
sender.set_dynamic_payloads()
raises(ValueError, sender.set_auto_ack, False)
assert sender.send(short)
assert sender.send(long)
assert receiver.receive() == short
raises(ValueError, receiver.receive, 31)
assert receiver.receive() == long
assert receiver.receive() is None

assert sender.send(short)
receive_spi.corrupt_width = True
raises(OSError, receiver.receive)
receive_spi.corrupt_width = False
assert receiver.receive() is None
assert sender.send(long)
assert receiver.receive() == long
receiver.listen(False)

send_spi.fail_next = True
raises(OSError, sender.send, short)
assert request("level", 0, "csn") is True
send_spi.hide_tx_status = True
raises(OSError, sender.send, short)
send_spi.hide_tx_status = False
assert request("level", 0, "ce") is False
sender.set_dynamic_payloads(False)
sender.set_auto_ack(False)
assert sender.send(short)

sender = make_radio(send_spi, auto_ack=True)
receiver = make_radio(receive_spi, auto_ack=True)
parent = b"\x13\x33\x44\x55"
target = b"\x42\x33\x44\x55"
for radio in (sender, receiver):
    radio.set_address_width(4)
    radio.set_channel(42)
    radio.set_data_rate(2000000)
    radio.set_pa_level(-12)
    radio.set_ack_payloads()
sender.open_writing_pipe(target)
sender.set_dynamic_ack()
receiver.open_reading_pipe(1, parent)
receiver.open_reading_pipe(2, target)
receiver.close_reading_pipe(0)
receiver.set_pipe_auto_ack(2)
receiver.listen()
assert receiver.write_ack_payload(2, b"ack")
assert sender.send(short, no_ack=True)
assert sender.receive() is None
assert receiver.receive_from() == (2, short)
assert sender.send(long)
assert sender.receive_from() == (0, b"ack")
assert receiver.receive_from() == (2, long)
assert receiver.test_rpd()
assert sender.retry_count() == 0
receiver.listen(False)
sender.power_down()
raises(ValueError, sender.send, short)
sender.power_up()

if len(sys.argv) > 1:
    sender = make_radio(send_spi, auto_ack=True, dynamic_payloads=True)
    receiver = make_radio(receive_spi, auto_ack=True, dynamic_payloads=True)
    request("avr-arm-receiver")
    assert sender.send(short)
    assert sender.send(long)
    assert request("avr-reports", "receiver", 2) == ["1 14 14", "32 71 102"]
    request("avr-disarm-receiver")
    receiver.listen()
    request("avr-reports", "sender", 2)
    assert receiver.receive() == short
    assert receiver.receive() == long
    assert receiver.receive() is None
    receiver.listen(False)

request("done")
