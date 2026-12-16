# SPDX-License-Identifier: MIT
"""Driver assertions used with the wired bw-board replay."""

import json
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
binding = root / "bindings" / "micropython"
sys.path.insert(0, str(binding if binding.is_dir() else root / "python"))
example = root / "examples" / "circuit" / "nrf24"
sys.path.insert(0, str(example if example.is_dir() else root / "python"))
circuitpython_binding = root / "bindings" / "circuitpython"
sys.path.insert(0, str(circuitpython_binding if circuitpython_binding.is_dir() else root / "python"))
import nrf24_circuitpython
from nrf24 import NRF24
from micropython_network import configure, receive_batch, send_batch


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


class CircuitPythonSPI(Spi):
    locked = False
    configured = False

    def try_lock(self):
        if self.locked:
            return False
        self.locked = True
        return True

    def configure(self, *, baudrate, polarity, phase, bits):
        assert self.locked
        assert request("level", self.number, "csn") is True
        assert (baudrate, polarity, phase, bits) == (4_000_000, 0, 0, 8)
        self.configured = True

    def write_readinto(self, tx, rx):
        assert self.locked and self.configured
        super().write_readinto(tx, rx)

    def unlock(self):
        assert self.locked
        assert request("level", self.number, "csn") is True
        self.locked = self.configured = False


class DigitalOut:
    def __init__(self, number, name):
        self.number = number
        self.name = name

    def switch_to_output(self, *, value):
        self.value = value

    @property
    def value(self):
        return request("level", self.number, self.name)

    @value.setter
    def value(self, level):
        assert isinstance(level, bool)
        request("pin", self.number, self.name, level)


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

# Keep the entire batch after MAX_RT, then retry with a listening peer.
sender.set_auto_ack(retries=2)
batch = (short, long, b"last")
for payload in batch:
    assert sender.queue(payload)
assert not sender.queue(b"full")
assert sender.tx_status() is None
sender.start_tx()
assert sender.tx_standby() is False
assert sender.retry_count() == 2
assert not sender.queue(b"still full")
assert request("level", 0, "ce") is False
receiver.listen()
assert receiver.write_ack_payload(2, b"retry")
sender.start_tx()
assert sender.tx_standby() is True
assert sender.receive_from() == (0, b"retry")
assert [receiver.receive_from() for _ in batch] == [(2, payload) for payload in batch]

# A queued NO_ACK packet leaves the peer's ACK data for the next entry.
assert receiver.write_ack_payload(2, b"queue")
assert sender.queue(short, no_ack=True)
assert sender.queue(long)
sender.start_tx()
assert sender.tx_standby() is True
assert sender.receive_from() == (0, b"queue")
assert sender.receive_from() is None
assert receiver.receive_from() == (2, short)
assert receiver.receive_from() == (2, long)

# A timeout and a bus failure both leave CE low. Abort discards the batch.
assert sender.queue(short)
raises(OSError, sender.tx_standby, 0)
assert sender.fifo_status() & 0x10 == 0
receiver.listen(False)
sender.start_tx()
assert request("level", 0, "ce") is True
send_spi.fail_next = True
raises(OSError, sender.tx_status)
assert request("level", 0, "ce") is False
sender.abort_tx()
assert sender.tx_status() is True
receiver.listen(False)

def check_example(sender, receiver):
    configure(receiver, True)
    configure(sender, False)
    assert send_batch(sender) == (0, b"\x2a\x2b\x2c")
    assert receive_batch(receiver, lambda ms: request("advance", 1000 * ms)) == [
        (2, b"\x0e"), (2, b"\x0f\x01"),
    ]
    assert receiver.receive_from() is None
    receiver.power_down()
    raises(OSError, send_batch, sender)
    assert sender.tx_status() is True
    sender.power_down()
    assert request("level", 0, "ce") is False
    assert request("level", 1, "ce") is False

# Test the packet example with two MicroPython endpoints, then substitute
# CircuitPython's SPI and pin interface on each endpoint in turn.
check_example(make_radio(send_spi, auto_ack=True), make_radio(receive_spi, auto_ack=True))
nrf24_circuitpython.sleep = lambda seconds: request("advance", round(seconds * 1_000_000))
for index in (0, 1):
    bus = CircuitPythonSPI(index)
    csn, ce = DigitalOut(index, "csn"), DigitalOut(index, "ce")
    circuitpython_radio = nrf24_circuitpython.open_radio(bus, csn, ce, auto_ack=True)
    assert not bus.locked and csn.value
    assert bus.try_lock()
    raises(OSError, circuitpython_radio.retry_count)
    assert bus.locked and csn.value
    bus.unlock()
    bus.fail_next = True
    raises(OSError, circuitpython_radio.retry_count)
    assert not bus.locked and csn.value
    if index == 0:
        check_example(circuitpython_radio, make_radio(receive_spi, auto_ack=True))
    else:
        check_example(make_radio(send_spi, auto_ack=True), circuitpython_radio)
    assert not bus.locked and csn.value and not ce.value

if len(sys.argv) > 1:
    sender = make_radio(send_spi, auto_ack=True, dynamic_payloads=True)
    receiver = make_radio(receive_spi, auto_ack=True, dynamic_payloads=True)
    request("avr-arm-receiver")
    assert sender.queue(short)
    assert sender.queue(long)
    sender.start_tx()
    assert sender.tx_standby() is True
    assert request("avr-reports", "receiver", 2) == ["1 14 14", "32 71 102"]
    request("avr-disarm-receiver")
    receiver.listen()
    request("avr-reports", "sender", 2)
    assert receiver.receive() == short
    assert receiver.receive() == long
    assert receiver.receive() is None
    receiver.listen(False)

request("done")
