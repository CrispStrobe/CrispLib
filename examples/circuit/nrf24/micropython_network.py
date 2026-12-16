# SPDX-License-Identifier: MIT
"""Replay the Brickwright RF24 packet queue on two MicroPython boards."""

from nrf24 import NRF24

BOARD = "pico"     # "pico" or "esp32" (original ESP32)
RECEIVER = False   # True on the board started first

# SPI bus, SCK, MOSI, MISO, CSN, CE
PINS = {
    "pico": (0, 18, 19, 16, 17, 20),
    "esp32": (2, 18, 23, 19, 5, 16),
}
PIPE1 = b"\x13\x33\x44\x55"
PIPE2 = b"\x42\x33\x44\x55"
ACK = b"\x2a\x2b\x2c"
FIRST = b"\x0e"
SECOND = b"\x0f\x01"


def open_radio(board):
    from machine import Pin, SPI

    bus, sck, mosi, miso, csn, ce = PINS[board]
    spi = SPI(bus, baudrate=4_000_000, polarity=0, phase=0, bits=8,
              firstbit=SPI.MSB, sck=Pin(sck), mosi=Pin(mosi), miso=Pin(miso))
    select = Pin(csn, Pin.OUT, value=1)
    enable = Pin(ce, Pin.OUT, value=0)
    return NRF24(spi, select.value, enable.value, channel=76, auto_ack=True)


def configure(radio, receiver):
    radio.set_address_width(4)
    radio.set_ack_payloads()
    if receiver:
        radio.close_reading_pipe(0)
        radio.open_reading_pipe(1, PIPE1)
        radio.open_reading_pipe(2, PIPE2)
        radio.set_pipe_auto_ack(2)
        if not radio.write_ack_payload(2, ACK):
            raise OSError("receiver could not queue its ACK payload")
        radio.listen()
    else:
        radio.open_writing_pipe(PIPE2)
        radio.set_dynamic_ack()


def send_batch(radio):
    try:
        if not radio.queue(FIRST) or not radio.queue(SECOND, no_ack=True):
            raise OSError("sender could not stage both packets")
        radio.start_tx()
        if not radio.tx_standby():
            raise OSError("no ACK from the receiver; start the receiver first")
        reply = radio.receive_from()
        if reply != (0, ACK) or radio.receive_from() is not None:
            raise OSError("unexpected ACK payload")
        return reply
    finally:
        radio.abort_tx()


def receive_batch(radio, sleep_ms):
    packets = []
    for _ in range(3000):
        packet = radio.receive_from()
        if packet is not None:
            expected = FIRST if not packets else SECOND
            if packet != (2, expected):
                raise OSError("unexpected packet on the receiver")
            packets.append(packet)
            if len(packets) == 2:
                return packets
        sleep_ms(10)
    raise OSError("receiver timed out waiting for the two packets")


def packet_hex(payload):
    return "".join("%02X" % byte for byte in payload)


def run(radio, receiver, sleep_ms):
    try:
        configure(radio, receiver)
        if receiver:
            print("Ready on pipe 2")
            for pipe, payload in receive_batch(radio, sleep_ms):
                print("RX", pipe, packet_hex(payload))
        else:
            _, reply = send_batch(radio)
            print("ACK", packet_hex(reply))
    finally:
        radio.power_down()


def main():
    from time import sleep_ms

    run(open_radio(BOARD), RECEIVER, sleep_ms)


if __name__ == "__main__":
    main()
