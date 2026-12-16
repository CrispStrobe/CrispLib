# SPDX-License-Identifier: MIT
"""Use the same file on a Pico or an original ESP32 and choose its role."""

from machine import Pin, SPI
from time import sleep_ms

from nrf24 import NRF24

BOARD = "pico"       # "pico" or "esp32"
RECEIVER = False     # True on the other board
DYNAMIC = True       # False on both boards to use fixed one-byte packets
QUEUED = False       # True on the sender to send a batch of three


def open_radio():
    if BOARD == "pico":
        bus, sck, mosi, miso, csn, ce = 0, 18, 19, 16, 17, 20
    elif BOARD == "esp32":
        bus, sck, mosi, miso, csn, ce = 2, 18, 23, 19, 25, 27
    else:
        raise ValueError("choose pico or esp32")
    spi = SPI(bus, baudrate=4_000_000, polarity=0, phase=0, bits=8,
              firstbit=SPI.MSB, sck=Pin(sck), mosi=Pin(mosi), miso=Pin(miso))
    select_pin = Pin(csn, Pin.OUT, value=1)
    enable_pin = Pin(ce, Pin.OUT, value=0)
    return NRF24(spi, select_pin.value, enable_pin.value, auto_ack=True,
                 dynamic_payloads=DYNAMIC)


def main():
    radio = open_radio()
    radio.listen(RECEIVER)
    packets = (b"\x0e", bytes(range(71, 103))) if DYNAMIC else (b"\x0e",)
    index = 0
    try:
        while True:
            if RECEIVER:
                packet = radio.receive()
                if packet is not None:
                    print(len(packet), packet[0], packet[-1])
                sleep_ms(10)
            elif QUEUED:
                for offset in range(3):
                    packet = packets[(index + offset) % len(packets)]
                    if not radio.queue(packet):
                        raise RuntimeError("TX queue was unexpectedly full")
                radio.start_tx()
                if radio.tx_standby():
                    print("Acknowledged 3 queued packets")
                    index = (index + 3) % len(packets)
                else:
                    radio.abort_tx()
                    print("Batch acknowledgement failed")
                sleep_ms(100)
            else:
                packet = packets[index]
                if radio.send(packet):
                    print("Acknowledged", len(packet))
                    index = (index + 1) % len(packets)
                else:
                    print("No acknowledgement")
                sleep_ms(100)
    finally:
        if not RECEIVER and QUEUED:
            radio.abort_tx()
        radio.listen(False)


main()
