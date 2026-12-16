# SPDX-License-Identifier: MIT
"""Use CrispLib's nRF24L01+ driver with CircuitPython SPI and DigitalInOut."""

from time import sleep

from nrf24 import NRF24


class _RadioSPI:
    def __init__(self, spi, csn, baudrate):
        self.spi = spi
        self.csn = csn
        self.baudrate = baudrate

    def write_readinto(self, tx, rx):
        if not self.spi.try_lock():
            raise OSError("the nRF24L01+ SPI bus is busy")
        try:
            self.spi.configure(baudrate=self.baudrate, polarity=0, phase=0, bits=8)
            self.csn.value = False
            try:
                self.spi.write_readinto(tx, rx)
            finally:
                self.csn.value = True
        finally:
            self.spi.unlock()


def _sleep_us(microseconds):
    # Round up so the power-up delay and CE pulse meet the radio's minimum.
    sleep(((microseconds + 999) // 1000) / 1000)


def open_radio(spi, csn, ce, *, baudrate=4_000_000, **settings):
    """Return an NRF24 on caller-owned busio.SPI and DigitalInOut objects.

    The adapter configures and locks SPI for each command. A busy bus raises
    OSError. Keyword settings go to NRF24, including an optional sleep_us.
    """
    csn.switch_to_output(value=True)
    ce.switch_to_output(value=False)
    settings.setdefault("sleep_us", _sleep_us)
    # The SPI transaction owns CSN so it can select the radio after locking.
    return NRF24(_RadioSPI(spi, csn, baudrate), lambda _: None,
                 lambda level: setattr(ce, "value", bool(level)), **settings)
