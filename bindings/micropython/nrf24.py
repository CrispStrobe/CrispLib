# SPDX-License-Identifier: MIT
"""CrispLib nRF24L01+ pipe-0 packet link, with fixed or variable lengths."""

DEFAULT_ADDRESS = b"\xa1\xb2\xc3\xd4\xe5"
_DUMMY = b"\xff" * 32
_CONFIG, _EN_AA, _EN_RXADDR, _SETUP_AW, _SETUP_RETR = range(5)
_RF_CH, _RF_SETUP, _STATUS = 5, 6, 7
_RX_ADDR_P0, _TX_ADDR, _RX_PW_P0 = 0x0A, 0x10, 0x11
_FIFO_STATUS, _DYNPD, _FEATURE = 0x17, 0x1C, 0x1D
_RX_WIDTH, _RX_PAYLOAD, _TX_PAYLOAD = 0x60, 0x61, 0xA0
_FLUSH_TX, _FLUSH_RX, _NOP = 0xE1, 0xE2, 0xFF
_RX_DR, _TX_DS, _MAX_RT = 0x40, 0x20, 0x10
_CRC16, _POWER_UP, _PRIM_RX, _EN_DPL = 0x0C, 0x02, 0x01, 0x04


class NRF24:
    """Use initialized SPI (mode 0, MSB first) and CE/CSN level setters.

    The instance owns the radio settings. Use it from one foreground task.
    """

    def __init__(self, spi, csn, ce, *, channel=76, address=DEFAULT_ADDRESS,
                 payload_size=1, auto_ack=False, dynamic_payloads=False,
                 retries=3, retry_delay_us=750, sleep_us=None):
        if not isinstance(channel, int) or not 0 <= channel <= 125:
            raise ValueError("channel must be 0..125")
        if not isinstance(payload_size, int) or not 1 <= payload_size <= 32:
            raise ValueError("payload size must be 1..32")
        if not isinstance(address, (bytes, bytearray)) or len(address) != 5:
            raise ValueError("address must be five bytes in SPI register order")
        retry_setup = self._retry_setup(auto_ack, retries, retry_delay_us)
        if dynamic_payloads and not auto_ack:
            raise ValueError("enable auto-ACK for dynamic payloads")
        if sleep_us is None:
            from time import sleep_us

        self._spi, self._csn, self._ce = spi, csn, ce
        self._sleep = sleep_us
        self._tx = memoryview(bytearray(33))
        self._rx = memoryview(bytearray(33))
        self._fixed_size = payload_size
        self._listening = False
        self._ready = False
        self._csn(1)
        self._ce(0)
        self._sleep(60000)
        self._sleep(40000)
        self._write(_CONFIG, _CRC16)
        self._write(_EN_RXADDR, 1)
        self._write(_SETUP_AW, 3)
        self._write(_RF_CH, channel)
        self._write(_RF_SETUP, 0x06)  # 1 Mbps, 0 dBm
        self._exchange(0x20 | _RX_ADDR_P0, address)
        self._exchange(0x20 | _TX_ADDR, address)
        self._write(_RX_PW_P0, payload_size)
        self._configure_ack(auto_ack, retry_setup)
        self._configure_dynamic(dynamic_payloads)
        self._flush_payloads()
        self._write(_CONFIG, _CRC16 | _POWER_UP)
        if self._read(_RF_CH) != channel or self._read(_SETUP_AW) != 3:
            raise OSError("nRF24L01+ did not respond to initialization")
        self._sleep(5000)
        self._ready = True

    @staticmethod
    def _retry_setup(enabled, retries, delay_us):
        if not isinstance(retries, int) or not 0 <= retries <= 15:
            raise ValueError("retry count must be 0..15")
        if not isinstance(delay_us, int) or not 250 <= delay_us <= 4000 or delay_us % 250:
            raise ValueError("retry delay must be 250..4000 us in steps of 250")
        return (((delay_us // 250 - 1) << 4) | retries) if enabled else 0

    def _exchange(self, opcode, data=b"", read=0):
        size = len(data) + read + 1
        self._tx[0] = opcode
        for index, octet in enumerate(data if data else _DUMMY[:read], 1):
            self._tx[index] = octet
        self._csn(0)
        try:
            self._spi.write_readinto(self._tx[:size], self._rx[:size])
        finally:
            self._csn(1)

    def _write(self, reg, value):
        self._exchange(0x20 | reg, bytes((value,)))

    def _read(self, opcode):
        self._exchange(opcode, read=1)
        return self._rx[1]

    def _flush_payloads(self):
        self._exchange(_FLUSH_TX)
        self._exchange(_FLUSH_RX)
        self._write(_STATUS, _RX_DR | _TX_DS | _MAX_RT)

    def _configure_ack(self, enabled, setup):
        self._write(_SETUP_RETR, setup)
        self._write(_EN_AA, int(bool(enabled)))
        if self._read(_SETUP_RETR) != setup or self._read(_EN_AA) != int(bool(enabled)):
            raise OSError("nRF24L01+ ACK configuration readback failed")
        self._auto_ack = bool(enabled)
        self._polls = 20 + (setup & 15) * ((setup >> 4) + 3)

    def _configure_dynamic(self, enabled):
        feature = _EN_DPL if enabled else 0
        pipe = int(bool(enabled))
        self._write(_FEATURE, feature)
        self._write(_DYNPD, pipe)
        if self._read(_FEATURE) != feature or self._read(_DYNPD) != pipe:
            raise OSError("nRF24L01+ dynamic payload configuration readback failed")
        self._dynamic = bool(enabled)

    def _check_ready(self):
        if not self._ready:
            raise OSError("radio requires reinitialization")

    def _check_standby(self):
        self._check_ready()
        if self._listening:
            raise ValueError("stop listening before changing the radio or sending")

    def set_auto_ack(self, enabled=True, *, retries=3, retry_delay_us=750):
        """Set pipe-0 ACK and retry timing in standby."""
        self._check_standby()
        if not enabled and self._dynamic:
            raise ValueError("disable dynamic payloads before disabling auto-ACK")
        setup = self._retry_setup(enabled, retries, retry_delay_us)
        self._ready = False
        self._configure_ack(enabled, setup)
        self._ready = True

    def set_dynamic_payloads(self, enabled=True):
        """Switch payload mode in standby and discard queued payloads."""
        self._check_standby()
        if enabled and not self._auto_ack:
            raise ValueError("enable auto-ACK for dynamic payloads")
        if bool(enabled) != self._dynamic:
            self._ready = False
            self._configure_dynamic(enabled)
            self._flush_payloads()
            self._ready = True

    def listen(self, enabled=True):
        """Start receiving, or return to standby for transmission."""
        self._check_ready()
        self._ready = False
        self._ce(0)
        self._write(_CONFIG, _CRC16 | _POWER_UP | (_PRIM_RX if enabled else 0))
        if enabled:
            self._ce(1)
        self._sleep(150)
        self._listening = bool(enabled)
        self._ready = True

    def send(self, payload):
        """Return True on TX success, False after MAX_RT, or raise on timeout."""
        self._check_standby()
        if not isinstance(payload, (bytes, bytearray)) or not 1 <= len(payload) <= 32:
            raise ValueError("payload must be 1..32 bytes")
        if not self._dynamic and len(payload) != self._fixed_size:
            raise ValueError("payload does not match the fixed size")
        self._exchange(_FLUSH_TX)
        self._write(_STATUS, _TX_DS | _MAX_RT)
        self._exchange(_TX_PAYLOAD, payload)
        try:
            self._ce(1)
            self._sleep(15)
        finally:
            self._ce(0)
        for _ in range(self._polls):
            self._sleep(250)
            self._exchange(_NOP)
            flags = self._rx[0]
            if flags & _MAX_RT:
                self._exchange(_FLUSH_TX)
                return False
            if flags & _TX_DS:
                self._write(_STATUS, _TX_DS)
                return True
        self._exchange(_FLUSH_TX)
        raise OSError("nRF24L01+ transmit timed out")

    def receive(self, capacity=32):
        """Read a packet, or return None for an empty FIFO.

        A small capacity raises ValueError and leaves the packet queued.
        A corrupt width clears the receive FIFO and raises OSError.
        """
        self._check_ready()
        if not self._listening:
            raise ValueError("start listening before receiving")
        if not isinstance(capacity, int) or capacity < 1:
            raise ValueError("receive capacity must be positive")
        if self._read(_FIFO_STATUS) & 1:
            return None
        width = self._read(_RX_WIDTH) if self._dynamic else self._fixed_size
        if not 1 <= width <= 32:
            self._exchange(_FLUSH_RX)
            self._write(_STATUS, _RX_DR)
            raise OSError("nRF24L01+ reported a corrupt payload width")
        if width > capacity:
            raise ValueError("receive capacity too small for %d bytes" % width)
        self._exchange(_RX_PAYLOAD, read=width)
        payload = bytes(self._rx[1:width + 1])
        self._write(_STATUS, _RX_DR)
        return payload
