# SPDX-License-Identifier: MIT
"""CrispLib nRF24L01+ packet links with fixed or variable lengths."""

DEFAULT_ADDRESS = b"\xa1\xb2\xc3\xd4\xe5"
_DUMMY = b"\xff" * 32
_CONFIG, _EN_AA, _EN_RXADDR, _SETUP_AW, _SETUP_RETR = range(5)
_RF_CH, _RF_SETUP, _STATUS = 5, 6, 7
_OBSERVE_TX, _RPD = 8, 9
_RX_ADDR_P0, _TX_ADDR, _RX_PW_P0 = 0x0A, 0x10, 0x11
_FIFO_STATUS, _DYNPD, _FEATURE = 0x17, 0x1C, 0x1D
_RX_WIDTH, _RX_PAYLOAD, _TX_PAYLOAD = 0x60, 0x61, 0xA0
_ACK_PAYLOAD, _TX_NO_ACK = 0xA8, 0xB0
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
        self._width = 5
        self._rx0 = self._tx_address = bytes(address)
        self._pipe_mask = 1
        self._config = _CRC16 | _POWER_UP
        self._listening = False
        self._tx_running = False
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
        self._write(_CONFIG, self._config)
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

    def _update(self, reg, mask, bits):
        self._write(reg, (self._read(reg) & ~mask) | bits)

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
        self._retries = setup & 15
        self._polls = 20 + (setup & 15) * ((setup >> 4) + 3)

    def _configure_dynamic(self, enabled, ack_payload=False):
        feature = self._read(_FEATURE) & 1
        if enabled:
            feature |= _EN_DPL | (2 if ack_payload else 0)
        pipe = 0x3f if enabled else 0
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
        if self._listening or self._tx_running:
            raise ValueError("stop listening or finish queued transmission before changing the radio")

    def _stop_tx(self):
        self._ce(0)
        self._tx_running = False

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
            self._configure_dynamic(enabled, bool(self._read(_FEATURE) & 2))
            self._flush_payloads()
            self._ready = True

    def set_pipe_auto_ack(self, pipe, enabled=True):
        self._check_standby()
        if not 0 <= pipe <= 5 or (pipe == 0 and not enabled and self._dynamic):
            raise ValueError("invalid ACK pipe configuration")
        mask = 1 << pipe
        self._update(_EN_AA, mask, mask if enabled else 0)
        if pipe == 0:
            self._auto_ack = bool(enabled)

    def set_payload_size(self, size):
        self._check_standby()
        if not isinstance(size, int) or not 1 <= size <= 32:
            raise ValueError("payload size must be 1..32")
        for pipe in range(6):
            self._write(_RX_PW_P0 + pipe, size)
        self._fixed_size = size

    def set_dynamic_ack(self, enabled=True):
        self._check_standby()
        self._update(_FEATURE, 1, int(bool(enabled)))
        if (self._read(_FEATURE) & 1) != int(bool(enabled)):
            raise OSError("nRF24L01+ dynamic ACK configuration readback failed")

    def set_ack_payloads(self, enabled=True):
        self._check_standby()
        if enabled and not self._auto_ack:
            raise ValueError("enable auto-ACK for ACK payloads")
        self._ready = False
        self._configure_dynamic(enabled or self._dynamic, enabled)
        self._flush_payloads()
        self._ready = True

    def write_ack_payload(self, pipe, payload):
        self._check_ready()
        if not 0 <= pipe <= 5 or not isinstance(payload, (bytes, bytearray)) or not 1 <= len(payload) <= 32:
            raise ValueError("use a pipe 0..5 and a payload of 1..32 bytes")
        if not (self._read(_FEATURE) & 2) or not (self._read(_EN_AA) & (1 << pipe)):
            raise ValueError("enable ACK payloads and auto-ACK on this pipe")
        if self._read(_FIFO_STATUS) & 0x20:
            return False
        self._exchange(_ACK_PAYLOAD | pipe, payload)
        return True

    def set_address_width(self, width):
        self._check_standby()
        if not 3 <= width <= 5:
            raise ValueError("address width must be 3..5 bytes")
        self._write(_SETUP_AW, width - 2)
        self._width = width

    def _check_address(self, address):
        if not isinstance(address, (bytes, bytearray)) or len(address) != self._width:
            raise ValueError("address must match the configured width")

    def open_writing_pipe(self, address):
        self._check_standby()
        self._check_address(address)
        self._exchange(0x20 | _TX_ADDR, address)
        self._exchange(0x20 | _RX_ADDR_P0, address)
        self._tx_address = bytes(address)

    def open_reading_pipe(self, pipe, address):
        self._check_standby()
        self._check_address(address)
        if not 0 <= pipe <= 5:
            raise ValueError("receive pipe must be 0..5")
        if pipe == 0:
            self._rx0 = bytes(address)
        else:
            if pipe > 1:
                address = address[:1]
            self._exchange(0x20 | (_RX_ADDR_P0 + pipe), address)
        self._write(_RX_PW_P0 + pipe, self._fixed_size)
        self._pipe_mask |= 1 << pipe

    def close_reading_pipe(self, pipe):
        self._check_standby()
        if not 0 <= pipe <= 5:
            raise ValueError("receive pipe must be 0..5")
        self._pipe_mask &= ~(1 << pipe)

    def set_channel(self, channel):
        self._check_standby()
        if not 0 <= channel <= 125:
            raise ValueError("channel must be 0..125")
        self._write(_RF_CH, channel)

    def set_data_rate(self, bits_per_second):
        self._check_standby()
        if bits_per_second not in (250000, 1000000, 2000000):
            raise ValueError("choose 250000, 1000000 or 2000000 bits per second")
        bits = 0x20 if bits_per_second == 250000 else 8 if bits_per_second == 2000000 else 0
        self._update(_RF_SETUP, 0x28, bits)
        if (self._read(_RF_SETUP) & 0x28) != bits:
            raise OSError("nRF24L01+ data rate readback failed")

    def set_pa_level(self, dbm):
        self._check_standby()
        if dbm not in (-18, -12, -6, 0):
            raise ValueError("choose -18, -12, -6 or 0 dBm")
        self._update(_RF_SETUP, 6, ((dbm + 18) // 6) << 1)

    def set_crc_length(self, bits):
        self._check_standby()
        if bits not in (0, 8, 16) or (not bits and self._read(_EN_AA)):
            raise ValueError("choose 8 or 16 bits, or 0 with auto-ACK disabled")
        self._set_config((self._config & ~_CRC16) | (_CRC16 if bits == 16 else 8 if bits else 0))

    def _set_config(self, value):
        self._write(_CONFIG, value)
        self._config = value

    def power_down(self):
        self._check_ready()
        if self._listening:
            self.listen(False)
        self._stop_tx()
        self._set_config(self._config & ~_POWER_UP)

    def power_up(self):
        self._check_ready()
        if not self._config & _POWER_UP:
            self._set_config(self._config | _POWER_UP)
            self._sleep(5000)

    def retry_count(self):
        self._check_ready()
        return self._read(_OBSERVE_TX) & 15

    def fifo_status(self):
        self._check_ready()
        return self._read(_FIFO_STATUS)

    def flush_tx(self):
        self._check_ready()
        if not self._listening:
            self._stop_tx()
        self._exchange(_FLUSH_TX)

    def flush_rx(self):
        self._check_ready()
        self._exchange(_FLUSH_RX)
        self._write(_STATUS, _RX_DR)

    def mask_irq(self, tx_ok=False, tx_failed=False, rx_ready=False):
        self._check_ready()
        mask = (_TX_DS if tx_ok else 0) | (_MAX_RT if tx_failed else 0) | (_RX_DR if rx_ready else 0)
        self._set_config((self._config & ~0x70) | mask)

    def interrupt_status(self):
        """Return and clear (TX_DS, MAX_RT, RX_DR)."""
        self._check_ready()
        self._exchange(_NOP)
        flags = self._rx[0]
        if self._tx_running and flags & _MAX_RT:
            self._stop_tx()
        self._write(_STATUS, _TX_DS | _MAX_RT | _RX_DR)
        return bool(flags & _TX_DS), bool(flags & _MAX_RT), bool(flags & _RX_DR)

    def test_rpd(self):
        self._check_ready()
        return bool(self._read(_RPD))

    def listen(self, enabled=True):
        """Start receiving, or return to standby for transmission."""
        self._check_ready()
        if not self._config & _POWER_UP:
            raise ValueError("power up before listening")
        self._ready = False
        self._stop_tx()
        if not enabled and self._listening and self._read(_FEATURE) & 2:
            self._exchange(_FLUSH_TX)
        address = self._rx0 if enabled else self._tx_address
        self._exchange(0x20 | _RX_ADDR_P0, address[:self._width])
        self._write(_EN_RXADDR, self._pipe_mask if enabled else self._pipe_mask | 1)
        self._set_config((self._config & ~_PRIM_RX) | (_PRIM_RX if enabled else 0))
        if enabled:
            self._ce(1)
        self._sleep(150)
        self._listening = bool(enabled)
        self._ready = True

    def _check_transmit(self):
        self._check_ready()
        if self._listening or not self._config & _POWER_UP:
            raise ValueError("power up and stop listening before sending")

    def _payload_command(self, payload, no_ack):
        if not isinstance(payload, (bytes, bytearray)) or not 1 <= len(payload) <= 32:
            raise ValueError("payload must be 1..32 bytes")
        if not self._dynamic and len(payload) != self._fixed_size:
            raise ValueError("payload does not match the fixed size")
        if no_ack and not (self._read(_FEATURE) & 1):
            raise ValueError("enable dynamic ACK before sending NO_ACK")
        return _TX_NO_ACK if no_ack else _TX_PAYLOAD

    def queue(self, payload, *, no_ack=False):
        """Stage a packet for start_tx. Return False if the three slots are full."""
        self._check_transmit()
        command = self._payload_command(payload, no_ack)
        if self._read(_FIFO_STATUS) & 0x20:
            return False
        self._exchange(command, payload)
        return True

    def start_tx(self):
        """Start the drain, or retry a failed head entry after MAX_RT."""
        self._check_transmit()
        if self._tx_running:
            return
        empty = self._read(_FIFO_STATUS) & 0x10
        self._write(_STATUS, _TX_DS | _MAX_RT)
        if not empty:
            self._ce(1)
            self._tx_running = True

    def tx_status(self):
        """Return True when drained, False on MAX_RT, or None while queued."""
        self._check_transmit()
        try:
            self._exchange(_NOP)
            failed = self._rx[0] & _MAX_RT
            empty = self._read(_FIFO_STATUS) & 0x10
        except OSError:
            self._stop_tx()
            raise
        if failed or empty:
            self._stop_tx()
            return not failed
        return None

    def tx_standby(self, timeout_us=100000):
        """Wait for a started drain, retaining queued packets on failure.

        Timeout counts 250 µs sleep intervals. The caller can restart the
        drain or discard the remaining packets with abort_tx.
        """
        self._check_transmit()
        if not isinstance(timeout_us, int) or timeout_us < 0:
            raise ValueError("timeout must be a nonnegative number of microseconds")
        try:
            while True:
                result = self.tx_status()
                if result is not None:
                    return result
                if timeout_us == 0:
                    raise OSError("nRF24L01+ TX queue did not drain before timeout")
                step = min(250, timeout_us)
                self._sleep(step)
                timeout_us -= step
        finally:
            if self._tx_running:
                self._stop_tx()

    def abort_tx(self):
        """Stop the drain and discard queued packets and TX flags."""
        self._check_transmit()
        self.flush_tx()
        self._write(_STATUS, _TX_DS | _MAX_RT)

    def send(self, payload, *, no_ack=False):
        """Replace the TX queue and wait for one packet to finish."""
        self._check_transmit()
        command = self._payload_command(payload, no_ack)
        polls = 20 if no_ack else self._polls
        if not no_ack and self._read(_RF_SETUP) & 0x20:
            polls += 6 * self._retries
        self.flush_tx()
        self._write(_STATUS, _TX_DS | _MAX_RT)
        self._exchange(command, payload)
        try:
            self._ce(1)
            self._sleep(15)
        finally:
            self._ce(0)
        for _ in range(polls):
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
        result = self.receive_from(capacity)
        return None if result is None else result[1]

    def receive_from(self, capacity=32):
        """Return (pipe, payload), including ACK data in transmit standby."""
        self._check_ready()
        feature = self._read(_FEATURE)
        if not self._listening and not (feature & 2):
            raise ValueError("start listening before receiving")
        if not isinstance(capacity, int) or capacity < 1:
            raise ValueError("receive capacity must be positive")
        self._exchange(_NOP)
        pipe = (self._rx[0] >> 1) & 7
        if pipe > 5:
            return None
        variable = feature & _EN_DPL and self._read(_DYNPD) & self._read(_EN_AA) & (1 << pipe)
        width = self._read(_RX_WIDTH if variable else _RX_PW_P0 + pipe)
        if not 1 <= width <= 32:
            self._exchange(_FLUSH_RX)
            self._write(_STATUS, _RX_DR)
            raise OSError("nRF24L01+ reported a corrupt payload width")
        if width > capacity:
            raise ValueError("receive capacity too small for %d bytes" % width)
        self._exchange(_RX_PAYLOAD, read=width)
        payload = bytes(self._rx[1:width + 1])
        self._write(_STATUS, _RX_DR)
        return pipe, payload
