# SPDX-License-Identifier: MIT
"""Original Pico with MicroPython 1.26. Connect the IR LED circuit to GP3."""

from machine import Pin
from rp2 import DMA, PIO, StateMachine, asm_pio
from time import sleep_ms, sleep_us

from ir_nec import CARRIER_HZ, carrier_words, encode, encode_repeat


@asm_pio(out_init=PIO.OUT_LOW, out_shiftdir=PIO.SHIFT_LEFT, autopull=True)
def output_bits():
    out(pins, 1)


def main():
    frames = (
        carrier_words(encode(0x00, 0x45)),
        carrier_words(encode_repeat()),
        carrier_words(encode(0x1234, 0xa5, extended=True)),
    )
    pin = Pin(3)
    dma = DMA()
    state_machine = None

    def send(words):
        # DREQ 0 is the TX FIFO of PIO0 state machine 0.
        config = dma.pack_ctrl(size=2, inc_read=True, inc_write=False, treq_sel=0, bswap=False)
        dma.config(read=words, write=state_machine, count=len(words), ctrl=config, trigger=True)
        while dma.active() or state_machine.tx_fifo():
            sleep_us(10)
        # One word can still be in the output shift register. It is all zeros.
        sleep_us(300)

    try:
        state_machine = StateMachine(0, output_bits, freq=3 * CARRIER_HZ, out_base=pin)
        state_machine.active(1)
        send(frames[0])
        sleep_ms(42)
        send(frames[1])
        sleep_ms(100)
        send(frames[2])
    finally:
        dma.close()
        if state_machine is not None:
            state_machine.active(0)
        pin.init(Pin.OUT, value=0)


main()
