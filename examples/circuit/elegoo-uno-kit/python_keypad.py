"""Pico keypad example. Rows GP2–GP5 and columns GP6–GP9."""

import sys
import time

from keypad4x4 import Keypad4x4


def _micro_row(pin, output, input_mode):
    def drive(active):
        if active:
            pin.init(output, value=0)
        else:
            pin.init(input_mode, pull=None)
    return drive


def _circuit_row(pin):
    def drive(active):
        if active:
            pin.switch_to_output(value=False)
        else:
            pin.switch_to_input(pull=None)
    return drive


def report_keys(matrix):
    while True:
        pressed, released, held = matrix.update()
        for event, mask in (("press", pressed), ("release", released), ("hold", held)):
            for label in matrix.labels(mask):
                print(event, label)
        time.sleep(0.01)


def main():
    if sys.implementation.name == "micropython":
        from machine import Pin

        rows = [Pin(number, Pin.IN, pull=None) for number in range(2, 6)]
        columns = [Pin(number, Pin.IN, Pin.PULL_UP) for number in range(6, 10)]
        matrix = Keypad4x4([_micro_row(pin, Pin.OUT, Pin.IN) for pin in rows],
                           [pin.value for pin in columns], settle=lambda: time.sleep_us(3))
        report_keys(matrix)
    else:
        import board
        import digitalio

        pins = []
        try:
            for number in range(2, 10):
                pins.append(digitalio.DigitalInOut(getattr(board, "GP" + str(number))))
            for pin in pins[4:]:
                pin.switch_to_input(pull=digitalio.Pull.UP)
            rows = [_circuit_row(pin) for pin in pins[:4]]
            columns = [lambda pin=pin: pin.value for pin in pins[4:]]
            matrix = Keypad4x4(rows, columns, settle=lambda: time.sleep(0.00001))
            report_keys(matrix)
        finally:
            for pin in pins:
                pin.deinit()


if __name__ == "__main__":
    main()
