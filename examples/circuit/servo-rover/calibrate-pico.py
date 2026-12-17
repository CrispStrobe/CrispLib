# SPDX-License-Identifier: MIT
"""Try one pulse width at a time on an unloaded continuous servo on GP16."""
from machine import Pin, PWM
from time import sleep_ms


def main():
    signal = Pin(16, Pin.OUT, value=0)
    print("GP16 servo calibration. Enter a pulse width in microseconds, or Enter to exit.")
    while True:
        value = input("Pulse (1000–2000 µs, start at 1500): ").strip()
        if not value:
            return
        try:
            pulse_us = int(value)
        except ValueError:
            print("Enter a whole number.")
            continue
        if not 1000 <= pulse_us <= 2000:
            print("Use a pulse width from 1000 to 2000 µs.")
            continue
        pwm = PWM(signal, freq=50, duty_ns=pulse_us * 1000)
        try:
            sleep_ms(1000)
        finally:
            pwm.deinit()
            signal.init(Pin.OUT, value=0)


if __name__ == "__main__":
    main()
