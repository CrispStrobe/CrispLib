# SPDX-License-Identifier: MIT
"""Pico GP6 active buzzer, GP5 passive buzzer, GP8 relay driver."""

import time
from timed_outputs import PassiveBuzzer, TimedOutput

try:
    from machine import Pin, PWM
except ImportError:
    import board
    import digitalio
    import pwmio

    def digital(pin):
        output = digitalio.DigitalInOut(pin)
        output.switch_to_output(value=False)

        def write(level):
            output.value = level
        return write

    pwm = pwmio.PWMOut(board.GP5, duty_cycle=0, frequency=1000, variable_frequency=True)
    beep = TimedOutput(digital(board.GP6))
    relay = TimedOutput(digital(board.GP8))

    def set_frequency(hz):
        pwm.frequency = hz

    def set_duty(duty):
        pwm.duty_cycle = duty
else:
    pwm = PWM(Pin(5), freq=1000, duty_u16=0)
    beep = TimedOutput(Pin(6, Pin.OUT, value=0).value)
    relay = TimedOutput(Pin(8, Pin.OUT, value=0).value)
    set_frequency = pwm.freq
    set_duty = pwm.duty_u16

note = PassiveBuzzer(set_frequency, set_duty)
try:
    beep.pulse(150)
    relay.pulse(800)
    note.start(1000, 250)
    while True:
        beep_pending = beep.update()
        note_pending = note.update()
        relay.update()
        if not (beep_pending or note_pending):
            relay.cancel()
            break
        time.sleep(0.001)
finally:
    relay.cancel()
    beep.cancel()
    note.cancel()
    pwm.deinit()
