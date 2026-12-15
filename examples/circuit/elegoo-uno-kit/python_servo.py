# SPDX-License-Identifier: MIT
"""Copy servo_sg90.py to a Pico running MicroPython or CircuitPython."""

import time
from servo_sg90 import ServoSG90

try:
    from machine import Pin, PWM
except ImportError:
    import board
    import pwmio

    pwm = pwmio.PWMOut(board.GP9, frequency=50, duty_cycle=0)

    def duty(value):
        pwm.duty_cycle = value
else:
    pwm = PWM(Pin(9), freq=50, duty_u16=0)
    duty = pwm.duty_u16

servo = ServoSG90(duty)
try:
    servo.attach()
    time.sleep(1)
    servo.write_angle(45)
    time.sleep(1)
    servo.write_microseconds(1700)
    time.sleep(1)
finally:
    servo.detach()
    pwm.deinit()
