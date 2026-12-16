# SPDX-License-Identifier: MIT
# MicroPython for Raspberry Pi Pico, ESP32, ESP32-S3 and ESP8266.
from machine import Pin, PWM
from sys import platform
from time import sleep_ms

if platform == "esp8266":
    LEFT_PIN, RIGHT_PIN = 4, 5
elif platform == "esp32":
    LEFT_PIN, RIGHT_PIN = 18, 21
else:
    LEFT_PIN, RIGHT_PIN = 16, 17  # Raspberry Pi Pico

LEFT_NEUTRAL_US = 1500
RIGHT_NEUTRAL_US = 1500
FRAME_US = 20000


def pulse_us(channel, width):
    if platform == "esp8266":
        # 512 of 1024 ticks represents half of a 20 ms frame.
        channel.duty((width * 1024 + FRAME_US // 2) // FRAME_US)
    else:
        channel.duty_ns(width * 1000)


left = PWM(Pin(LEFT_PIN), freq=50)
right = None
try:
    pulse_us(left, LEFT_NEUTRAL_US)
    right = PWM(Pin(RIGHT_PIN), freq=50)

    def drive(left_offset, right_offset, milliseconds):
        pulse_us(left, LEFT_NEUTRAL_US + left_offset)
        pulse_us(right, RIGHT_NEUTRAL_US + right_offset)
        sleep_ms(milliseconds)

    drive(0, 0, 500)
    for _ in range(4):
        drive(200, -200, 1000)
        drive(0, 0, 200)
        drive(150, 150, 500)
        drive(0, 0, 200)
finally:
    pulse_us(left, LEFT_NEUTRAL_US)
    if right is not None:
        pulse_us(right, RIGHT_NEUTRAL_US)
    sleep_ms(500)
    left.deinit()
    if right is not None:
        right.deinit()
