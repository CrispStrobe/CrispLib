"""HC-SR501 on GP7. Copy pir.py to the board first."""

import sys
import time

from pir import MOTION_END, MOTION_START, Pir

if sys.implementation.name == "circuitpython":
    import board
    import digitalio

    sensor = digitalio.DigitalInOut(board.GP7)
    sensor.direction = digitalio.Direction.INPUT
    led = digitalio.DigitalInOut(board.LED)
    led.switch_to_output(value=False)

    def read_sensor():
        return sensor.value

    def show_motion(motion):
        led.value = motion
else:
    from machine import Pin

    sensor = Pin(7, Pin.IN)
    led = Pin("LED", Pin.OUT)
    led.off()
    read_sensor = sensor.value
    show_motion = led.value

pir = Pir(read_sensor)
announced_ready = False
print("PIR warming up for 60 seconds")
while True:
    event = pir.update()
    show_motion(pir.motion)
    if pir.ready and not announced_ready:
        print("PIR ready")
        announced_ready = True
    if event == MOTION_START:
        print("Motion start")
    elif event == MOTION_END:
        print("Motion end")
    time.sleep(0.01)
