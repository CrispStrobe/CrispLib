"""QMI8658C readings on Raspberry Pi Pico MicroPython or CircuitPython."""
import sys
import time
from uno_kit import QMI8658C

if sys.implementation.name == "circuitpython":
    import board
    import busio
    i2c = busio.I2C(board.GP1, board.GP0, frequency=100000)
else:
    from machine import I2C, Pin
    i2c = I2C(0, sda=Pin(0), scl=Pin(1), freq=100000)

imu = QMI8658C(i2c)
try:
    while True:
        sample = imu.read()
        if sample is not None:
            acceleration, gyro, temperature = sample
            print("g:", acceleration, "deg/s:", gyro, "die C:", temperature)
        time.sleep(0.05)
finally:
    imu.close()
