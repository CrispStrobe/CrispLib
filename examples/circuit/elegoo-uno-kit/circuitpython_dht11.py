"""Pico DHT11 example on GP15 with Adafruit's CircuitPython DHT library."""

import time

import adafruit_dht
import board


def main():
    sensor = adafruit_dht.DHT11(board.GP15)
    try:
        time.sleep(2)
        while True:
            try:
                temperature = sensor.temperature
                humidity = sensor.humidity
            except RuntimeError as error:
                print("DHT11 read failed:", error)
            else:
                print("Temperature:", temperature, "C  Humidity:", humidity, "%RH")
            time.sleep(2)
    finally:
        sensor.exit()


if __name__ == "__main__":
    main()
