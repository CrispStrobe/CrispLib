"""Pico wiring for the ELEGOO modules. Copy bindings/micropython/uno_kit.py first."""
from machine import I2C, Pin
from time import sleep_ms
from dht import DHT11
from uno_kit import DS1307, HC_SR04, ShiftRegister595, Stepper28BYJ48

clock = DS1307(I2C(0, sda=Pin(0), scl=Pin(1), freq=100000))
sonar = HC_SR04(2, 3)
motor = Stepper28BYJ48(4, 5, 6, 7)
lights = ShiftRegister595(8, 9, 10)
climate = DHT11(Pin(15))

# Set this only when commissioning the clock. Weekday example uses Sunday = 1.
# clock.adjust(2026, 12, 15, 12, 0, 0, 3)
motor.move_to(512)
try:
    while motor.moving:
        motor.run()
        sleep_ms(1)
finally:
    motor.release()

while True:
    distance = sonar.distance_cm()
    lights.write_pin(0, distance is not None and distance < 25)
    climate.measure()
    print(clock.now() if clock.running else "Set the DS1307 clock", distance,
          climate.temperature(), climate.humidity())
    sleep_ms(2000)
