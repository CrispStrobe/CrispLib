# CrispLib

CrispLib is a collection of small libraries for checksums, integer math, data
formats, and hardware peripherals. Use the C89 modules in desktop programs
or firmware, or use the language bindings in Pascal, Cowgol, BASIC, Logo, and
CrispWright. Most software modules also have standalone Pascal implementations.

## Try a checksum in C

From the repository root, save this as `example.c`. It computes the
CRC-16/CCITT-FALSE checksum of three bytes.

```c
#include <stdio.h>
#include <crisp/crc16.h>

int main(void)
{
    const cl_u8 data[] = {0x00, 0x80, 0xff};
    cl_u16 checksum;

    if (cl_crc16(data, sizeof data, &checksum) != CL_OK)
        return 1;
    printf("CRC-16: %04x\n", (unsigned)checksum);
    return 0;
}
```

```sh
cc -std=c89 -pedantic-errors -Iinclude example.c c/core/crc16.c -o example
./example
```

This prints `CRC-16: c9f4`. For incremental checksums and other language
examples, see the [CRC-16 API](docs/crc16.md).

## Find a software module

| What you need | API guides |
| --- | --- |
| Checksums | [CRC-8](docs/crc8.md), [CRC-16](docs/crc16.md) |
| Search and sort | [Binary search](docs/search.md), [Range sort](docs/sort.md) |
| Integer math | [Ceiling division](docs/ceildiv.md), [Integer square root](docs/isqrt.md), [GCD](docs/gcd.md), [Population count](docs/popcount16.md), [Q8.8 fixed point](docs/q8.md) |
| Dates and pseudorandom numbers | [Calendar](docs/calendar.md), [PRNG](docs/prng.md) |
| Byte and text formats | [Hex decode](docs/hex.md) and [encode](docs/hex_encode.md), [Base64 decode](docs/base64.md) and [encode](docs/base64_encode.md), [Packed BCD](docs/bcd_decode.md), [JSON](docs/json.md), [INI](docs/ini.md) |

The API guides include function signatures, input limits, and examples.
For compiler setup and a complete program, start with the guide for your language.

- [ACK Pascal, Modula-2, and ACK BASIC](docs/ack-crc16.md)
- [Cowgol](docs/cowgol.md)
- [CrispBASIC and CrispLogo](docs/basic-logo.md)
- [JavaScript and Python in CrispWright](docs/brickwright.md)

## Circuit peripheral libraries

In [CrispWright](https://github.com/CrispStrobe/crispwright), open **Circuit →
Examples**, search for a device such as **SSD1306** or **L293D**, choose a board
and language, then run the example. The example opens with a wired circuit and
a program you can try in the simulator.

<!-- circuit-device-reference:start -->

| Devices | Reference pages |
| --- | --- |
| GPIO and input | [Buttons and GPIO](docs/circuit-api/gpio.md), [LED PWM](docs/circuit-api/led-pwm.md), [4×4 keypad](docs/circuit-api/keypad-4x4.md), [PCF8574 GPIO expander](docs/circuit-api/pcf8574.md), [MCP23017 GPIO expander](docs/circuit-api/mcp23017.md) |
| Shift registers | [74HC595 output](docs/circuit-api/74hc595.md), [74HC165 input](docs/circuit-api/74hc165.md) |
| Motors | [L293D motor driver](docs/circuit-api/l293d.md), [RC servo](docs/circuit-api/servo.md) |
| Displays | [HD44780 LCD](docs/circuit-api/hd44780.md), [MAX7219 LED matrix](docs/circuit-api/max7219.md), [Seven-segment digit](docs/circuit-api/seven-segment.md), [SSD1306 OLED](docs/circuit-api/ssd1306.md), [SH1106 OLED](docs/circuit-api/sh1106.md) |
| Clock and storage | [DS3231 real-time clock](docs/circuit-api/ds3231.md), [AT24C02 EEPROM](docs/circuit-api/at24c02.md), [DS1307 real-time clock](docs/circuit-api/ds1307.md) |
| Analog and power | [MCP3008 ADC](docs/circuit-api/mcp3008.md), [MCP4725 DAC](docs/circuit-api/mcp4725.md), [INA219 shunt and bus monitor](docs/circuit-api/ina219.md) |
| Light and color | [BH1750 light sensor](docs/circuit-api/bh1750.md), [VEML7700 light sensor](docs/circuit-api/veml7700.md), [TCS34725 color sensor](docs/circuit-api/tcs34725.md) |
| Position and motion | [AS5600 angle sensor](docs/circuit-api/as5600.md), [MPU6050 motion sensor](docs/circuit-api/mpu6050.md), [ADXL345 accelerometer](docs/circuit-api/adxl345.md) |
| Environmental sensors | [TMP36 temperature](docs/circuit-api/tmp36.md), [BMP280 pressure and temperature](docs/circuit-api/bmp280.md), [SGP30 raw gas signals](docs/circuit-api/sgp30.md), [DS1621 thermometer](docs/circuit-api/ds1621.md), [SHT3x humidity and temperature](docs/circuit-api/sht3x.md) |
| Radio | [nRF24L01+ 2.4 GHz radio](docs/circuit-api/nrf24.md) |

<!-- circuit-device-reference:end -->

The device references show how to read named measurements such as lux,
angle, acceleration, temperature and pressure. They also show how to read
debounced buttons and keypad events, update individual expander and shift-register
outputs, and inspect bits from a single input capture. The display references
show how to write LCD and OLED text, switch the LCD backlight, clear a matrix,
and light a decimal point. Each page has examples in ACK EM BASIC, CrispBASIC,
CrispLogo, Cowgol and ACK Pascal.

The DS3231 page includes hosted Circuit examples and native STM32 programs
that set the date and time in one call. The AT24C02C page documents page-safe
block transfers in all five hosted languages and caller-owned buffers in native C.

[Language setup and tested quick starts](docs/circuit-api/README.md)

The [portable I²C driver guide](docs/i2c-device-drivers.md) covers DS1307,
MCP23017, DS1621, ADXL345, and SHT3x. It includes the C and CrispBASIC APIs
and examples. Build and replay these devices on
[Uno R3 and classic Nano](reports/atmega328p-extended-i2c-qualification.md),
[Pico and Pico 2](reports/pico-extended-i2c-qualification.md),
[STM32F030 and STM32G030](reports/stm32-extended-i2c-qualification.md), and
[micro:bit V2](reports/microbit-extended-i2c-qualification.md).

- [Choose a board and find build instructions](docs/circuit-platforms.md)
- [Wire and run the shift-register and display workbench](docs/shift-registers-workbench.md)
- [Wire and run the GPIO and motor workbench on ten boards](docs/gpio-motor-workbench.md)
- Run the combined workbenches on Pico or Pico 2. [5 V I²C peripherals](docs/pico-i2c.md) · [SPI and I²C peripherals](docs/pico-spi-sensors.md) · [I²C sensor snapshots](docs/i2c-sensor-snapshots.md#use-the-examples)
- [Run the combined I²C and SPI workbenches on the 65C02](docs/w65c22-i2c-workbenches.md)
- [Run the combined I²C and SPI workbenches on STC89](docs/stc89-i2c-workbenches.md)
- [Practice I²C bus recovery with PCF8574 on ten boards](docs/i2c-bus-recovery.md)
- [Find build records and simulator results for 2,070 native gallery images across all five languages](docs/circuit-platforms.md#native-gallery-build-records)
- [Use two cascaded MAX7219 matrices](docs/circuit-api/max7219.md) on Uno, Nano, Pico, Pico 2, micro:bit V2, STM32F030, or STM32G030. The device page links the wiring, builds, and complete programs in all five languages.
- [Stop an active peripheral on any of the ten native board profiles](docs/circuit-platforms.md#stop-and-restart-a-running-peripheral)
- [Try the combined shift-register, display, and TMP36 example on STC89](docs/stc89-gpio-peripherals.md#combined-digital-and-analog-workbench)
- [Export, rebuild, and reload CrispBASIC firmware](docs/circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

## Contributing

See the [development plan](PLAN.md) for open work, the [module catalog](abi/modules)
for test fixtures, and the [qualification reports](reports) for execution and
resource measurements.

## Licensing

CrispLib's original code is [MIT-licensed](LICENSE). Third-party code and
bindings retain their own [license notices](licenses/README.md).
