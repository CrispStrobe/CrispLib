# Five I²C device drivers

These portable C89 drivers use the same [caller-owned I²C bus](../include/crisp/i2c_peripherals.h)
as the DS3231 and MCP4725. Supply a bus whose exchange callback supports a
repeated START and returns zero on success or the transport's negative
status. SHT3x also needs a millisecond delay callback. Addresses in this guide
are seven-bit values.

The protocol checks exercise the C drivers with exact command and reply bytes.
The [Circuit device reference](circuit-api/README.md#device-reference) documents
each named API with five language examples and the current verification status.
The [development plan](../PLAN.md) tracks editor integration and wired replay.

Build and replay these device examples in all five languages on
[Uno R3 and classic Nano](../reports/atmega328p-extended-i2c-qualification.md),
[Pico and Pico 2](../reports/pico-extended-i2c-qualification.md),
[STM32F030 and STM32G030](../reports/stm32-extended-i2c-qualification.md), and
[micro:bit V2](../reports/microbit-extended-i2c-qualification.md).

## DS1307 clock

Connect SDA and SCL to the bus with pull-ups. The clock uses address `0x68`.
Check the module supply, backup battery, and crystal arrangement against the
[DS1307 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/DS1307.pdf).

- `crisp_ds1307_set_datetime(bus, year, month, day, weekday, hour, minute, second)`
  writes the full date and time and starts the oscillator. The year is
  2000–2099, the hour is 0–23, and weekday 0 asks the driver to calculate
  Sunday as 1. A supplied weekday can be 1–7. Invalid dates return `-1` before
  a transfer. A bus failure may leave some clock registers changed.
- `crisp_ds1307_read(bus, &clock)` reads all seven clock registers in one
  transaction. `clock.fields` is indexed by the `CRISP_RTC_*` constants.
  `clock.halted` reports the oscillator halt bit. The output stays intact on
  a failed transfer or invalid BCD.

```c
struct crisp_ds1307_clock clock;
if (crisp_ds1307_set_datetime(bus, 2028, 2, 29, 0, 9, 30, 0) == 0 &&
    crisp_ds1307_read(bus, &clock) == 0 && !clock.halted) {
    show_hour(clock.fields[CRISP_RTC_HOURS]);
}
```

[Declarations](../include/crisp/i2c_peripherals.h) · [Implementation](../c/core/i2c_peripherals.c)

## MCP23017 GPIO expander

Tie A0 through A2 to the required levels to select address `0x20` through
`0x27`. Hold RESET high during operation. The API uses the power-on
`BANK=0` register layout. Port 0 is A and port 1 is B.
[Microchip datasheet](https://ww1.microchip.com/downloads/aemDocuments/documents/APID/ProductDocuments/DataSheets/MCP23017-Data-Sheet-DS20001952.pdf)

- `crisp_mcp23017_write_port(bus, address, port, value)` sets the eight
  output latch bits. Set these before enabling the output drivers if the
  initial levels matter. Returns zero on success.
- `crisp_mcp23017_configure_port(bus, address, port, inputs, pullups)`
  sets the pull-up and direction masks. An `inputs` bit of 1 selects an input.
  A `pullups` bit of 1 enables the corresponding weak pull-up. A failed
  configuration may leave one mask changed.
- `crisp_mcp23017_read_port(bus, address, port)` returns the eight live pin
  levels as 0–255 or a negative status. Use it for switch inputs and for
  checking driven pin levels.

```c
const int address = 0x20;
const int port_a = 0;
int levels;
if (crisp_mcp23017_write_port(bus, address, port_a, 0x01) == 0 &&
    crisp_mcp23017_configure_port(bus, address, port_a, 0xfe, 0x02) == 0) {
    levels = crisp_mcp23017_read_port(bus, address, port_a);
    if (levels >= 0) show_button_pressed((levels & 0x02) == 0);
}
```

This example drives GPA0 high and reads an active-low switch on GPA1.
[Declarations](../include/crisp/i2c_peripherals.h) · [Implementation](../c/core/i2c_peripherals.c)

## DS1621 thermometer

Use the A0, A1 and A2 straps to set a seven-bit address from `0x48` through
`0x4f`. The conversion mode and thermostat settings are stored on the chip.
[DS1621 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/ds1621.pdf)

- `crisp_ds1621_start(bus, address)` starts a conversion in the configured
  one-shot or continuous mode. Returns zero when the chip accepts the command.
- `crisp_ds1621_read(bus, address, &half_degrees)` reads the most recent
  completed temperature. Each output unit is 0.5 °C. For example, −51
  represents −25.5 °C. A conversion in progress returns `-8`. The output stays
  intact on an error.
- `crisp_ds1621_stop(bus, address)` stops continuous conversion. Returns
  zero when the chip accepts the command.

```c
const int address = 0x48;
int half_degrees;
if (crisp_ds1621_start(bus, address) == 0) {
    wait_ms(1000);
    if (crisp_ds1621_read(bus, address, &half_degrees) == 0)
        show_half_degrees(half_degrees);
    crisp_ds1621_stop(bus, address);
}
```

[Declarations](../include/crisp/i2c_sensors.h) · [Implementation](../c/core/i2c_sensors.c)

## ADXL345 accelerometer

For I²C operation, hold CS high. Put ALT ADDRESS low for `0x53` or high for
`0x1d`. Use a module and bus pull-ups that match the controller's I/O voltage.
[ADXL345 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/ADXL345.pdf)

- `crisp_adxl345_start(bus, address)` checks the device ID, configures full
  resolution at ±16 g and 100 Hz, and enables measurement. An unexpected ID
  returns `-7`. A bus failure may leave the configuration partly changed.
- `crisp_adxl345_read(bus, address, axes)` writes three signed counts in
  X, Y, Z order into the caller's three-element `int` array. Read after the
  first 100 Hz sample period. Each count is nominally 3.9 mg. The array
  stays intact on a bad transfer.

```c
const int address = 0x53;
int axes[3];
if (crisp_adxl345_start(bus, address) == 0) {
    wait_ms(10);
    if (crisp_adxl345_read(bus, address, axes) == 0)
        show_axes(axes[0], axes[1], axes[2]);
}
```

[Declarations](../include/crisp/i2c_sensors.h) · [Implementation](../c/core/i2c_sensors.c)

## SHT30, SHT31 and SHT35

Use `0x44` with ADDR low or `0x45` with ADDR high. Power and pull up the
module at a voltage compatible with the bus.
[Sensirion SHT3x-DIS datasheet](https://admin.sensirion.com/media/documents/213E6A3B/63A5A569/Datasheet_SHT3x_DIS.pdf)

`crisp_sht3x_read(bus, address, &sample)` triggers one high-repeatability
measurement without clock stretching, waits 15 ms, and reads temperature and
relative humidity. `sample.centidegrees` is signed. `sample.hundredths_rh`
is 0–10000. Both values are rounded to the nearest hundredth. A bad CRC on
either word returns `-9` and leaves both previous values intact.

```c
struct crisp_sht3x_sample sample;
if (crisp_sht3x_read(bus, 0x44, &sample) == 0) {
    show_temperature(sample.centidegrees);
    show_humidity(sample.hundredths_rh);
}
```

[Declarations](../include/crisp/i2c_sensors.h) · [Implementation](../c/core/i2c_sensors.c)

## Language bindings

See the device reference for signatures, argument ranges, quick starts and
an example for each function.

- [DS1307 clock](circuit-api/ds1307.md)
- [MCP23017 GPIO expander](circuit-api/mcp23017.md)
- [DS1621 thermometer](circuit-api/ds1621.md)
- [ADXL345 accelerometer](circuit-api/adxl345.md)
- [SHT3x temperature and humidity](circuit-api/sht3x.md)

The CrispBASIC Circuit examples use the library directive for the relevant
device. For standalone replay, include the I²C transfer, DS3231,
I²C sensor and I²C device source modules and the generated named wrappers
from [basic.json](../bindings/circuit/basic.json). Call
`PROCCircuitI2cDevicesInit` at program startup when assembling the
standalone source.
