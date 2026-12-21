# Five I²C device drivers

These portable C89 drivers use the same [caller-owned I²C bus](../include/crisp/i2c_peripherals.h)
as the DS3231 and MCP4725. Supply a bus whose exchange callback supports a
repeated START and returns zero on success or the transport's negative
status. SHT3x also needs a millisecond delay callback. Addresses in this guide
are seven-bit values.

The protocol checks exercise the C drivers with exact command and reply bytes.
The CrispBASIC source binding has its own protocol fixture. The remaining
language bindings and CrispWright examples are tracked in the [development plan](../PLAN.md).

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

## CrispBASIC source binding

Include [i2c-transfer.bas](../bindings/basic/i2c-transfer.bas),
[ds3231.bas](../bindings/basic/ds3231.bas),
[i2c-sensors.bas](../bindings/basic/i2c-sensors.bas), and
[i2c-device-drivers.bas](../bindings/basic/i2c-device-drivers.bas) after your
main program's `END`. Call `PROCCircuitI2cDevicesInit` once before the first
operation. In the hosted Circuit interpreter, `pins% = scl% * 128 + sda%`
encodes the two logical pin numbers.

| CrispBASIC function | Arguments and result |
| --- | --- |
| `FNCircuitDs1307SetDateTime` | SCL, SDA, year, month, day, hour, minute, second. Writes the clock and calculates Sunday as weekday 1. Returns status. |
| `FNCircuitDs1307Sample` | Packed pins. Read the clock into the local snapshot. Returns status. |
| `FNCircuitDs1307Field` | Field index 0–6 for seconds, minutes, hours, weekday, day, month, year. Returns −1 without a valid sample or for an invalid index. |
| `FNCircuitDs1307Halted` | No arguments. Returns the sampled halt bit or −1 without a valid sample. |
| `FNCircuitMcp23017ConfigurePort` | Packed pins, address, port 0 or 1, input mask, pull-up mask. Returns status. |
| `FNCircuitMcp23017WritePort` | Packed pins, address, port, output octet. Returns status. |
| `FNCircuitMcp23017ReadPort` | Packed pins, address, port. Returns the input octet or a negative status. |
| `FNCircuitDs1621Start` | Packed pins, address. Starts the conversion and returns status. |
| `FNCircuitDs1621Sample` | Packed pins, address. Returns status, including −8 while the conversion is in progress. |
| `FNCircuitDs1621HalfDegrees` | No arguments. Returns a signed temperature in half-degrees Celsius or −32768 without a valid sample. |
| `FNCircuitDs1621Stop` | Packed pins, address. Stops continuous conversion and returns status. |
| `FNCircuitAdxl345Begin` | Packed pins, address. Checks the part ID and enables measurement. Returns status. |
| `FNCircuitAdxl345Sample` | Packed pins, address. Reads all three axes and returns status. |
| `FNCircuitAdxl345Axis` | Axis 0, 1, or 2. Returns signed X, Y, or Z counts or −32768 if unavailable. |
| `FNCircuitSht3xSample` | Packed pins, address. Requests a measurement and checks both CRC bytes. Returns status. |
| `FNCircuitSht3xCentidegrees` | No arguments. Returns a signed temperature in hundredths of °C or −32768 if unavailable. |
| `FNCircuitSht3xHundredthsRH` | No arguments. Returns relative humidity in hundredths of %RH or −1 if unavailable. |

Check the command status for zero before reading the result. For example,
this program reads the SHT31 at address `&44` on Uno A5 and A4.

```basic
PROCCircuitI2cDevicesInit
scl% = 19
sda% = 18
address% = &44
status% = FNCircuitSht3xSample(scl% * 128 + sda%, address%)
IF status% THEN ERROR 100, "SHT31 sample failed"
PRINT "Temperature (C): "; FNCircuitSht3xCentidegrees / 100
PRINT "Humidity (%RH): "; FNCircuitSht3xHundredthsRH / 100
END
```

The CrispBASIC interpreter replay verifies all five command sequences, signed
results, the sensor CRC error, and invalid arguments against a scripted
transport. Concatenate the [protocol fixture](../tests/i2c-device-batch-c/check.bas)
with the four source modules listed above, in that order, to run it.
Wired replay and the ACK EM BASIC, CrispLogo, Cowgol, and ACK Pascal bindings
are part of the [delivery tasks](../PLAN.md#ds1307-ds1621-adxl345-mcp23017-and-sht3x).
