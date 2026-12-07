# Native Pico I²C with CrispLib

The Pico examples use GP5 for SCL and GP4 for SDA on a single 3.3 V bus.
CrispBASIC, CrispLogo, Cowgol, ACK EM BASIC, and ACK Pascal all build to
Pico UF2 images and use the same C transport and peripheral drivers.
The wired Brickwright simulator verifies the images against the
PCF8574, HD44780, DS3231, MCP4725, and AT24C02 models. Qualification
covers the RP2040 simulator.

[SPI and I²C sensors](pico-spi-sensors.md) · [BMP280 and RC servo](pico-bmp-servo.md)

## Wiring

Connect each device's SDA to GP4, SCL to GP5, and grounds together. Fit
one 4.7 kΩ pull-up from each bus line to 3.3 V. Use devices and modules
rated for the selected supply and input levels. The replay uses the
following addresses and straps.

| Part | 7-bit address | Wiring and behavior in the example |
| --- | --- | --- |
| PCF8574 | `0x20` | A2:A0 low. Write `0xfb` to sink current through an LED on P2. Read back the pin octet. |
| HD44780 via PCF8574 | `0x27` | A2:A0 high. P0–P3 are RS, R/W, E, and backlight. P4–P7 are D4–D7. Display `CRISP` on row 1 and `OK` on row 2. |
| DS3231 | `0x68` | Set seconds to 12 and read a coherent snapshot. The simulated temperature is −10.25 °C. |
| MCP4725 | `0x61` | A0 high. Write and read back 3072. The simulated nominal output at 3.3 V supply is 2.475 V. |
| AT24C02 | `0x50` and `0x51` | Write and read byte 255 on the first chip. The second chip has A0 and WP high and preserves its original byte. |

[PCF8574 datasheet](https://www.nxp.com/docs/en/data-sheet/PCF8574_PCF8574A.pdf) ·
[Other device datasheets](circuit-peripherals.md)

| Consumer | Complete five-device example |
| --- | --- |
| ACK EM BASIC | [peripherals-ack.bas](../examples/circuit/pico-i2c/peripherals-ack.bas) |
| CrispBASIC | [peripherals.bas](../examples/circuit/pico-i2c/peripherals.bas) |
| CrispLogo | [peripherals.lgo](../examples/circuit/pico-i2c/peripherals.lgo) |
| Cowgol | [peripherals.cow](../examples/circuit/pico-i2c/peripherals.cow) |
| ACK Pascal | [peripherals.p](../examples/circuit/pico-i2c/peripherals.p) |

## Build with Pico SDK

Use CrispBASIC at `bc0f11e` with compact Circuit support, CrispLogo at
`dec2508` with `LOGO_ENABLE_CIRCUIT=ON`, or Cowgol at `c69bbcd`. The
Pico build uses Pico SDK 2.2.0, GNU Arm GCC, and picotool from the SDK or
installed separately. The three frontends each produce C. Run the
applicable command below from CrispLib. Change `CRISPLIB` and the
compiler paths for your checkouts. On macOS, pass `--bootstrap-cc clang`
to the Cowgol driver if needed.

```sh
CRISPLIB="$PWD"
EXAMPLE="$CRISPLIB/examples/circuit/pico-i2c"
OUT="$(mktemp -d)"
PROGRAM="${PROGRAM:-peripherals}"

crispbasic compile "$EXAMPLE/$PROGRAM.bas" --target native \
  --numeric-profile portable-integer --allow-crisplib-circuit --emit-c -o "$OUT/basic.c"

logoc --target c89 "$EXAMPLE/$PROGRAM.lgo" -o "$OUT/logo.c"

python3 /path/to/cowgol/scripts/compile.py "$EXAMPLE/$PROGRAM.cow" \
  --profile embedded-console --ram-size 1024 --emit c \
  -I "$CRISPLIB/bindings/cowgol/cgen" -o "$OUT/cowgol.c"
```

Set `LANGUAGE` to `basic`, `logo`, or `cowgol`. Set `PICO_SDK_PATH`
to the absolute SDK path. The example uses UART0 on GP0/GP1 for status.

```sh
LANGUAGE=basic
cmake -S "$EXAMPLE" -B "$OUT/$LANGUAGE" -G Ninja \
  -DCMAKE_BUILD_TYPE=MinSizeRel -DPICO_SDK_PATH="$PICO_SDK_PATH" \
  -DPROGRAM_C="$OUT/$LANGUAGE.c" -DPICO_NO_PICOTOOL=1 \
  -DCIRCUIT_GPIO_ONLY="${CIRCUIT_GPIO_ONLY:-OFF}"
cmake --build "$OUT/$LANGUAGE"
picotool uf2 convert "$OUT/$LANGUAGE/crisplib_pico_i2c.elf" \
  "$OUT/$LANGUAGE/crisplib_pico_i2c.uf2"
```

## Build with ACK EM BASIC or ACK Pascal

Use the [qualified ACK Pico toolchain revision](https://github.com/CrispStrobe/ack/tree/f88e0ebbe1b14c89dbb9e7bc85034ca212730d1b).
It exports the `rp2040` platform with BASIC and Pascal runtimes. From
the ACK checkout, build the compiler and target libraries. Use the
[ACK build prerequisites](https://github.com/CrispStrobe/ack/tree/f88e0ebbe1b14c89dbb9e7bc85034ca212730d1b#readme).

```sh
gmake PLATS='em44 cpm rp2040' OBJ=.obj/pico PREFIX="$PWD/.obj/pico/staging" \
  +compiler plat/rp2040/+all
```

From CrispLib, set `ACK` to the absolute path to the staged `bin/ack`.
Build in a temporary directory to keep ACK intermediate objects out of
your checkout. The bare port supplies the registers and timer setup
used by both ACK builds.

```sh
CRISPLIB="$PWD"
EXAMPLE="$CRISPLIB/examples/circuit/pico-i2c"
OUT="$(mktemp -d)"
PROGRAM="${PROGRAM:-peripherals}"
(
  set -e
  cd "$OUT"
  set -- "$CRISPLIB/c/ports/rp2040/i2c_bare.c" \
    "$CRISPLIB/c/ports/rp2040/spi_gpio.c" "$CRISPLIB/c/core/i2c_gpio.c" \
    "$CRISPLIB/c/core/pcf8574.c" "$CRISPLIB/c/core/hd44780.c" \
    "$CRISPLIB/c/core/i2c_peripherals.c" "$CRISPLIB/c/core/circuit_devices.c" \
    "$CRISPLIB/c/core/spi_peripherals.c" "$CRISPLIB/c/ports/rp2040/i2c_circuit.c" \
    "$CRISPLIB/c/ports/rp2040/servo.c" \
    "$CRISPLIB/c/ports/rp2040/gpio_circuit.c" "$CRISPLIB/c/core/gpio.c" \
    "$CRISPLIB/c/core/i2c_sensors.c"

  "$ACK" -mrp2040 -.bas -ansi -O -I"$CRISPLIB/include" -o ack-basic.uf2 \
    "$EXAMPLE/$PROGRAM-ack.bas" "$@" "$CRISPLIB/c/ports/rp2040/i2c_ack_basic.c"
  "$ACK" -mrp2040 -.p -ansi -O -I"$CRISPLIB/include" -o ack-pascal.uf2 \
    "$EXAMPLE/$PROGRAM.p" "$@"
)
```

The ACK simulator bench runs the CPU at 125 MHz and captures the UART0
console on GP0. A hardware UART deployment needs a peripheral clock
that matches the ACK startup's UART divisors.

## Replay the firmware in Brickwright

From Brickwright, pass the resulting image to the wired replay. It loads
the UF2 into a fresh Pico CPU model. Both cold boots and four fault
scenarios are covered. The recovery and stretch cases replay the first
write, read, and address NACK to verify the transfer resumes. Provide
scenario names to run a subset of
`cold-boot-1`, `cold-boot-2`, `no-pullups`, `held-scl`, `held-sda`,
and `stretch`.

```sh
node scripts/verify-crisplib-i2c-firmware.mjs /path/to/crisplib_pico_i2c.uf2
```

[Measured behavior and tested image hashes](https://github.com/CrispStrobe/brickwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-pico-i2c-firmware)

## Calling the provider

| Entry point | Contract |
| --- | --- |
| `crisp_i2c_gpio_bind(gpio, bus, byte_bus)` | Bind the ordinary and byte-oriented CrispLib buses to callbacks for drive-low, digital read, and a wrapping microsecond clock. Release both lines. Keep the GPIO configuration alive until both bus objects are finished. |
| `crisp_rp2040_i2c_init(gpio, scl, sda, bus, byte_bus)` | Configure the pair as released Pico GPIOs with low output latches and internal pulls disabled, then bind both bus interfaces. Returns 0 on success, −1 on invalid configuration, or −2 if the bare port cannot initialize the clock. |
| `crisp_rp2040_i2c_circuit_init(scl, sda)` | Initialize a single board bus and reset the LCD and RTC selection state for the optional language provider. Use the same pins on subsequent service calls. |
| `FNclcircuit(service,a,b,c,d)` | Compact CrispBASIC reporter. The binding checks the signed 16-bit range before handing the arguments to the board. |
| `(clcircuit service a b c d)` | Compact CrispLogo reporter. `logoc` emits the C call when the Circuit extension is enabled. |
| `ClCircuit(service,a,b,c,d)` | Cowgol cgen subroutine with signed 16-bit arguments and result. Include `circuit.coh` from the cgen bindings directory. |
| `CALL clbi2cinit(SCL%,SDA%,R%)` | ACK EM BASIC sets `R%` to the initialization result. |
| `CALL clbcircuit(OP%,A%,B%,C%,D%,R%)` | ACK EM BASIC accepts integer variables by reference and writes the result in the final argument. |
| `crisp_rp2040_i2c_circuit_init(scl,sda)`, `clcircuit(service,a,b,c,d)` | ACK Pascal external functions accept integer arguments and return an integer result. |

The Pico provider implements services 1–39 with the
[existing argument and result contracts](circuit-peripherals.md#consumer-bindings).
[Sensor snapshot services 36–38](i2c-sensor-snapshots.md#calls-and-return-values) share the same bus.
The [Pico 20×4 firmware](pico-lcd20.md) uses the geometry-aware Begin and
adds the optional LCD console route (service 40) to its SDK build.
For example, writing the expander at address 32 uses service 9 with
arguments `5,4,32,251`.

```basic
status% = FNclcircuit(9,5,4,32,251)
```

```logo
make "status (clcircuit 9 5 4 32 251)
```

```cowgol
var status := ClCircuit(9, 5, 4, 32, 251);
```

```basic
10 SCL%=5:SDA%=4
20 CALL clbi2cinit(SCL%,SDA%,R%)
30 IF R% <> 0 THEN 60
40 OP%=9:A%=SCL%:B%=SDA%:C%=32:D%=251
50 CALL clbcircuit(OP%,A%,B%,C%,D%,R%)
60 PRINT R%
```

```pascal
program expander(output);
var status: integer;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status = 0 then
    status := clcircuit(9, 5, 4, 32, 251);
  writeln(status)
end.
```

The GPIO transport drives low or releases to high impedance. It uses
6 µs clock waits, repeated START for combined transfers, ACK after each
intermediate read byte, and NACK after the last. Each phase accepts
up to 129 bytes. A NACK returns −3 after STOP. A line held low times out
after 1 ms and returns −2 with both GPIOs released. A subsequent call can
retry once the bus is free. The first example retries once after waiting
5 ms. The transport is single-controller and assumes exclusive ownership
of both GPIOs. It does not perform I²C bus-clear clocking.

[Transport and callbacks](../include/crisp/i2c_gpio.h) ·
[Pico SDK port](../c/ports/rp2040/i2c.c) ·
[ACK bare Pico port](../c/ports/rp2040/i2c_bare.c) ·
[ACK EM BASIC calling adapter](../c/ports/rp2040/i2c_ack_basic.c) ·
[Language provider](../c/ports/rp2040/i2c_circuit.c) ·
[RP2040 datasheet](https://datasheets.raspberrypi.com/rp2040/rp2040-datasheet.pdf) ·
[NXP I²C specification](https://www.nxp.com/docs/en/user-guide/UM10204.pdf)
