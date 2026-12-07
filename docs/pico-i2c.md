# Native Pico I²C with CrispLib

The Pico examples use GP5 for SCL and GP4 for SDA on a single 3.3 V bus.
Compiled CrispBASIC, CrispLogo, and Cowgol programs use the same C
transport and peripheral drivers. The wired Brickwright replay checks a
Pico UF2 against the PCF8574, HD44780, DS3231, MCP4725, and AT24C02 models.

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

## Build a firmware example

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

crispbasic compile "$EXAMPLE/peripherals.bas" --target native \
  --numeric-profile portable-integer --allow-crisplib-circuit --emit-c -o "$OUT/basic.c"

logoc --target c89 "$EXAMPLE/peripherals.lgo" -o "$OUT/logo.c"

python3 /path/to/cowgol/scripts/compile.py "$EXAMPLE/peripherals.cow" \
  --profile embedded-console --ram-size 1024 --emit c \
  -I "$CRISPLIB/bindings/cowgol/cgen" -o "$OUT/cowgol.c"
```

Set `LANGUAGE` to `basic`, `logo`, or `cowgol`. Set `PICO_SDK_PATH`
to the absolute SDK path. The example uses UART0 on GP0/GP1 for status.

```sh
LANGUAGE=basic
cmake -S "$EXAMPLE" -B "$OUT/$LANGUAGE" -G Ninja \
  -DCMAKE_BUILD_TYPE=MinSizeRel -DPICO_SDK_PATH="$PICO_SDK_PATH" \
  -DPROGRAM_C="$OUT/$LANGUAGE.c" -DPICO_NO_PICOTOOL=1
cmake --build "$OUT/$LANGUAGE"
picotool uf2 convert "$OUT/$LANGUAGE/crisplib_pico_i2c.elf" \
  "$OUT/$LANGUAGE/crisplib_pico_i2c.uf2"
```

From Brickwright, pass the resulting image to the wired replay. It loads
the UF2 into a fresh Pico CPU model. Both cold boots and four fault
scenarios are covered. The recovery and stretch cases replay the first
write, read, and address NACK to verify the transfer resumes. Provide scenario names to run a subset of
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
| `crisp_rp2040_i2c_init(gpio, scl, sda, bus, byte_bus)` | Configure the pair as released Pico GPIOs with low output latches and internal pulls disabled, then bind both bus interfaces. Returns 0 or −1 on invalid configuration. |
| `crisp_rp2040_i2c_circuit_init(scl, sda)` | Initialize a single board bus and reset the LCD and RTC selection state for the optional language provider. Use the same pins on subsequent service calls. |
| `FNclcircuit(service,a,b,c,d)` | Compact CrispBASIC reporter. The binding checks the signed 16-bit range before handing the arguments to the board. |
| `(clcircuit service a b c d)` | Compact CrispLogo reporter. `logoc` emits the C call when the Circuit extension is enabled. |
| `ClCircuit(service,a,b,c,d)` | Cowgol cgen subroutine with signed 16-bit arguments and result. Include `circuit.coh` from the cgen bindings directory. |

The Pico provider implements service 4 and services 8–21 with the
[existing argument and result contracts](circuit-peripherals.md#consumer-bindings).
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
[Language provider](../c/ports/rp2040/i2c_circuit.c) ·
[RP2040 datasheet](https://datasheets.raspberrypi.com/rp2040/rp2040-datasheet.pdf) ·
[NXP I²C specification](https://www.nxp.com/docs/en/user-guide/UM10204.pdf)

## ACK native status

The five-language browser Circuit path is covered by its existing test
matrix. The native Pico ACK Pascal pilot built a UF2 and reached the
first PCF8574 write, which returned an unexpected status. A native ACK
EM BASIC console probe linked and booted but omitted its expected
output. Both ACK Pico I²C routes remain open.
