# Circuit execution and board adapters

A board target has three independent pieces: the compiler and runtime, the
logical or physical pin map, and GPIO, timing and bus operations. Each
qualification result names all three.

| Route | Firmware or runtime | Measured peripheral support |
| --- | --- | --- |
| CrispWright **Run in Circuit**, wired Uno | CrispBASIC browser interpreter, plus ACK EM BASIC, CrispLogo, Cowgol and ACK Pascal programs compiled to EM44 | The [Circuit qualification matrix](../PLAN.md#circuit-peripherals-for-the-five-language-consumers) covers all five consumers. Device, wire and clock behavior are simulated. |
| CrispBASIC named board target | Host WebAssembly with target-specific logical GPIO | Useful for checking pin names and scripts. Electrical circuits use CrispWright's Circuit host or a board simulator. [Named board targets](https://github.com/CrispStrobe/crispbasic/blob/main/BOARD-TARGETS.md) |
| Pico/RP2040 firmware | CrispBASIC and ACK Pascal as flash UF2, and Cowgol as a native SRAM image. | All three L293D examples passed at 3.3 V GPIO logic. All five consumers also passed the [native Pico SPI and I²C device replays](#native-pico-i2c-and-spi). |
| Uno R3 and classic Nano firmware | Native 16 MHz ATmega328P images for all five languages | All five pass named L293D control and [native SPI and I²C](atmega328p-spi-sensors.md). |
| micro:bit V2 firmware | Native nRF52833 images from all five languages | Wired GPIO, debounce, LED and L293D, plus three native bus fixtures. [GPIO and motor](microbit-v2-circuit.md) · [3.3 V I²C sensors](microbit-v2-sensor-snapshots.md) · [5 V I²C peripherals](microbit-v2-i2c-peripherals.md) · [Mixed SPI and I²C](microbit-v2-spi-sensors.md) |
| Z80 and CP/M | Native .COM images from ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal | All five L293D examples passed wired CPU simulation on a 7.3728 MHz Z80 with a 74HC374 latch at port 0x40. |
| STM32F030F4 | Native flash images for all five languages | The wired Circuit simulator covers GPIO, button debounce, LED PWM, L293D forward, reverse, coast and brake, and 20 ms servo frames. [STM32F030 guide](stm32f030-gpio-motor.md) |
| STM32G030C6 | Native flash images for all five languages | The wired Circuit simulator covers GPIO, debounce, LED PWM, L293D, and 20 ms servo frames through board-specific gallery cards. [STM32G030 guide](stm32g030-circuit.md) |
| Eater and G-Pascal 65C02 firmware | Native 32 KiB ROMs from all five languages, 1 MHz CPU, W65C22 at $6000 or $7FF0 | All five pass GPIO, button debounce, digital LED, LED PWM, L293D with Timer 1 fault recovery, and wired I²C and SPI peripherals. [GPIO and motor control](w65c22-gpio-motor.md) · [I²C peripherals](w65c22-i2c.md) · [Sensor snapshots](i2c-sensor-snapshots.md#native-w65c22-sensor-roms) · [SPI and I²C sensors](w65c22-spi-sensors.md) |
| Physical hardware | Target firmware and the board's electrical interface | The native examples below have simulator coverage. Physical-board qualification is deferred. |

## Pick a chip for a Circuit example

Open **Circuit → Examples**, search by part or lesson name, and choose
a chip and language on the card. For example, **CrispLib L293D motor**
offers native AVR, Pico, micro:bit V2, STM32, STC89, Z80 and 65C02
fixtures. Each native choice loads its own circuit and firmware image.
A choice with an editable Circuit route opens the program in Code.
Select **Run in Circuit** there. Use **Code → Examples** to open and
edit a portable version directly. The available chips vary by lesson.


See the [native board matrix for BMP280, servo and displays](native-display-sensor-servo.md#qualified-native-boards)
for the current six-board coverage.

## Native gallery build records

The build inventory covers 2,070 native firmware images and 2,350 wired
gallery routes. Each language has 414 images and 470 routes across
Uno, classic Nano, micro:bit V2, Pico, Pico 2, STC89C52RC, STM32F030,
STM32G030, Eater 65C02 and Z80 CP/M. The records tie each image hash to
the compiler and CrispLib revisions used for its build.
[Per-image revisions and SHA-256 records](https://github.com/CrispStrobe/crispwright/blob/77d19fc561707d05c8aa5e8bf4fb86079c1279be/scripts/data/crisplib-native-builds.json)

CrispWright’s Circuit qualification branch records how all 92 native
Uno/Nano ACK EM BASIC and ACK Pascal images and all 46 native STC89
CrispLogo images were built. Each record links the image hash to the
compiler and CrispLib revisions. The AVR and STC89 replays covered shift
registers, displays, keypad, standalone SPI and I²C devices, combined
workbenches, and the five PCF8574 recovery routes.
[Wired replay results and build records](https://github.com/CrispStrobe/crispwright/blob/fe1fdd33ed7e8a416d944e6abf222723346c24f8/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#remaining-avr-and-stc89-native-device-firmware)

The installed CrispBASIC compiler `73240a9` rebuilt all 46 native
CrispBASIC images on each of Pico, Pico 2, and micro:bit V2. The boards
use UF2, ELF, and Intel HEX, respectively. The 141 simulator routes
include standalone displays, sensors, shift registers, keypad,
motor, and servo, plus the combined workbenches, Stop cards, and
PCF8574 recovery.
[Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/a8555b5b57b0de6efa280d02c3fa8f66316206bd/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-pico-and-microbit)

The same compiler pin rebuilt all 46 native CrispBASIC images on each
of STM32F030F4 and STM32G030C6. Each board has 47 verified simulator
routes, including the shared PCF8574 recovery schematic. The
qualification notes record the checks for each board's flash limit,
reset vector, and initial stack pointer.
[STM32 build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/8fb6b7dfeb4186e8920bac2b6e2dbe611c38346a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-stm32)

The Z80 CP/M and Eater 65C02 galleries each have 46 rebuilt CrispBASIC
images and 47 wired simulator routes, including the shared PCF8574
recovery schematic. Z80 programs load at `$0100`. Eater images are
32 KiB ROMs with reset vectors in ROM and a W65C22 at `$6000`.
Both L293D examples passed a build and import from the Code Editor's
firmware ZIP.
[Z80 and 65C02 build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/98c018e48e3d70045958dc5afd13dd20d26de84f/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-z80-and-65c02)

Uno and classic Nano share 46 rebuilt CrispBASIC images across 94
wired routes. STC89C52RC uses 46 further images across 47 routes.
These complete the build records for 414 CrispBASIC images and 470
wired routes on the qualification branch. All three L293D examples
passed the Code Editor's export, external build, and import checks.
[Uno, Nano, and STC89 build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/effac6e1b3718623f17eeabf221a3497431ad7a4/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-uno-nano-and-stc89)

Uno and classic Nano share 46 rebuilt CrispLogo images across 94
wired routes. Eater 65C02 has 46 rebuilt ROM images across 47 routes.
These replays include the eight continuous Stop examples per board
and the PCF8574 recovery schematic.
[Uno, Nano, and Eater CrispLogo build and replay results](https://github.com/CrispStrobe/crispwright/blob/a1c3f2f12e40fe8a74793fb73c73564c43728d5a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-uno-nano-and-eater)

STM32F030 and STM32G030 each have 46 rebuilt CrispLogo images and 47
wired simulator routes, including the I²C recovery schematics. These
are built from CrispLogo main with compact C89 `forever` support.
The qualification records include reset vectors, flash and static RAM
usage, and the stack reserved by the linker.
[STM32 CrispLogo build and replay results](https://github.com/CrispStrobe/crispwright/blob/7bcec82b6f684ec98abeef958e37b7b8d6e0de6e/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-stm32)

Pico and Pico 2 each have 46 rebuilt CrispLogo images and 47 wired
simulator routes. Pico uses a checksummed RP2040 UF2, and Pico 2
uses an RP2350 ELF validated against its flash layout and ARM entry.
Both sets cover continuous Stop and PCF8574 recovery.
[Pico and Pico 2 CrispLogo build and replay results](https://github.com/CrispStrobe/crispwright/blob/fd6ed360648b03c95ccc16193ac061ab1d0d06bc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-pico-and-pico-2)

micro:bit V2 and Z80 CP/M each have 46 rebuilt CrispLogo images and
47 wired simulator routes, including Stop and PCF8574 recovery.
This completes the build records for all 414 CrispLogo images and
470 wired routes on the qualification branch. The results include
the nRF52833 reset vector and Z80 CP/M image and port maps.
[micro:bit V2 and Z80 CrispLogo build and replay results](https://github.com/CrispStrobe/crispwright/blob/52c4e74c6988a4dc00acf8dd5a483f2bfbd7e802/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-microbit-v2-and-z80)

Uno R3 and the ATmega328P Nano share 46 rebuilt Cowgol images across
94 wired simulator routes. STC89C52RC has 46 images across 47 routes.
These replays include Stop and PCF8574 recovery. The result records
each firmware hash and the flash and RAM usage for both MCU families.
[Cowgol build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/67fb08d37683bfab6fdc80efb889dc6834c478ec/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-uno-nano-and-stc89)

STM32F030 and STM32G030 each have 46 rebuilt Cowgol images and 47
wired simulator routes, including Stop and PCF8574 recovery. The build
records include the flash and SRAM measurements, reset vectors, and
initial stack addresses for both chips.
[STM32 Cowgol build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/522131ce54f94de065addef05d072320cb1b1f83/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-stm32f030-and-stm32g030)

Pico and Pico 2 each have 46 rebuilt Cowgol images and 47 wired
simulator routes, including Stop and PCF8574 recovery. Pico uses a
checksummed RP2040 UF2. Pico 2 uses an RP2350 Arm ELF validated
against its flash and SRAM maps.
[Pico and Pico 2 Cowgol build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/7f4020abd60d5d2aaeb94a4b636aff80c6dd3f8b/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-pico-and-pico-2)

micro:bit V2 and Z80 CP/M each have 46 rebuilt Cowgol images and
47 wired simulator routes, including Stop and PCF8574 recovery.
The build records include the nRF52833 reset vector and the Z80
COM load bounds and latch port map.
[micro:bit V2 and Z80 Cowgol build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/d0aa7324c3e9edb8c2d219d496bcae0cd0221f0a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-microbit-v2-and-z80)

Eater 65C02 has 46 rebuilt Cowgol ROMs and 47 wired simulator
routes, including Stop and PCF8574 recovery. The ROMs cover 32 KiB
and use the W65C22 at `$6000`. This completes build records for 414
Cowgol images and 470 wired routes on the qualification branch.
[Eater 65C02 Cowgol build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/ca0f6d97d846c7521e25cc0144253b4db6ff1601/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-eater-65c02)

The G-Pascal 65C02 fixture has 46 rebuilt ACK EM BASIC ROMs and
46 rebuilt ACK Pascal ROMs, with 47 wired simulator routes in each
language. The ROMs run with the W65C22 at `$7FF0`, including Stop
and PCF8574 recovery.
[G-Pascal ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/c8ca150ea15695b4042b1a545c9d3833a2e941cc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-g-pascal-65c02)

Z80 CP/M has 46 rebuilt ACK EM BASIC COM images and 46 rebuilt
ACK Pascal COM images, with 47 wired simulator routes in each
language. The COM and BSS bounds are below BDOS. The circuit uses
the latch at `$40` and the input buffer at `$41` when needed.
[Z80 CP/M ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/f9e8fc871ce87056e8cdfb4ffab38eaf54bd1dbc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-z80-cpm)

micro:bit V2 has 46 rebuilt ACK EM BASIC HEX images and 46 rebuilt
ACK Pascal HEX images, with 47 wired simulator routes in each
language. The results record the nRF52833 reset vector, flash and
SRAM layout, and Stop and PCF8574 recovery.
[micro:bit V2 ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/d42f54a244ae65d165dad60dd3a605fb3db99c55/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-microbit-v2)

STM32F030 has 46 rebuilt ACK EM BASIC binaries and 46 rebuilt ACK
Pascal binaries, with 47 wired simulator routes in each language.
The build records include the reset vector, flash and SRAM bounds,
and the Thumb peripheral provider. Both languages passed Stop and
PCF8574 recovery.
[STM32F030 ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/1e542c6c3bf705b612378580d08405bad94275ea/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stm32f030)

STM32G030 also has 46 rebuilt ACK EM BASIC binaries and 46 rebuilt
ACK Pascal binaries, with 47 wired simulator routes in each language.
Both languages passed Stop and PCF8574 recovery.
[STM32G030 ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/05aabd00c8f132fedc10295372fa24438f54a7b4/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stm32g030)

Pico RP2040 has 46 rebuilt ACK EM BASIC UF2s and 46 rebuilt ACK Pascal
UF2s, with 47 wired simulator routes in each language. The boot stage
matches the Raspberry Pi Pico SDK reference.
[RP2040 ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/1c213b3a1f3040373f367cf64a28540c1c9ed631/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-pico-rp2040)

Pico 2 has 46 rebuilt ACK EM BASIC ELFs and 46 rebuilt ACK Pascal ELFs,
with 47 wired simulator routes in each language. The build records describe
the RP2350 host and the separately linked ACK payload.
[RP2350 ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/f744ac403fa35d286dc6a55ea84d7eeaed12d154/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-pico-2-rp2350)

STC89C52RC has 46 rebuilt ACK EM BASIC HEX files and 46 rebuilt
ACK Pascal HEX files, with 47 wired simulator routes in each language.
The images fit the 8 KiB code limit and the ACK RAM profiles.
[STC89C52RC ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/77d19fc561707d05c8aa5e8bf4fb86079c1279be/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stc89c52rc)

The two-panel MAX7219 Uno/Nano gallery card adds five prebuilt HEX
images and ten wired routes. All ten connected replays and ten
disconnected-DOUT cases passed.
[Wiring and use](avr-spi-device-cards.md#two-max7219-matrices) ·
[Simulator results](https://github.com/CrispStrobe/crispwright/blob/213e687f7d85339068666c1716f71cb861ceb687/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#two-max7219-matrices-on-uno-and-nano)

### Build a native CrispLogo example

Use a native `logoc` built with `LOGO_ENABLE_CIRCUIT=ON`. The continuous
lessons use `forever`, available on CrispLogo main from `c45a2d4`. The
Uno/Nano and Eater gallery was built from the earlier qualification
branch at `a99d452`. [CrispLogo main compiler revision](https://github.com/CrispStrobe/CrispLogo/commit/c45a2d43ab83d72253cf8f5320d7563746b0631e)

Set `CRISPLIB_LOGO_ONLY=1` to build the stock Logo program with
`LOGOC` and the target linker. The Uno and Nano share the AVR
HEX file. The Eater builders produce a 32 KiB ROM. The STM32 builder uses the
Arm GNU toolchain and produces a raw flash image for the selected chip.
The Pico builder uses the Pico SDK, Arm GNU toolchain, and picotool.
Use the UF2 for Pico and the ELF for Pico 2 in the wired simulator.
The micro:bit V2 builder selects Logo when you set `LOGOC` and places
the Intel HEX under `logo/` in its output directory. The Z80 builders
link a CP/M `.COM` with ACK using `ACK` and `ACKDIR`.

```sh
CRISPLIB_LOGO_ONLY=1 LOGOC=/path/to/logoc \
  sh tools/build-atmega328p-circuit.sh build/avr pwm-stop

CRISPLIB_LOGO_ONLY=1 LOGOC=/path/to/logoc MOS_EATER_CLANG=/path/to/mos-eater-clang \
  sh tools/build-w65c22-i2c-examples.sh build/eater pcf8574

CRISPLIB_LOGO_ONLY=1 LOGOC=/path/to/logoc \
  sh tools/build-stm32f030-circuit.sh spi-sensors build/stm32 stm32f030

CRISPLIB_LOGO_ONLY=1 LOGOC=/path/to/logoc PICO_SDK_PATH=/path/to/pico-sdk \
  sh tools/build-pico-circuit.sh spi-sensors build/pico2 pico2

LOGOC=/path/to/logoc \
  sh tools/build-microbit-v2-circuit.sh build/microbit pcf8574

CRISPLIB_LOGO_ONLY=1 LOGOC=/path/to/logoc ACKDIR=/path/to/ack \
  ACK=/path/to/ack/bin/ack sh tools/build-z80-circuit.sh pcf8574 build/z80
```

The Eater GPIO and motor recipes take the same environment variables.
[GPIO builder](../tools/build-w65c22-gpio-peripherals.sh) · [L293D builder](../tools/build-w65c22-l293d.sh)

### Build a native Cowgol example

Set `COWGOL_SOURCE` to a Cowgol checkout with the Cgen bootstrap. These
recipes compile the checked-in `.cow` lesson against CrispLib's named
peripheral bindings. The AVR recipe uses `avr-gcc` and `avr-objcopy`.
Uno R3 and the ATmega328P Nano share its `cowgol.hex` output. The STC89
recipe uses SDCC and writes the firmware under `cowgol/`. The STM32
recipe uses Arm GNU GCC and objcopy. It writes `cowgol.bin` for the
selected chip and an ELF for inspecting the memory layout. For
Pico and Pico 2, set `PICO_SDK_PATH` and supply `picotool` on your
PATH or through `PICOTOOL`. Use `cowgol.uf2` for Pico and
`cowgol.elf` for Pico 2 in the wired simulator.
The micro:bit V2 recipe uses Arm GNU GCC and writes an Intel HEX
under `cowgol/`. Z80 CP/M uses the Cowgol EM22 compiler with a
CP/M-capable ACK installation. Build the Cowgol host EM22 stages
before using the recipe. Its `cowgol.com` loads at `$0100`.
[Cowgol EM22 host build instructions](https://github.com/CrispStrobe/cowgol/blob/master/doc/ack-em22-backend.md)
Use the board-specific circuit with the output latch at port `$40`
and an input buffer at port `$41` when the example requires one.
For Eater 65C02, set `MOS_EATER_CLANG` to the LLVM-MOS
`mos-eater-clang` executable. Load `cowgol.rom` with the Eater
W65C22 map at `$6000`.

```sh
CRISPLIB_COWGOL_ONLY=1 COWGOL_SOURCE=/path/to/cowgol \
  sh tools/build-atmega328p-circuit.sh build/avr hd44780

COWGOL_SOURCE=/path/to/cowgol \
  sh tools/build-stc89-circuit.sh build/stc89 hd44780

CRISPLIB_COWGOL_ONLY=1 COWGOL_SOURCE=/path/to/cowgol \
  sh tools/build-stm32f030-circuit.sh hd44780 build/stm32f030 stm32f030

CRISPLIB_COWGOL_ONLY=1 COWGOL_SOURCE=/path/to/cowgol \
  sh tools/build-stm32f030-circuit.sh hd44780 build/stm32g030 stm32g030

CRISPLIB_COWGOL_ONLY=1 COWGOL_SOURCE=/path/to/cowgol PICO_SDK_PATH=/path/to/pico-sdk \
  sh tools/build-pico-circuit.sh hd44780 build/pico pico

CRISPLIB_COWGOL_ONLY=1 COWGOL_SOURCE=/path/to/cowgol PICO_SDK_PATH=/path/to/pico-sdk \
  sh tools/build-pico-circuit.sh hd44780 build/pico2 pico2

COWGOL_SOURCE=/path/to/cowgol \
  sh tools/build-microbit-v2-circuit.sh build/microbit hd44780

CRISPLIB_COWGOL_ONLY=1 COWGOL_SOURCE=/path/to/cowgol ACKDIR=/path/to/ack \
  ACK=/path/to/ack/bin/ack sh tools/build-z80-circuit.sh hd44780 build/z80

CRISPLIB_COWGOL_ONLY=1 COWGOL_SOURCE=/path/to/cowgol \
  MOS_EATER_CLANG=/path/to/mos-eater-clang \
  sh tools/build-w65c22-i2c-examples.sh build/eater hd44780
```

Open the matching HD44780 schematic in Circuit → Examples, select the
board and Cowgol, then load the firmware file for that board into
the wired simulator.
The example writes `CRISP` on the first row and `OK` on the second row
starting at column 2, using zero-based columns.
[HD44780 functions and five language examples](circuit-api/hd44780.md)

### Build native ACK EM BASIC and ACK Pascal examples for 65C02

Build ACK for the `eater65c02` target. Set `ACKDIR` to its staging or
installed directory. The W65C22 recipe uses its descriptor and writes
`ack-basic.rom` and `pascal.rom`. The basic, motor, and display
examples use the G-Pascal address map with the W65C22 at `$7FF0`.

```sh
ACKDIR=/path/to/ack CRISPLIB_ACK_ONLY=1 \
  ACK=/path/to/ack/bin/ack \
  ACK_EATER_DESCR=/path/to/ack/share/ack/descr/eater65c02 \
  sh tools/build-w65c22-i2c-examples.sh build/gpascal hd44780
```

Open the matching Circuit → Examples card and choose ACK EM BASIC or
ACK Pascal. The card selects the G-Pascal map for these ROMs.
[HD44780 functions and five language examples](circuit-api/hd44780.md)

### Build native ACK EM BASIC and ACK Pascal examples for Z80 CP/M

Build ACK for the `cpm` target. Set `ACKDIR` to its staging or
installed directory. The recipe writes `ack-basic.com` and
`pascal.com`. Both load at `$0100` and use the Z80 reference board
with the output latch at port `$40` and the input buffer at port
`$41` for fixtures that read inputs.

```sh
ACKDIR=/path/to/ack CRISPLIB_ACK_ONLY=1 \
  ACK=/path/to/ack/bin/ack sh tools/build-z80-circuit.sh hd44780 build/z80

ACKDIR=/path/to/ack CRISPLIB_ACK_ONLY=1 \
  ACK=/path/to/ack/bin/ack sh tools/build-z80-l293d.sh build/z80-motor
```

Open the matching Z80 Circuit → Examples card and select ACK EM BASIC
or ACK Pascal to run on the wired CP/M simulator.
[L293D functions and five language examples](circuit-api/l293d.md)

### Build native ACK EM BASIC and ACK Pascal examples for micro:bit V2

Build ACK with its `rp2040` target to obtain the Thumb compiler and
descriptor. The micro:bit recipe uses that compiler with its own
nRF52833 startup and peripheral provider. Use the Arm GNU toolchain
for the provider build. Set `ACKDIR` to the ACK installation and
`ACK` to its driver.

```sh
ACKDIR=/path/to/ack ACK=/path/to/ack/bin/ack \
  sh tools/build-microbit-v2-circuit.sh build/microbit hd44780
```

Open the matching micro:bit V2 Circuit → Examples card and choose
ACK EM BASIC or ACK Pascal. The recipe produces `ack-basic/hd44780.hex`
and `pascal/hd44780.hex` under the output directory.
[HD44780 functions and five language examples](circuit-api/hd44780.md)

### Build native ACK EM BASIC and ACK Pascal examples for Pico

Build [ACK `d5360da`](https://github.com/CrispStrobe/ack/commit/d5360da3cff54f16ae11ca272adb1e23cd9c7236) with its `rp2040` target.
This revision supplies the RP2040 ROM boot stage and checksum used in the
gallery images. The build uses ACK's installed
Thumb tools to compile the lesson and the CrispLib provider, then
writes `ack-basic.uf2` and `pascal.uf2` with the RP2040 boot block.
Set `ACK` to the installed driver.

```sh
CRISPLIB_ACK_ONLY=1 ACK=/path/to/ack/bin/ack \
  sh tools/build-pico-circuit.sh l293d build/pico pico
```

Open the matching Pico Circuit → Examples card and choose ACK EM BASIC or ACK
Pascal to run on the wired simulator. The Pico build needs no Pico SDK.
For Pico 2, the same option requires the Pico SDK, Arm GNU tools and
picotool for the RP2350 startup. Use the resulting ELF in the wired
simulator. [L293D functions and five language examples](circuit-api/l293d.md)

### Build native ACK EM BASIC and ACK Pascal examples for STM32F030

Build ACK with its `rp2040` target to obtain the Thumb compiler and
descriptor. The STM32F030 recipe combines the ACK program with the
STM32 peripheral provider built by Arm GNU GCC. It writes
`ack-basic.bin` and `pascal.bin`. The binaries load at `0x08000000`
and include the provider at `0x08002000`.

```sh
ACKDIR=/path/to/ack CRISPLIB_ACK_ONLY=1 \
  ACK=/path/to/ack/bin/ack \
  sh tools/build-stm32f030-circuit.sh hd44780 build/stm32f030 stm32f030
```

Open the matching STM32F030 Circuit → Examples card and choose
ACK EM BASIC or ACK Pascal to run on the wired simulator.
[HD44780 functions and five language examples](circuit-api/hd44780.md)

## Circuit Editor chip choices

In **Circuit → Examples**, open a CrispLib example, pick a chip and one of the
five languages, and use the green flag. CrispWright moves the wires to the target
pin map and regenerates the source arguments for that board. ACK EM44 and the
CrispBASIC interpreter drive the virtual GPIO, SPI, and I²C. Native firmware
uses separate builds and wiring listed in this guide.

| Target in the chip picker | Wired simulator coverage |
| --- | --- |
| Uno R3, classic Nano, STC89C52RC | Includes the 5 V PCF8574 and HD44780 fixtures. |
| Raspberry Pi Pico (RP2040), micro:bit breakout, STM32F030 | Uses 3.3 V signals with a bidirectional level shifter for the 5 V PCF8574 and HD44780 fixtures and a 74HCT245 buffer for MAX7219. The no-pull-up fault lesson keeps its bus unpulled at 3.3 V. Motors and servos keep their own supply. |
| Z80 / CP/M | Use the separate native examples with the board-specific port wiring. The general chip picker requires a board-specific pin adapter. |

The separate [STM32 I²C gallery benches](stm32-i2c-peripherals.md) cover HD44780, PCF8574, DS3231, MCP4725 and AT24C02 with native F030 and G030 firmware from all five consumers. The [native STM32 sensor snapshot benches](i2c-sensor-snapshots.md#native-stm32-sensor-firmware) cover TCS34725, INA219, MPU6050, VEML7700 and SGP30 in the same five languages.

## Where MAX7219, MCP3008, BH1750, AS5600, and SSD1306 run

| Board | Coverage for all five peripherals |
| --- | --- |
| Raspberry Pi Pico / RP2040 | Native UF2 firmware in all five CrispLib consumers on the Pico wiring. Other RP2040 boards need the corresponding pin and power map. [Pico guide](pico-spi-sensors.md) |
| Arduino Uno R3 | Native firmware and **Run in Circuit** in all five consumers. [SPI and I²C sensor fixture](atmega328p-spi-sensors.md) · [I²C LCD, clock, DAC, expander, and EEPROM](atmega328p-i2c-peripherals.md) · [I²C sensor snapshots](atmega328p-sensor-snapshots.md) |
| Classic Arduino Nano | Native firmware in all five consumers on the 16 MHz ATmega328P board. Nano-family boards with other chips require a separate target. [SPI and I²C sensor fixture](atmega328p-spi-sensors.md) · [I²C LCD, clock, DAC, expander, and EEPROM](atmega328p-i2c-peripherals.md) · [I²C sensor snapshots](atmega328p-sensor-snapshots.md) |
| Eater and G-Pascal 65C02 | All five consumers in native ROMs on the W65C22. [VIA guide](w65c22-spi-sensors.md) |
| STM32F030F4 | All five languages pass native flash replay in the wired simulator. [STM32F030 guide](stm32f030-spi-sensors.md) |
| STM32G030C6 | All five languages pass native flash replay in the wired simulator through board-specific gallery cards. [STM32G030 guide](stm32g030-circuit.md) |
| micro:bit V2 | The five languages pass native HEX replay on the nRF52833. Use the edge connector’s SPI pins and P0/P1 for the independent I²C bus. [Wiring, native builds and replay](microbit-v2-spi-sensors.md) |
| STC89C52RC | All five languages use [native STC89 firmware](stc89-spi-peripherals.md) on dedicated fixtures. SSD1306 supports the page-mode API on this chip. |
| Z80 / CP/M | All five languages pass native replay on the explicit `$40`/`$41` port adapter. [Z80 guide](z80-spi-sensors.md) |

## Build and replay native L293D firmware

Run the build commands from a CrispLib checkout. For both Pico examples,
connect GP9, GP4, and GP5 to EN1, IN1, and IN2. The program raises GP13
after coasting at the end. Use the same wiring with D9, D4, D5 and D13
on the Uno. The replay powers the L293D separately at 5 V and shares
ground with the controller. [TI L293D datasheet](https://www.ti.com/lit/ds/symlink/l293d.pdf)

### Named L293D on Uno R3 and classic Nano

Open **Circuit → Examples** in CrispWright and search for **AVR L293D
motor control**. Choose Arduino Uno R3 or classic Nano in the Chip
picker. The two boards run the same 16 MHz ATmega328P HEX image.
All five languages have published native cards. The ACK EM BASIC and ACK Pascal
images use the ACK qualification runtime and named CrispLib calls.
[ACK source and reproducible HEX builds](https://github.com/CrispStrobe/ack/tree/9d377c85326fb50e0194d81d3a62c42b79a94cb2/plat/atmega328p#wired-l293d-motor-probe)

Connect D9 to EN1 with a 10 kΩ pull-down. Connect D4 and D5 to IN1
and IN2, and the motor to OUT1 and OUT2. Use a common ground with the
motor supply. The native provider accepts D2–D19, including A0–A5
as D14–D19. D0 and D1 carry serial and A6/A7 on the classic Nano
are analog inputs. The provider owns Timer 1 for foreground delays.
The examples coast if it stops counting.
[L293D functions and language examples](circuit-api/l293d.md) ·
[ATmega328P GPIO and timer provider](../c/ports/atmega328p/gpio-circuit.c)

Set `CRISPBASIC`, `LOGOC`, and `COWGOL_SOURCE` as in the
[AVR build guide](atmega328p-spi-sensors.md#build-and-replay).
The build produces an ELF and Intel HEX file per language.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-l293d l293d
```

In the CrispWright checkout, replay the file with the board name.
The replay checks two cold boots, shaft direction, phase timing,
enable low during direction changes, and Coast on timer failure.
The latest ACK timings and build revisions are listed below.
Physical testing is pending.

```sh
node scripts/verify-crisplib-avr-l293d.mjs uno /tmp/avr-l293d/logo.hex
node scripts/verify-crisplib-avr-l293d.mjs nano /tmp/avr-l293d/logo.hex
```

#### ACK AVR compiler intake

The Uno R3 and classic Nano gallery images were rebuilt with ACK
`9d377c8` and CrispLib `69265e3`. Both L293D programs passed two cold
boots and a stuck Timer 1 fault on both boards with bw-board `fd54331`.
The same ACK build also passed both languages on the eight Stop examples
on Uno and Nano.

| Consumer | Flash | Static SRAM | Forward / reverse / brake | Enable release after Timer 1 fault |
| --- | ---: | ---: | ---: | ---: |
| ACK EM BASIC | 11,579 B | 60 B | 250.291 / 260.293 / 120.290 ms | 8.484 ms |
| ACK Pascal | 10,827 B | 54 B | 250.274 / 260.276 / 120.274 ms | 8.468 ms |

These gallery examples use the ACK fixture runtime. General BASIC and
Pascal applications still need ATmega328P registration in the ACK driver
and qualified language runtimes.
[ACK motor probe recipe](https://github.com/CrispStrobe/ack/tree/9d377c85326fb50e0194d81d3a62c42b79a94cb2/plat/atmega328p#wired-l293d-motor-probe) ·
[Wired replay and firmware build records](https://github.com/CrispStrobe/crispwright/blob/6cebc7ed47b2130de7eebb29b0e854acc7df11a7/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-compiler-rebuilds-for-stop-and-motor-examples)

### CrispBASIC on Pico and Uno

Build the same program for either board. Use a CrispBASIC revision with
the AVR flash diagnostics fix for the Uno build. [CrispBASIC board compilation](https://github.com/CrispStrobe/crispbasic/blob/main/COMPILING-BOARDS.md) · [AVR compiler fix](https://github.com/CrispStrobe/crispbasic/commit/013295f)

```sh
cat examples/circuit/l293d-pins.bas bindings/basic/gpio-motor.bas > /tmp/l293d.bas
crispbasic compile /tmp/l293d.bas --target pico --pico-sdk /path/to/pico-sdk -o /tmp/l293d-basic.uf2
crispbasic compile /tmp/l293d.bas --target arduino-uno --cc /path/to/avr-gcc -o /tmp/l293d-uno.hex
```

### ACK Pascal on Pico

Build ACK at revision `636de9afac3689172ef79fd16a5e4926894201e6`.
After installing the host build dependencies, run the following in that
ACK checkout. Use its staged `bin/ack` for the firmware command below.
[ACK RP2040 Pascal integration branch](https://github.com/CrispStrobe/ack/tree/work/crisplib-rp2040-pascal)

```sh
mkdir -p .obj/native/tmp
sed 's/^PLATS = all$/PLATS = em44 cpm rp2040/' Makefile > .obj/native/Makefile
TMPDIR="$PWD/.obj/native/tmp" gmake -f .obj/native/Makefile OBJ=.obj/native \
  PREFIX="$PWD/.obj/native/staging" LUA=lua AB_SANDBOX=no +compiler
TMPDIR="$PWD/.obj/native/tmp" gmake -f .obj/native/Makefile OBJ=.obj/native \
  PREFIX="$PWD/.obj/native/staging" LUA=lua AB_SANDBOX=no plat/rp2040/+all
export PATH="$PWD/.obj/native/staging/bin:$PATH"
```

Return to CrispLib to build the example. It links the C89 adapter directly
and uses the Pico's 12 MHz crystal for timer delays. The RP2040 Pascal
runtime omits `encaps`. [RP2040 datasheet](https://datasheets.raspberrypi.com/rp2040/rp2040-datasheet.pdf)

```sh
ack -mrp2040 -.p -Iinclude -o /tmp/l293d-pascal.uf2 examples/circuit/l293d-pico.p \
  c/ports/rp2040/l293d.c c/core/gpio.c
```

| Adapter routine | Contract |
| --- | --- |
| `crisp_pico_init()` | Configure GP9, GP4, GP5 and GP13 as outputs with the motor released. Initialize the timer. Call once before using the three routines below. Returns 0 or -1 on startup timeout. |
| `crisp_pico_motor(command)` | Write coast, forward, reverse or brake using commands 0 through 3. Returns 0 or -1 for an invalid command. Invalid commands leave the pins unchanged. |
| `crisp_pico_wait(milliseconds)` | Busy-wait for an interval from 1 to 32767 ms. Values outside that range return immediately. |
| `crisp_pico_done()` | Raise GP13 so the simulator can observe program completion. |

[Pascal example](../examples/circuit/l293d-pico.p) · [RP2040 C adapter](../c/ports/rp2040/l293d.c)

### All five languages on Z80/CP/M

In CrispWright, open **Circuit → Examples** and search for **Z80 L293D
motor control**. Open a language card and switch to **Sim mode**. The
motor runs forward, coasts, reverses, brakes, then coasts again. The
program reports `MOTOR OK` on the CP/M console. CrispLogo prints
`MOTOR-OK`. The [L293D device reference](circuit-api/l293d.md) documents
the named calls and links to the five complete programs.

Use the 7.3728 MHz Z80 and decode writes to low-byte port `0x40` onto
the 74HC374 clock. Connect Q2, Q1, and Q0 to EN1, IN1, and IN2. The
adapter owns all eight latch outputs. Arrange for the motor to stay
disabled at power-up until firmware initializes the latch. A 74HC374
has no reset input. [TI 74HC374 datasheet](https://www.ti.com/lit/ds/symlink/sn74hc374.pdf)

The `.COM` files execute Z80 or compatible 8080 instructions. The
CrispWright replay loads them at `$0100` and supplies the CP/M console
calls through bw-board's BDOS shim. All routes use an interrupt-free
busy wait tuned for 7.3728 MHz. The measured motor phase includes time
the language runtime spends processing the calls around that wait.

For the gallery lessons, set `ACK`, `LOGOC`, `CRISPBASIC`, and
`COWGOL_SOURCE` to the CP/M-capable ACK, the compact Circuit-enabled
Logo compiler, the CrispBASIC CLI, and the Cowgol checkout respectively.
For an ACK build run from its staging directory, set `ACKDIR` to that
directory.
The build produces five `.com` files in the requested output directory.

```sh
tools/build-z80-l293d.sh /tmp/z80-l293d
```

In the CrispWright checkout, run the wired replay with the corresponding
consumer name. It checks cold starts, motor direction, timing, safe
direction changes, and final coast using the gallery schematic.

```sh
node scripts/verify-crisplib-motor-firmware.mjs z80-gallery /tmp/z80-l293d/pascal.com pascal
```

The gallery lessons have been tested in simulation. On hardware, a CPU
reset alone can leave a previously enabled 74HC374 driving the bridge.
Hold the latch outputs disabled during startup and reset with hardware
gating, then release them after initialization. The schematic's enable
pull-down holds the bridge off when the latch outputs are high impedance.

#### Earlier direct-latch examples

Set `CRISPLIB` to an absolute path, set `ACK`, `LOGOC`, and `CRISPBASIC`
to the respective command paths, and build in an empty directory.
The tested builds used the CP/M target in ACK at
`3ee81e227289c6e4bb290af3d4a0fd657cbfb395`, CrispLogo at `dec2508` with
`-DLOGO_ENABLE_CIRCUIT=ON`, CrispBASIC at `bc0f11e`, and Cowgol at
`c69bbcd`. On macOS, set `AR="$(xcrun --find ar)"` and `CC=clang`
for Cowgol's host compiler build.
[ACK build instructions](https://github.com/CrispStrobe/ack/blob/main/README#L57-L97) · [Compact Logo compiler](https://github.com/CrispStrobe/CrispLogo/blob/main/docs/COMPACT-C89.md) · [CrispBASIC compiler support](https://github.com/CrispStrobe/crispbasic/commit/bc0f11e) · [Cowgol CP/M build dependencies](https://github.com/CrispStrobe/cowgol/blob/master/doc/brickwright-retro.md)

```sh
CRISPLIB=/path/to/CrispLib
# Link a consumer with the motor and Circuit providers.
cpm_circuit() {
  "$ACK" -mcpm -I"$CRISPLIB" -I"$CRISPLIB/include" "$@" \
    "$CRISPLIB/c/ports/z80-latch/circuit.c" "$CRISPLIB/c/ports/z80-latch/l293d.c" \
    "$CRISPLIB/c/ports/z80-latch/i80.s" "$CRISPLIB/c/core/gpio.c"
}

cpm_circuit -.bas -o l293d-ack-basic.com "$CRISPLIB/examples/circuit/l293d-z80-ack.bas"

"$CRISPBASIC" compile "$CRISPLIB/examples/circuit/l293d-z80-crisp.bas" \
  --target cpm8080 --allow-crisplib-circuit --emit-c -o l293d-crisp.c
cpm_circuit -ansi -O -o l293d-crispbasic.com l293d-crisp.c

"$LOGOC" --target c89 "$CRISPLIB/examples/circuit/l293d-z80.lgo" -o l293d-logo.c
cpm_circuit -ansi -O -o l293d-logo.com l293d-logo.c

"$ACK" -mcpm -.p -I"$CRISPLIB/include" -o l293d-pascal.com \
  "$CRISPLIB/examples/circuit/l293d-z80.p" "$CRISPLIB/c/ports/z80-latch/l293d.c" \
  "$CRISPLIB/c/ports/z80-latch/i80.s" "$CRISPLIB/c/core/gpio.c"

python3 /path/to/cowgol/scripts/compile-retro.py --target cpmz80 \
  -I "$CRISPLIB/bindings/cowgol/cpmz80" -o l293d-cowgol.com \
  "$CRISPLIB/examples/circuit/l293d-z80.cow"
```

| Language | Commands and status |
| --- | --- |
| ACK EM BASIC | `CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)` copies the signed service result into `RESULT%`. |
| CrispBASIC | `FNclcircuit(service,a,b,c,d)` is an opt-in compact reporter. Operands outside the signed 16-bit range return −1 before calling the board adapter. |
| CrispLogo | `(clcircuit service a b c d)` returns a number in the compact C89 profile. The example prints the word `MOTOR-OK` after coasting. |
| Cowgol | `ClZ80Motor(command)` returns 0 or −1 on an invalid command. `ClZ80Wait(milliseconds)` takes an unsigned 16-bit interval. Zero returns immediately. |
| ACK Pascal | `crisp_z80_motor(command)` returns 0 or −1 on an invalid command. `crisp_z80_wait(milliseconds)` waits for positive signed 16-bit durations and returns immediately for zero or negative values. |

The three Circuit reporter routes accept service 7 with arguments
`2,1,0,command` and service 4 with arguments `milliseconds,0,0,0`.
A valid call returns 0. An unsupported service, bad pin tuple,
invalid motor command, or negative wait returns −1 without touching
the latch. Motor commands 0–3 are coast, forward, reverse, and brake.
[ACK BASIC example](../examples/circuit/l293d-z80-ack.bas) ·
[CrispBASIC example](../examples/circuit/l293d-z80-crisp.bas) ·
[CrispLogo example](../examples/circuit/l293d-z80.lgo) ·
[Cowgol example](../examples/circuit/l293d-z80.cow) ·
[ACK Pascal example](../examples/circuit/l293d-z80.p)

### Cowgol on Pico, Uno and Eater 65C02

The same source uses GP9, GP4, and GP5 on Pico or D9, D4, and D5 on Uno
for EN1, IN1, and IN2. The Eater example uses W65C22 PB2, PB1, and PB0, which Cowgol addresses as pins
10, 9, and 8. The Eater fixture uses the 1 MHz breadboard computer map
with RAM at $0000–$3FFF, ROM at $8000–$FFFF, W65C22 at $6000, and
W65C51 at $5000. [W65C22 datasheet](https://www.westerndesigncenter.com/wdc/documentation/w65c22.pdf)

Run the following from the Cowgol checkout at revision
`c69bbcdffc776fb4924b1376be0db63954630ae0`. Set `CRISPLIB` to an
absolute path. On macOS, pass `--bootstrap-cc clang` to the Pico and Uno drivers.
[Build dependencies and Eater runtime](https://github.com/CrispStrobe/cowgol/blob/master/doc/brickwright.md#native-eater-65c02-rom) · [Pico SRAM loader and runtime](https://github.com/CrispStrobe/cowgol/blob/master/doc/brickwright-rp2040.md)

```sh
CRISPLIB=/path/to/CrispLib
python3 scripts/compile-rp2040.py --emit bin \
  -I "$CRISPLIB/bindings/cowgol/board" \
  -o /tmp/l293d-cowgol-pico.bin "$CRISPLIB/examples/circuit/l293d-pins.cow"
python3 scripts/compile.py --profile arduino-uno --cc avr-gcc \
  -I "$CRISPLIB/bindings/cowgol/board" \
  -o /tmp/l293d-cowgol-uno.elf "$CRISPLIB/examples/circuit/l293d-pins.cow"
avr-objcopy -j .text -j .data -O ihex /tmp/l293d-cowgol-uno.elf /tmp/l293d-cowgol-uno.hex
python3 scripts/compile-eater6502.py --assembler-provider ca65 \
  -I "$CRISPLIB/bindings/cowgol/board" -I "$CRISPLIB/bindings/cowgol/eater6502" \
  -o /tmp/l293d-cowgol-eater.bin "$CRISPLIB/examples/circuit/l293d-eater6502.cow"
```

The Pico binary loads at `0x20000000` and starts through its SRAM reset
vector. The Eater ROM loads at `$8000` and boots through the 65C02 reset
vector. All three examples print `MOTOR OK` on the board console. The shared Pico
and Uno source also raises pin 13 after coasting. The Pico
replay also checks the runtime's completion mailbox and halted state.

| Cowgol routine | Contract |
| --- | --- |
| `ClGpioMotorInit(enable, a, b)` | Set three distinct digital pins to low outputs. Call once before running a channel. Returns 0 or -1 for duplicate pin IDs. |
| `ClGpioMotor(enable, a, b, command)` | Apply command 0 for coast, 1 for forward, 2 for reverse, or 3 for brake. Drops enable before changing direction inputs. Returns 0 or -1 for a bad command or duplicate pins. A return of -1 leaves the pins unchanged. |
| `ClViaTimerInit()` | Select W65C22 Timer 1 free-run mode for waits on the 1 MHz board. Call once on Eater before waiting. The binding owns Timer 1, masks its IRQ, and leaves PB7 under GPIO control. |
| `ClViaWait(milliseconds)` | Wait for 0–65,535 Timer 1 ticks. Zero returns immediately. Returns 0 when complete or -1 if a tick fails to arrive within the poll budget. The Eater example releases the motor on failure. |

Use pin IDs accepted by the selected Cowgol runtime. Its GPIO routines
report invalid IDs directly and stop the program. Reserve the motor pins
for this channel. On Eater the Cowgol runtime keeps a VIA output latch
shadow, so application GPIO writes should use the same runtime routines.
The Eater delay requires exclusive access to T1 and uninterrupted polling.
[Motor binding](../bindings/cowgol/board/gpio-motor.coh) ·
[Eater timer](../bindings/cowgol/eater6502/via-timer.coh) ·
[Eater example](../examples/circuit/l293d-eater6502.cow) ·
[Pico and Uno example](../examples/circuit/l293d-pins.cow)

### Replay in CrispWright

Run these commands from a CrispWright checkout with its dependencies installed.

```sh
node scripts/verify-crisplib-motor-firmware.mjs pico /tmp/l293d-basic.uf2
node scripts/verify-crisplib-motor-firmware.mjs pico /tmp/l293d-pascal.uf2
node scripts/verify-crisplib-motor-firmware.mjs arduino-uno /tmp/l293d-uno.hex
# Set CPM_BUILD to the directory holding the five .COM outputs.
for consumer in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-motor-firmware.mjs z80-latch \
    "$CPM_BUILD/l293d-$consumer.com" "$consumer"
done
node scripts/verify-crisplib-motor-firmware.mjs pico-sram /tmp/l293d-cowgol-pico.bin
node scripts/verify-crisplib-motor-firmware.mjs arduino-uno /tmp/l293d-cowgol-uno.hex
node scripts/verify-crisplib-motor-firmware.mjs eater6502 /tmp/l293d-cowgol-eater.bin
```

Each replay cold-boots twice and checks shaft velocity in both directions,
enable low during direction changes, braking, coasting, and GPIO voltage.
The three command intervals have a 1 ms tolerance for Pico, 2 ms for
Eater, and 6 ms for Uno. The Z80 tolerance is 1 ms for Pascal and Cowgol,
2 ms for ACK BASIC, 3 ms for CrispBASIC, and 16 ms for compact Logo.
These windows include compiled procedure overhead. The Eater replay also holds the timer flag low and checks that
firmware releases the motor and prints `MOTOR ERROR`.
[CrispWright firmware acceptance results](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-l293d-firmware)

## Native Pico GPIO, LED and L293D

All five consumers build to Pico UF2 and run on the wired RP2040
simulation. The fixture checks the digital input at the pad, active-low
button debounce, loaded LED duty and period, and signed motor movement.
It reboots during forward motion to verify that the enable pull-down
releases the motor. [Wiring, APIs, build and replay commands](pico-gpio-motor.md)

## Native micro:bit V2 SPI and I²C peripherals

All five native firmware consumers use P13/P14/P15 for SPI with
independent chip selects. The MAX7219 uses a 5 V 74HCT245, the
MCP3008 runs at 3.3 V, and P0/P1 operate the BH1750, AS5600, and
SSD1306. [Wiring, API references, and replay](microbit-v2-spi-sensors.md)

## Native micro:bit V2 5 V I²C peripherals

The nRF52833 uses its P0 and P1 edge pins for open-drain I²C through a
bidirectional level shifter. All five firmware consumers pass the
wired simulator checks for the PCF8574, HD44780, DS3231, MCP4725,
and AT24C02. [Wiring, device APIs, and replay](microbit-v2-i2c-peripherals.md)

## Native Z80 5 V I²C peripherals

The 7.3728 MHz Z80/CP/M latch board uses a 5 V bus for the PCF8574,
HD44780 16×2, DS3231, MCP4725, and AT24C02. All five consumers run
the named APIs in the wired simulator, including whole-string LCD text
and EEPROM write protection. [Wiring, device APIs, and replay](z80-i2c-peripherals.md)

## Native Z80 sensor snapshots

The 7.3728 MHz Z80/CP/M latch board runs TCS34725, INA219, MPU6050,
VEML7700, and SGP30 with all five consumers in the wired simulator.
[Z80 sensor wiring and builds](z80-sensor-snapshots.md)

## Native Pico sensor snapshots

The five consumers each run the TCS34725, INA219, MPU6050, VEML7700,
and SGP30 on the wired simulated RP2040. The shared bus uses GP5/GP4.
The replay checks a 14-byte MPU6050 burst, byte order, address NACK,
and the SGP30 command and response timing.
[Sensor qualification and build commands](i2c-sensor-snapshots.md)

## Native Pico I2C and SPI

CrispBASIC, CrispLogo, Cowgol, ACK EM BASIC, and ACK Pascal UF2
firmware pass three wired RP2040 fixtures. The first uses GP5/GP4 for
PCF8574, HD44780, DS3231, MCP4725, and AT24C02. It checks bus faults
and recovery. The second uses the same I²C pins for BH1750, AS5600,
and SSD1306 and adds GPIO SPI for MAX7219 and MCP3008. It verifies
chip select, ADC input sampling, and a disconnected MISO wire.
The third fixture checks BMP280 compensation and servo timing.
[Pico I²C example](pico-i2c.md) · [Pico SPI and sensor example](pico-spi-sensors.md) · [Pico BMP280 and servo example](pico-bmp-servo.md)

## Native STC89C52RC pilot

The [ACK Pascal button and LED pilot](stc89-button-led.md) uses the 8051
native simulator with a 22.1184 MHz crystal and Timer 0. It records button
voltage, debounce and LED current on the wired board. This uses the
Turbo51 pin syntax. The [named GPIO and L293D route](stc89-circuit.md) passes
wired native replay in all five consumers on STC89C52RC.

## Extend coverage

For a native port, reuse the command encoders and bus drivers with the board's
GPIO and timing primitives. The [I²C provider contract](../include/crisp/i2c_peripherals.h)
requires a repeated START between write and receive phases, an ACK on each
intermediate read byte, a NACK on the final byte, and a bounded timeout.
The [SPI contract](../include/crisp/spi_peripherals.h) uses mode 0, MSB first,
and one CS window per transfer. For UART, timer, memory-mapped or port-mapped
GPIO, qualify a named board and clock before making it available to callers.

To qualify a firmware route, build the exact user example for the target,
cold-boot the firmware in bw-board or CrispWright's CPU-backed circuit,
then measure the simulated pin and device outputs. For the L293D, check
enable low before direction changes, forward and reverse shaft motion,
and coast and brake. Record the board map and compiler revision. Use the
same circuit expectations with physical-board instrumentation to qualify
deployment.

[All Circuit services and return codes](circuit-peripherals.md) ·
[L293D examples and source](l293d.md)

## Stop and restart a running peripheral

In CrispWright’s Circuits Editor, search for the device and **Stop**.
PCF8574, DS3231, MCP3008, BH1750, AS5600, SSD1306, BMP280, and RC
servo all offer each of the ten profiles below in ACK EM BASIC,
CrispBASIC, CrispLogo, Cowgol, and ACK Pascal.

Start the simulator, watch an active transfer or pulse, and press
**Stop**. The emulator releases the driven pins. Start again to boot
the same firmware with fresh circuit state. Each recipe links the
device APIs and gives the wiring, firmware build, and replay commands.

| Circuit profile | Wiring, firmware build, and simulator replay |
| --- | --- |
| Arduino Uno R3 and classic Nano | [AVR Stop guide](avr-peripheral-stop.md) |
| Raspberry Pi Pico and Pico 2 | [Pico Stop guide](pico-peripheral-stop.md) |
| STM32F030 and STM32G030 | [STM32 Stop guide](stm32-peripheral-stop.md) |
| micro:bit V2 breakout | [micro:bit Stop guide](microbit-peripheral-stop.md) |
| STC89C52RC | [STC89 Stop guide](stc89-peripheral-stop.md) |
| 65C02/W65C22 and Z80/CP/M | [65C02 and Z80 Stop guide](retro-peripheral-stop.md) |

The CrispWright qualification branch records all 400 board, device,
and language combinations. [Simulator results and pinned revisions](https://github.com/CrispStrobe/crispwright/blob/13b07aafbc316d7444424a8214b4baf4454c3fd4/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-peripheral-stop-on-uno-and-nano)


### Hosted EEPROM blocks

Choose the AT24C02 EEPROM example in Circuit or Code. The editable program
saves ten bytes from offset 7, reads them back, and checks that an address
with no chip acknowledges nothing. The same program ran in all five
languages on Uno, Nano, Mega, Pico, ESP8266, micro:bit, STM32F030, and STC89.
The traced writes fit the chip's eight-byte pages. The replay verifies
retention through a simulator power cycle. Write-cycle duration on physical
boards is unmeasured.

[EEPROM functions and five quick starts](circuit-api/at24c02.md)


### Hosted radio packets

Choose **CrispLib nRF24 packet exchange** in Circuit or Code. It shares the
SPI clock and data wires across two radios while keeping chip select and CE
separate. The program sends two bytes in separate packets and confirms that
a third transmission on the wrong channel fails when acknowledgment is
required. It prints the two bytes the receiver actually received. The five
hosted languages passed on Uno, Nano, Mega, Pico, ESP8266, micro:bit,
STM32F030, and STC89. The separate native C API supports caller-owned packet
buffers. Physical radio tests are pending.

[nRF24 functions and five quick starts](circuit-api/nrf24.md)
