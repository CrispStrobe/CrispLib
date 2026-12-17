#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY [gpio-motor|gpio-motor-workbench|gpio-input|gpio-output|gpio|pwm|pwm-stop|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad|pcf8574|mcp4725|at24c02|ds3231|hd44780|lcd20|i2c-peripherals|sensor-snapshots|spi-sensors|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|mcp3008|bh1750|as5600|ssd1306|oled-text|sh1106-text|bmp280|servo]" >&2
    echo 'Add -stop to pcf8574, ds3231, mcp3008, bh1750, as5600, ssd1306, bmp280 or servo for a continuous lesson.' >&2
    exit 2
fi
if [ -z "${ACKDIR:-}" ] && [ -z "${CRISPBASIC:-}" ] && [ -z "${COWGOL_SOURCE:-}" ] && [ -z "${LOGOC:-}" ]; then
    echo 'Set ACKDIR, CRISPBASIC, COWGOL_SOURCE, or LOGOC to select at least one toolchain.' >&2
    exit 2
fi
if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
    : "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
    CRISPBASIC_PROGRAM=$(CDPATH= cd -- "$(dirname -- "$CRISPBASIC_PROGRAM")" && pwd)/$(basename -- "$CRISPBASIC_PROGRAM")
fi
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
example=$lib/examples/circuit/stc89
mkdir -p "$1"
out=$(CDPATH= cd -- "$1" && pwd)
work=$(mktemp -d "$out/stc89-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"

scenario=${2:-gpio-motor}
sources=$example
case "$scenario" in
    pcf8574-stop|ds3231-stop|mcp3008-stop|bh1750-stop|as5600-stop|ssd1306-stop|bmp280-stop|servo-stop)
        scenario=${scenario%-stop}
        if [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
            sources=$work/continuous
            python3 "$lib/tools/prepare-peripheral-stop.py" "$example" "$sources" "$scenario"
        fi
        ;;
esac
i2c_define=
i2c_device=
transfer=
transfer_flags=
console_define=
core=$lib/c/core
port=$lib/c/ports/stc89
case "$scenario" in
    gpio-motor)
        programs="named-button-led l293d"
        names='gpio(inputpullup|output|read|write)|buttondebounce|delayms|motor(begin|forward|reverse|coast|brake)'
        count=11
        define=-DCRISP_L293D_PIN_LAST=7
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
        ;;
    gpio-motor-workbench)
        programs=$scenario
        names='gpio(inputpullup|output|read)|buttondebounce|delayms|ledpulse|motor(begin|forward|reverse|coast|brake)'
        count=11
        define=-DCRISP_STC89_GPIO_MOTOR
        i2c_device="-DCRISP_L293D_PIN_LAST=7 -DCRISP_L293D_COMMAND_ONLY"
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
        ;;
    gpio-input|gpio-output|gpio|pwm|pwm-stop)
        programs=$scenario
        names='gpio(inputpullup|output|read|write)|buttondebounce|delayms|ledpulse'
        count=7
        case "$scenario" in
            gpio-input|gpio) names="$names|button(poll|ispressed|event)"; count=10 ;;
        esac
        define=-DCRISP_STC89_LED_PWM
        set -- "$port/gpio-circuit.c" "$core/gpio.c"
        ;;
    gpio-peripherals)
        programs=$scenario
        names='shift595write|shift165read|segment595(digit|clear)|adcselect|tmp36millivolts|delayms'
        count=7
        define=-DCRISP_STC89_GPIO_PERIPHERALS
        set -- "$port/gpio-circuit.c"
        ;;
    shift-registers|74hc595|74hc165|seven-segment)
        programs=$scenario
        names='shift595write|shift165read|segment595(digit|clear)|delayms'
        count=5
        case "$scenario" in
            74hc595) names='shift595(write|setoutput)'; count=2 ;;
            74hc165) names='shift165(read|input)'; count=2 ;;
            seven-segment) names='segment595(digit|clear|show)|delayms'; count=4 ;;
        esac
        define=-DCRISP_STC89_SHIFT
        set -- "$port/gpio-circuit.c"
        ;;
    tmp36)
        programs=$scenario
        names='adc(select|readmillivolts)|tmp36(millivolts|temperature|frommillivolts)|delayms'
        count=6
        define=-DCRISP_STC89_ADC
        set -- "$port/gpio-circuit.c"
        ;;
    keypad)
        programs=$scenario
        names='keypad4(scan|debounce|stablekey|pressedkey|releasedkey|keyascii)|delayms'
        count=7
        define=-DCRISP_STC89_KEYPAD
        set -- "$port/gpio-circuit.c"
        ;;
    i2c-peripherals)
        programs=$scenario
        names='pcf8574(read|write)|delayms|lcd16(begin|cursor|put)|rtc(setsecond|readclock|second)|dac(read|write)|eeprom(readbyte|writebyte)'
        count=13
        define=-DCRISP_STC89_I2C_WORKBENCH
        i2c_define=-DCRISP_STC89_I2C
        i2c_device="-DCRISP_STC89_FAST_I2C -DCRISP_STC89_HD44780"
        transfer=i2c-transfer
        transfer_flags=$define
        set -- "$port/gpio-circuit.c" "$core/hd44780.c"
        ;;
    pcf8574)
        programs=$scenario
        names='pcf8574(read|write|pin|setlatchpin|updatelatch)'
        count=5
        define='-DCRISP_STC89_PCF8574'
        i2c_define=-DCRISP_STC89_I2C
        set -- "$port/gpio-circuit.c" "$core/pcf8574.c"
        ;;
    mcp4725)
        programs=$scenario
        names='dac(read|write|writemillivolts)|delayms'
        count=4
        define=-DCRISP_STC89_MCP4725
        i2c_device=-DCRISP_I2C_DAC_ONLY
        i2c_define=-DCRISP_STC89_I2C
        set -- "$port/gpio-circuit.c" "$core/i2c_peripherals.c"
        ;;
    at24c02)
        programs=$scenario
        names='eeprom(readbyte|writebyte)'
        count=2
        define=-DCRISP_STC89_AT24C02
        i2c_define=-DCRISP_STC89_I2C
        set -- "$port/gpio-circuit.c"
        ;;
    ds3231)
        programs=$scenario
        names='rtc(readclock|second|minute|hour|weekday|day|month|year|setsecond|setminute|sethour|setweekday|setday|setmonth|setyear|oscillatorstopped|temperaturecode|clearoscillatorstop)'
        count=18
        define=-DCRISP_STC89_DS3231
        i2c_define=-DCRISP_STC89_I2C
        i2c_device=-DCRISP_I2C_RTC_ONLY
        set -- "$port/gpio-circuit.c" "$core/i2c_peripherals.c"
        ;;
    hd44780)
        programs=$scenario
        names='lcd16(begin|cursor|clear|put)'
        count=4
        define=-DCRISP_STC89_HD44780
        i2c_define=-DCRISP_STC89_I2C
        set -- "$port/gpio-circuit.c" "$core/hd44780.c"
        ;;
    lcd20)
        programs=$scenario
        names='lcd(16put|20(begin|clear|cursor)|capture|restore)'
        count=6
        define=-DCRISP_STC89_HD44780
        i2c_define=-DCRISP_STC89_I2C
        i2c_device="-DCRISP_STC89_LCD20 -DCRISP_STC89_FAST_I2C"
        transfer=i2c-transfer
        console_define=-DCRISP_STC89_LCD20_CONSOLE
        set -- "$port/gpio-circuit.c" "$core/hd44780.c"
        ;;
    bmp280)
        programs=$scenario
        names='bmp280(begin|sample|temperaturecode|pressure|temperaturetenthsc|pressuretenthshpa)'
        count=6
        define=-DCRISP_STC89_BMP280
        i2c_define=-DCRISP_STC89_I2C
        i2c_device="-DCRISP_STC89_FAST_I2C -DCRISP_BMP280_DECODER_ONLY -DCRISP_BMP280_FIXED32 -DCRISP_BMP280_COMPENSATION_EXPORT"
        transfer=i2c-transfer
        transfer_flags=$define
        set -- "$port/gpio-circuit.c" "$core/circuit_devices.c"
        ;;
    servo)
        programs=$scenario
        names='servopulse'
        count=1
        define=-DCRISP_STC89_SERVO
        transfer=servo-transfer
        set -- "$port/gpio-circuit.c"
        ;;
    sensor-snapshots)
        programs=$scenario
        names='tcs34725(begin|sample|clearbyte)|ina219(begin|sample|shuntbyte)|mpu6050(begin|sample|accelybyte)|veml7700(begin|sample|ambientbyte)|sgp30(sample|hydrogenbyte)'
        count=14
        define=-DCRISP_STC89_SENSOR_WORKBENCH
        i2c_define=-DCRISP_STC89_I2C
        i2c_device=-DCRISP_STC89_FAST_I2C
        transfer=i2c-transfer
        transfer_flags=$define
        set -- "$port/gpio-circuit.c"
        ;;
    tcs34725|ina219|mpu6050|veml7700|sgp30)
        programs=$scenario
        names="$scenario[a-z]+"
        case "$scenario" in
            tcs34725) sensor=1; count=8 ;;
            ina219) sensor=2; count=8 ;;
            mpu6050) sensor=3; count=12 ;;
            veml7700) sensor=4; count=5; transfer=i2c-transfer; i2c_device=-DCRISP_STC89_FAST_I2C ;;
            sgp30) sensor=5; count=3 ;;
        esac
        define="-DCRISP_STC89_SENSOR=$sensor"
        i2c_define=-DCRISP_STC89_I2C
        set -- "$port/gpio-circuit.c"
        ;;
    spi-sensors)
        programs=$scenario
        names='matrix(select|begin|row)|adc(select|readsingle)|light(begin|sample|highbyte)|angleraw|oledpage(begin|write)'
        count=11
        define=-DCRISP_STC89_SPI_WORKBENCH
        i2c_define=-DCRISP_STC89_I2C
        i2c_device=-DCRISP_STC89_FAST_I2C
        transfer="i2c-transfer spi-transfer"
        transfer_flags=$define
        set -- "$port/gpio-circuit.c"
        ;;
    max7219|mcp3008)
        programs=$scenario
        case "$scenario" in
            max7219)
                names='matrix[a-z]+'
                count=8
                i2c_device=-DCRISP_STC89_MAX7219 ;;
            mcp3008)
                names='adc(select|readsingle|readdifferential|readmillivolts)'
                count=4 ;;
        esac
        define=-DCRISP_STC89_SPI
        transfer=spi-transfer
        set -- "$port/gpio-circuit.c" "$core/spi_peripherals.c"
        ;;
    bh1750|as5600|ssd1306)
        programs=$scenario
        i2c_define=-DCRISP_STC89_I2C
        define=-DCRISP_STC89_FAST_I2C
        # The direct transport call avoids an indirect EM call and context
        # argument underneath the public ACK BASIC wrappers.
        i2c_define="$i2c_define -DCRISP_I2C_FIXED_EXCHANGE=crisp_stc89_i2c_exchange"
        transfer=i2c-transfer
        case "$scenario" in
            bh1750)
                names='light(begin|sample|lowbyte|highbyte|kilolux|luxremainder)'
                count=6
                i2c_device=-DCRISP_I2C_BH1750_ONLY ;;
            as5600)
                names='angle[a-z]+'
                count=7
                i2c_device=-DCRISP_I2C_AS5600_ONLY ;;
            ssd1306)
                names='oledpage(begin|write)'
                count=2
                i2c_device=-DCRISP_I2C_OLED_PAGE_ONLY ;;
        esac
        set -- "$port/gpio-circuit.c" "$core/circuit_devices.c"
        ;;
    oled-text|sh1106-text)
        programs=$scenario
        define=-DCRISP_STC89_FAST_I2C
        i2c_define=-DCRISP_STC89_I2C
        transfer=i2c-transfer
        console_define=-DCRISP_STC89_OLED_CONSOLE
        if [ "$scenario" = oled-text ]; then
            names='ssd1306begin|oled(fill|glyph)'
            column=0
        else
            names='sh1106begin|oled(fill|glyph)'
            column=2
        fi
        count=3
        i2c_device="-DCRISP_STC89_OLED_TEXT -DCRISP_STC89_OLED_COLUMN=$column"
        set -- "$port/gpio-circuit.c"
        ;;
    *) echo "Unknown STC89 example: $scenario" >&2; exit 2 ;;
esac

slice_bindings() {
    for source do
        awk -v names="$names" -v expected="$count" '
            /^#include/ { print }
            $0 ~ ("^(int|void) clb?(" names ")[(]") { keep=1; count++ }
            keep { print }
            /^}/ { keep=0 }
            END { if (count != expected || keep) exit 1 }
        ' "$source" > "${source##*/}"
    done
}
slice_bindings "$core/circuit_api.c"
if [ -z "${CRISPBASIC_PROGRAM:-}" ] && [ -n "${ACKDIR:-}" ]; then
    if [ -n "$i2c_define" ] || [ "$define" = -DCRISP_STC89_SPI ] || [ "$define" = -DCRISP_STC89_GPIO_MOTOR ]; then
        python3 "$lib/tools/generate-circuit-api.py" --ack-basic-direct "$names" "$count" > circuit_basic.c
    else
        slice_bindings "$lib/bindings/ack/circuit_basic.c"
    fi
fi
native_objs=
sdcc_objs=
for source do
    name=${source##*/}
    native_objs="$native_objs ${name%.c}.o"
    sdcc_objs="$sdcc_objs ${name%.c}.rel"
done

for transfer in $transfer; do
    # Feed the same instructions to both assemblers with their own directives.
    host_cc=${CC:-cc}
    if [ -z "${CRISPBASIC_PROGRAM:-}" ] && [ -n "${ACKDIR:-}" ]; then
        "$host_cc" -E -P -x assembler-with-cpp -DCRISP_STC89_ASM_ACK $transfer_flags "$port/$transfer.S" -o "$transfer.s"
        "${ACK:-$ACKDIR/bin/ack}" -mstc89 -c "$transfer.s"
        native_objs="$native_objs $transfer.o"
    fi
    if [ -n "${CRISPBASIC:-}${COWGOL_SOURCE:-}${LOGOC:-}" ]; then
        "$host_cc" -E -P -x assembler-with-cpp $transfer_flags "$port/$transfer.S" -o "$transfer.asm"
        "${SDAS8051:-sdas8051}" -lo "$transfer.asm"
        sdcc_objs="$sdcc_objs $transfer.rel"
    fi
done

if [ -z "${CRISPBASIC_PROGRAM:-}" ] && [ -n "${ACKDIR:-}" ]; then
    ack="${ACK:-$ACKDIR/bin/ack}"
    ack_font=
    if [ "$scenario" = oled-text ] || [ "$scenario" = sh1106-text ]; then
        python3 "$lib/tools/emit-oled-font.py" "$core/ssd1306_font.h" stc89 > oled-font.s
        "$ack" -mstc89 -c oled-font.s
        native_objs="$native_objs oled-font.o"
        ack_font=-DCRISP_STC89_ACK_FLASH_FONT
    fi
    ack_bindings="circuit_api.c circuit_basic.c"
    if [ "$scenario" = bmp280 ]; then ack_bindings=; fi
    "$ack" -mstc89 -O -ansi -I"$lib/include" "$define" $i2c_define $i2c_device ${ack_font:+"$ack_font"} \
        -c "$@" $ack_bindings
    if [ -n "$console_define" ] || [ "$scenario" = bmp280 ] || [ "$scenario" = gpio-motor-workbench ] || [ "$scenario" = sensor-snapshots ] || [ "$scenario" = i2c-peripherals ] || [ "$scenario" = spi-sensors ]; then
        # These polled programs can use the interrupt stack reserve.
        # Keep at least 64 bytes above static XRAM for the heap guard and EM stack.
        python3 - "$ACKDIR/share/ack/stc89/boot.o" "$console_define" <<'BOOT'
from pathlib import Path
import sys

boot = Path(sys.argv[1]).read_bytes()
renames = [(b".stacktop\0", b".oldstopx\0")]
if sys.argv[2]:
    renames.append((b".putc\0", b".prtc\0"))
for original, replacement in renames:
    assert len(original) == len(replacement) and boot.count(original) == 1, original
    boot = boot.replace(original, replacement)
Path("image-boot.o").write_bytes(boot)
BOOT
        sed -e 's|{PLATFORMDIR}/boot.o|image-boot.o|' -e 's|-m 0xb0|-m 0xc0|' "$ACKDIR/share/ack/descr/stc89" > stc89-image
        "$ack" -mstc89 -c "$example/application-stack.s"
    fi
    if [ -n "$console_define" ]; then
        # Capture literal BASIC PRINT output before sending it over I2C.
        "$ack" -mstc89 -O -ansi -I"$lib/include" "$define" $i2c_define $i2c_device \
            $ack_font "$console_define" -DCRISP_STC89_ACK_CAPTURE \
            -c -o display-provider.o "$port/gpio-circuit.c"
        "$ack" -mstc89 -c "$example/display-capture-ack.s"
        basic_display_objs=
        for obj in $native_objs; do
            case "$obj" in gpio-circuit.o) obj=display-provider.o ;; esac
            basic_display_objs="$basic_display_objs $obj"
        done
    fi
    ack_report=
    case "$scenario" in
        sensor-snapshots|i2c-peripherals|spi-sensors)
            "$ack" -mstc89 -O -ansi "$define" -c "$example/ack-peripheral-report.c"
            ack_report=ack-peripheral-report.o
            ;;
    esac
    mkdir -p "$out/ack-basic"
    basic_api=circuit_api.o
    if [ -n "$i2c_define" ] || [ "$define" = -DCRISP_STC89_SPI ] || [ "$define" = -DCRISP_STC89_GPIO_MOTOR ]; then
        basic_api=
    fi
    for program in $programs; do
        cp "$sources/$program.p" example.p
        cp "$sources/$program-ack.bas" example-ack.bas
        if [ "$scenario" = lcd20 ]; then
            "$ack" -mstc89 -O -ansi -I"$lib/include" -o "$out/$program.ihx" example.p $native_objs \
                "$core/lcd_circuit.c" "$lib/examples/circuit/z80-spi/pascal-array.c"
            "$ack" -m./stc89-image -O -o "$out/ack-basic/$program.ihx" example-ack.bas \
                $basic_display_objs display-capture-ack.o application-stack.o
        elif [ "$scenario" = oled-text ] || [ "$scenario" = sh1106-text ]; then
            "$ack" -mstc89 -O -ansi -I"$lib/include" -o "$out/$program.ihx" example.p $native_objs \
                "$core/ssd1306_circuit.c" "$lib/examples/circuit/z80-spi/pascal-array.c"
            "$ack" -m./stc89-image -O -ansi -I"$lib/include" \
                -o "$out/ack-basic/$program.ihx" example-ack.bas \
                $basic_display_objs display-capture-ack.o application-stack.o
        elif [ "$scenario" = bmp280 ]; then
            "$ack" -m./stc89-image -O -o "$out/$program.ihx" example.p $native_objs application-stack.o
            "$ack" -mstc89 -O -ansi -I"$lib/include" "$define" $i2c_define $i2c_device \
                -DCRISP_STC89_ACK_BMP_BASIC -c -o gpio-circuit.o "$port/gpio-circuit.c"
            "$ack" -m./stc89-image -O -ansi -o "$out/ack-basic/$program.ihx" example-ack.bas \
                $native_objs application-stack.o "$example/ack-peripheral-report.c"
        else
            pascal_report=
            pascal_target=stc89
            pascal_stack=
            if [ "$scenario" = i2c-peripherals ] || [ "$scenario" = spi-sensors ]; then pascal_report=$ack_report; fi
            if [ "$scenario" = spi-sensors ]; then
                pascal_target=./stc89-image
                pascal_stack=application-stack.o
            fi
            "$ack" -m"$pascal_target" -O -o "$out/$program.ihx" example.p \
                $native_objs circuit_api.o $pascal_stack $pascal_report
            basic_target=stc89
            basic_stack=
            if [ "$scenario" = gpio-motor-workbench ] || [ "$scenario" = sensor-snapshots ] || [ "$scenario" = i2c-peripherals ] || [ "$scenario" = spi-sensors ]; then
                basic_target=./stc89-image
                basic_stack=application-stack.o
            fi
            "$ack" -m"$basic_target" -O -o "$out/ack-basic/$program.ihx" example-ack.bas \
                $native_objs $basic_api circuit_basic.o $basic_stack $ack_report
        fi
    done
fi

sdcc=${SDCC:-sdcc}
capture_define=
compile_sdcc_provider() {
    model=$1
    shift
    for source in "$@" circuit_api.c; do
        "$sdcc" -mmcs51 "--model-$model" --stack-auto --std-c99 --opt-code-size \
            "$define" $i2c_define $i2c_device ${capture_define:+"$capture_define"} -I"$lib/include" -c "$source"
    done
}

if [ -n "${CRISPBASIC:-}" ]; then
    basic_out=$out/crispbasic
    if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
        programs=crispbasic
        basic_out=$out
    fi
    mkdir -p "$basic_out"
    compile_sdcc_provider small "$@"
    basic_text=
    if [ "$scenario" = hd44780 ] || [ "$scenario" = lcd20 ] || [ "$scenario" = i2c-peripherals ]; then
        "$sdcc" -mmcs51 --model-small --stack-auto --std-c99 --opt-code-size \
            -DCRISP_CIRCUIT_LCD_TEXT_ONLY -I"$lib/include" -c "$core/circuit_text.c"
        basic_text=circuit_text.rel
    elif [ "$scenario" = oled-text ] || [ "$scenario" = sh1106-text ]; then
        "$sdcc" -mmcs51 --model-small --stack-auto --std-c99 --opt-code-size \
            -DCRISP_CIRCUIT_OLED_TEXT_ONLY -I"$lib/include" -c "$core/circuit_text.c"
        basic_text=circuit_text.rel
    fi
    for program in $programs; do
        "$CRISPBASIC" compile "${CRISPBASIC_PROGRAM:-$sources/$program.bas}" --target stc89c52rc \
            --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" \
            --emit-c -o "$program.c"
        python3 "$lib/tools/prepare-stc89-basic-c.py" "$program.c" program.c
        "$sdcc" -mmcs51 --model-small --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 -I"$lib/include" \
            program.c $sdcc_objs circuit_api.rel $basic_text \
            -o "$basic_out/$program.ihx"
    done
fi

[ -z "${CRISPBASIC_PROGRAM:-}" ] || exit 0

case "$scenario" in
    i2c-peripherals|sensor-snapshots|spi-sensors) hold_workbench=1 ;;
    *) hold_workbench= ;;
esac

# SDCC startup jumps to main. Hold the final port state after the lesson returns.
hold_after_main() {
    sed 's/^int main(void)$/int crisp_board_program(void)/' program.c > board-program.c
    cat >> board-program.c <<'HALT'

int main(void)
{
    crisp_board_program();
    for (;;) {}
}
HALT
    mv board-program.c program.c
}

if [ -n "${COWGOL_SOURCE:-}" ]; then
    cowgol_bindings=$lib/bindings/circuit
    if [ "$scenario" != gpio-motor ]; then
        # The provider validates operands. Preserve the digit guard that
        # distinguishes Segment595Digit from the clear sentinel (16).
        awk -v names="$names" -v expected="$count" -v scenario="$scenario" '
            BEGIN { text=(scenario == "oled-text" || scenario == "sh1106-text") }
            /^sub / { keep=(tolower($0) ~ ("^sub cl(" names ")[(]") || text && /^sub ClOledText[(]/); if (keep) count++ }
            keep && !text && /^    if / && $0 !~ /[(](digit|row|page|column) / && scenario != "ssd1306" { skip=1 }
            keep && !skip { print }
            /^    end if;/ { skip=0 }
            /^end sub;/ { keep=0 }
            END { if (count != expected + text || keep || skip) exit 1 }
        ' "$cowgol_bindings/peripherals.coh" > peripherals.coh
        if [ "$scenario" = hd44780 ] || [ "$scenario" = lcd20 ]; then
            cp "$cowgol_bindings/lcd-text.coh" .
        fi
        cowgol_bindings=$work
    fi
    mkdir -p "$out/cowgol"
    cowgol_model=large
    if [ "$scenario" = i2c-peripherals ]; then cowgol_model=small; fi
    compile_sdcc_provider "$cowgol_model" "$@"
    "$sdcc" -mmcs51 "--model-$cowgol_model" --stack-auto --std-c99 --opt-code-size \
        -c "$example/sdcc-console.c"
    cc=${COWGOL_HOST_CC:-cc}
    for program in $programs; do
        python3 "$COWGOL_SOURCE/scripts/compile.py" "$sources/$program.cow" \
            --bootstrap-cc "$cc" --cc "$cc" --profile embedded-console --ram-size 64 --emit c \
            -I "$cowgol_bindings" -I "$lib/bindings/cowgol/cgen" -o cowgol.c
        # Keep SDCC's address-space tag on Cgen workspace pointers. Use
        # same-type arithmetic for the static arena end, and halt on errors.
        sed -e 's/exit(1);/for (;;) {}/g' \
            -e 's/)(intptr_t)(ws+/)(ws+/g' \
            -e 's@i8\* __himem = .*;@i8* __himem = \&ram[COWGOL_RAM_SIZE / 8];@' \
            cowgol.c > program.c
        if [ "$scenario" = bmp280 ] || [ "$scenario" = gpio-peripherals ] || [ "$scenario" = gpio-motor-workbench ] ||
           [ "$scenario" = sensor-snapshots ] || [ "$scenario" = i2c-peripherals ] || [ "$scenario" = spi-sensors ]; then
            python3 "$lib/tools/prepare-stc89-cowgol-c.py" program.c compact.c
            mv compact.c program.c
        fi
        if [ "$cowgol_model" = small ]; then
            # Keep the Cgen arena in XRAM while using near storage for the
            # provider and console, which reduces instruction count.
            sed -e 's/^static i8 ram\[/static __xdata i8 ram[/' \
                -e 's/^static i8 workspace\[/static __xdata i8 workspace[/' program.c > arena.c
            mv arena.c program.c
        fi
        if [ -n "$hold_workbench" ] || [ "$define" = -DCRISP_STC89_LED_PWM ] ||
           [ "$define" = -DCRISP_STC89_GPIO_PERIPHERALS ] || [ "$define" = -DCRISP_STC89_GPIO_MOTOR ]; then
            hold_after_main
        fi
        "$sdcc" -mmcs51 "--model-$cowgol_model" --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 \
            -D__BYTE_ORDER__=1234 -D__ORDER_BIG_ENDIAN__=4321 -I"$lib/include" \
            program.c sdcc-console.rel $sdcc_objs \
            -o "$out/cowgol/$program.ihx"
    done
fi

if [ -n "${LOGOC:-}" ]; then
    mkdir -p "$out/logo"
    capture_define=$console_define
    compile_sdcc_provider large "$@"
    "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
        ${console_define:+"$console_define"} -c "$example/sdcc-console.c"
    for program in $programs; do
        # SDCC cannot discard the rest of the generated binding at link time.
        awk -v names="$names" -v expected="$count" -v scenario="$scenario" '
            $0 ~ ("^to cl(" names ")( |$)") { keep=1; count++ }
            keep && (scenario == "gpio-motor" || scenario == "gpio-motor-workbench" || scenario == "max7219" || scenario == "ssd1306" || $1 != "if" || $2 == ":digit") { print }
            /^end$/ { keep=0 }
            END { if (count != expected || keep) exit 1 }
        ' "$lib/bindings/circuit/peripherals.lgo" > program.lgo
        if [ -n "$i2c_define" ]; then
            # The compact 8051 Logo target only accepts scalar call operands.
            awk '
                /^  output / && /[(]:scl [*] 128 [+] :sda[)]/ {
                    print "  if notequalp :scl 6 [output -1]"
                    print "  if notequalp :sda 7 [output -1]"
                    sub(/[(]:scl [*] 128 [+] :sda[)]/, "775")
                }
                /^  output / && /[(]:page [*] 128 [+] :column[)]/ {
                    print "  localmake \"position :page"
                    for (shift = 0; shift < 7; shift++)
                        print "  make \"position (:position + :position)"
                    sub(/[(]:page [*] 128 [+] :column[)]/, "(:position + :column)")
                }
                { print }
            ' program.lgo > fixed-pin.lgo
            mv fixed-pin.lgo program.lgo
        fi
        if [ "$scenario" = oled-text ] || [ "$scenario" = sh1106-text ]; then
            cat "$lib/bindings/circuit/oled-console.lgo" >> program.lgo
        fi
        cat "$sources/$program.lgo" >> program.lgo
        "$LOGOC" --target mcs51 program.lgo -o program.c
        if [ -n "$hold_workbench" ] || [ -n "$console_define" ] || [ "$scenario" = bmp280 ] || [ "$scenario" = servo ] ||
           [ "$define" = -DCRISP_STC89_LED_PWM ] || [ "$define" = -DCRISP_STC89_GPIO_PERIPHERALS ] || [ "$define" = -DCRISP_STC89_GPIO_MOTOR ]; then
            hold_after_main
        fi
        "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 \
            program.c sdcc-console.rel $sdcc_objs circuit_api.rel \
            -o "$out/logo/$program.ihx"
    done
fi
