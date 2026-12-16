#!/usr/bin/env python3
"""Build an Arduino IDE installable CrispLib ZIP from the checked-out sources."""
import argparse
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="destination ZIP file")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    arduino = root / "bindings" / "arduino"
    with ZipFile(args.output, "x", compression=ZIP_DEFLATED) as archive:
        files = [arduino / "library.properties", *sorted((arduino / "src").glob("*.h")),
                 *sorted((arduino / "src").glob("*.cpp")),
                 *sorted((arduino / "examples").glob("*/*.ino"))]
        for path in files:
            archive.write(path, f"CrispLib/{path.relative_to(arduino).as_posix()}")

        readme = (arduino / "README.md").read_text(encoding="utf-8")
        docs = {
            "../../examples/circuit/elegoo-uno-kit/README.md": ("docs/UNO-kit.md", {
                "../../../bindings/arduino/README.md": "../README.md",
                "../../../bindings/micropython/uno_kit.py": "python/uno_kit.py",
                "(micropython_pico.py)": "(python/micropython_pico.py)",
                "(circuitpython_clock.py)": "(python/circuitpython_clock.py)",
                "(circuitpython_dht11.py)": "(python/circuitpython_dht11.py)",
                "(python_keypad.py)": "(python/python_keypad.py)",
                "../../../bindings/micropython/keypad4x4.py": "python/keypad4x4.py",
                "(python_lcd_entry.py)": "(python/python_lcd_entry.py)",
                "(python_matrix_chain.py)": "(python/python_matrix_chain.py)",
                "(python_encoder_capture.py)": "(python/python_encoder_capture.py)",
                "../../../bindings/micropython/lcd1602.py": "python/lcd1602.py",
                "../../../bindings/micropython/max7219.py": "python/max7219.py",
                "../../../bindings/micropython/rotary_encoder.py": "python/rotary_encoder.py",
                "(max7219-chain-native.md)": "(MAX7219-native.md)",
                "(cowgol-native.md)": "(Cowgol-native.md)",
                "rotary-encoder.md": "Rotary-encoder.md",
                "(python_imu.py)": "(python/python_imu.py)",
                "(micropython_seven_segment.py)": "(python/micropython_seven_segment.py)",
                "../../../docs/uno-kit-native.md": "UNO-kit-native.md",
                "../../../docs/circuit-api/ir-nec.md": "IR-NEC.md",
                "../nrf24/README.md": "nRF24L01.md",
                "../../../docs/circuit-api/analog-kit.md": "Analog-kit.md",
                "../../../docs/circuit-api/uno-kit-io.md": "Uno-kit-io.md",
                "../../../docs/circuit-api/rgb-led.md": "RGB-LED.md",
                "../../../docs/circuit-api/pir.md": "PIR.md",
                "../../../docs/circuit-api/sound.md": "Sound.md",
                "servo-sg90.md": "SG90.md",
                "eeprom-block.md": "EEPROM-block.md",
                "(mfrc522.md)": "(MFRC522.md)",
            }),
            "../../docs/uno-kit-native.md": ("docs/UNO-kit-native.md", {
                "../examples/circuit/elegoo-uno-kit/README.md": "UNO-kit.md",
                "../examples/circuit/elegoo-uno-kit/mfrc522.md": "MFRC522.md",
                "../examples/circuit/elegoo-uno-kit/servo-sg90-native.md": "SG90-native.md",
                "../examples/circuit/elegoo-uno-kit/eeprom-block.md": "EEPROM-block.md",
                "../examples/circuit/elegoo-uno-kit/max7219-chain-native.md": "MAX7219-native.md",
                "../examples/circuit/elegoo-uno-kit/cowgol-native.md": "Cowgol-native.md",
                "../examples/circuit/elegoo-uno-kit/rotary-encoder.md": "Rotary-encoder.md",
                "../examples/circuit/nrf24/README.md": "nRF24L01.md",
                "../examples/circuit/elegoo-uno-kit/calibration-uno.json": "circuits/calibration-uno.json",
                "../examples/circuit/elegoo-uno-kit/ds1307-uno.json": "circuits/ds1307-uno.json",
                "../examples/circuit/elegoo-uno-kit/mfrc522-uno.json": "circuits/mfrc522-uno.json",
                "../examples/circuit/elegoo-uno-kit/infrared-send-uno.json": "circuits/infrared-send-uno.json",
                "../examples/circuit/elegoo-uno-kit/qmi8658c-uno.json": "circuits/qmi8658c-uno.json",
                "(circuit-api/ir-nec.md)": "(IR-NEC.md)",
                "../examples/circuit/atmega328p/": "native/",
                "../bindings/circuit/": "native/",
                "../tools/test-uno-kit-rgb-avr.mjs": "replay/test-uno-kit-rgb-avr.mjs",
                "../tools/test-uno-kit-analog-avr.mjs": "replay/test-uno-kit-analog-avr.mjs",
                "../tools/test-uno-kit-gpio-avr.mjs": "replay/test-uno-kit-gpio-avr.mjs",
                "../tools/test-uno-kit-nrf24-paired.mjs": "replay/test-uno-kit-nrf24-paired.mjs",
                "../tools/test-uno-kit-ir-transmit-avr.mjs": "replay/test-uno-kit-ir-transmit-avr.mjs",
                "../tests/uno-kit-pir-native.c": "replay/uno-kit-pir-native.c",
                "../tests/uno-kit-sound-native.c": "replay/uno-kit-sound-native.c",
                "../tests/uno-kit-signals-native.c": "replay/uno-kit-signals-native.c",
                "../tests/replay-uno-kit-eeprom.mjs": "replay/replay-uno-kit-eeprom.mjs",
                "../tests/replay-uno-kit-max7219-chain.mjs": "replay/replay-uno-kit-max7219-chain.mjs",
                "../tests/replay-uno-kit-encoder-irq.mjs": "replay/replay-uno-kit-encoder-irq.mjs",
                "../tests/replay-uno-kit-servo.mjs": "replay/replay-uno-kit-servo.mjs",
                "../tests/replay-uno-kit-nrf24.mjs": "replay/replay-uno-kit-nrf24.mjs",
                "../tools/": "https://github.com/CrispStrobe/CrispLib/tree/main/tools/",
                "../tests/": "https://github.com/CrispStrobe/CrispLib/tree/main/tests/",
                "circuit-api/analog-kit.md": "Analog-kit.md",
                "circuit-api/uno-kit-io.md": "Uno-kit-io.md",
                "circuit-api/rgb-led.md": "RGB-LED.md",
                "circuit-api/pir.md": "PIR.md",
                "circuit-api/sound.md": "Sound.md",
                "(atmega328p-sensor-snapshots.md)": "(https://github.com/CrispStrobe/CrispLib/blob/main/docs/atmega328p-sensor-snapshots.md)",
            }),
            "../../docs/circuit-api/analog-kit.md": ("docs/Analog-kit.md", {
                "../../bindings/arduino/examples/": "../examples/",
                "(../uno-kit-native.md)": "(UNO-kit-native.md)",
                "../../examples/circuit/elegoo-uno-kit/python_analog.py": "python/python_analog.py",
                "../../examples/circuit/elegoo-uno-kit/python_calibration.py": "python/python_calibration.py",
                "../../examples/circuit/elegoo-uno-kit/calibration-uno.json": "circuits/calibration-uno.json",
                "../../examples/circuit/atmega328p/": "native/",
                "../../bindings/micropython/analog_kit.py": "python/analog_kit.py",
                "(sound.md)": "(Sound.md)",
            }),
            "../../docs/circuit-api/uno-kit-io.md": ("docs/Uno-kit-io.md", {
                "../../bindings/arduino/examples/": "../examples/",
                "../../examples/circuit/atmega328p/": "native/",
                "../../examples/circuit/elegoo-uno-kit/eeprom-block.md": "EEPROM-block.md",
                "../../examples/circuit/elegoo-uno-kit/python_timed_outputs.py": "python/python_timed_outputs.py",
                "../../bindings/micropython/timed_outputs.py": "python/timed_outputs.py",
                "../../tests/uno-kit-signals-native.c": "replay/uno-kit-signals-native.c",
                "(../uno-kit-native.md)": "(UNO-kit-native.md)",
            }),
            "../../examples/circuit/elegoo-uno-kit/eeprom-block.md": ("docs/EEPROM-block.md", {
                "../../../docs/uno-kit-native.md": "UNO-kit-native.md",
                "../../../docs/circuit-api/uno-kit-io.md": "Uno-kit-io.md",
                "../../../bindings/arduino/examples/": "../examples/",
                "../../../tests/replay-uno-kit-eeprom.mjs": "replay/replay-uno-kit-eeprom.mjs",
                "../atmega328p/": "native/",
            }),
            "../../examples/circuit/elegoo-uno-kit/max7219-chain-native.md": ("docs/MAX7219-native.md", {
                "../../../docs/uno-kit-native.md": "UNO-kit-native.md",
                "../../../bindings/arduino/examples/": "../examples/",
                "../../../tests/replay-uno-kit-max7219-chain.mjs": "replay/replay-uno-kit-max7219-chain.mjs",
                "../atmega328p/": "native/",
            }),
            "../../examples/circuit/elegoo-uno-kit/cowgol-native.md": ("docs/Cowgol-native.md", {
                "../../../docs/uno-kit-native.md": "UNO-kit-native.md",
                "(max7219-chain-native.md)": "(MAX7219-native.md)",
                "../atmega328p/": "native/",
            }),
            "../../examples/circuit/elegoo-uno-kit/rotary-encoder.md": ("docs/Rotary-encoder.md", {
                "../../../docs/uno-kit-native.md": "UNO-kit-native.md",
                "../../../bindings/arduino/examples/": "../examples/",
                "../../../bindings/micropython/rotary_encoder.py": "python/rotary_encoder.py",
                "(python_encoder_capture.py)": "(python/python_encoder_capture.py)",
                "../atmega328p/": "native/",
            }),
            "../../docs/circuit-api/rgb-led.md": ("docs/RGB-LED.md", {
                "../../bindings/arduino/examples/": "../examples/",
                "../../examples/circuit/atmega328p/": "native/",
                "../uno-kit-native.md": "UNO-kit-native.md",
                "../../examples/circuit/elegoo-uno-kit/python_rgb.py": "python/python_rgb.py",
                "../../bindings/micropython/rgb_led.py": "python/rgb_led.py",
            }),
            "../../docs/circuit-api/pir.md": ("docs/PIR.md", {
                "../../bindings/arduino/README.md": "../README.md",
                "../../bindings/arduino/examples/": "../examples/",
                "../../examples/circuit/atmega328p/": "native/",
                "../uno-kit-native.md": "UNO-kit-native.md",
                "../../examples/circuit/elegoo-uno-kit/python_pir.py": "python/python_pir.py",
                "../../bindings/micropython/pir.py": "python/pir.py",
            }),
            "../../docs/circuit-api/sound.md": ("docs/Sound.md", {
                "../../bindings/arduino/README.md": "../README.md",
                "../../bindings/arduino/examples/": "../examples/",
                "../../examples/circuit/atmega328p/": "native/",
                "../../examples/circuit/elegoo-uno-kit/python_sound.py": "python/python_sound.py",
                "../../bindings/micropython/sound.py": "python/sound.py",
                "../uno-kit-native.md": "UNO-kit-native.md",
                "../../tests/uno-kit-sound-native.c": "replay/uno-kit-sound-native.c",
            }),
            "../../examples/circuit/elegoo-uno-kit/servo-sg90.md": ("docs/SG90.md", {
                "../../../bindings/arduino/examples/": "../examples/",
                "../../../docs/circuit-api/servo.md": "https://github.com/CrispStrobe/CrispLib/blob/main/docs/circuit-api/servo.md",
                "../../../bindings/micropython/servo_sg90.py": "python/servo_sg90.py",
                "(python_servo.py)": "(python/python_servo.py)",
                "(servo-sg90-native.md)": "(SG90-native.md)",
                "../../../tests/replay-arduino-uno-servo.mjs": "replay/replay-arduino-uno-servo.mjs",
                "../../../tests/fixtures/arduino/uno-sg90-smoke/uno-sg90-smoke.ino": "replay/uno-sg90-smoke.ino",
            }),
            "../../examples/circuit/elegoo-uno-kit/servo-sg90-native.md": ("docs/SG90-native.md", {
                "(servo-sg90.md)": "(SG90.md)",
                "../../../docs/uno-kit-native.md": "UNO-kit-native.md",
                "../atmega328p/": "native/",
                "../../../tests/replay-uno-kit-servo.mjs": "replay/replay-uno-kit-servo.mjs",
            }),
            "../../docs/circuit-api/ir-nec.md": ("docs/IR-NEC.md", {
                "../../bindings/arduino/README.md": "../README.md",
                "../../bindings/arduino/examples/": "../examples/",
                "../../examples/circuit/atmega328p/": "native/",
                "../../examples/circuit/elegoo-uno-kit/infrared-send-uno.json": "circuits/infrared-send-uno.json",
                "../../bindings/micropython/ir_nec.py": "python/ir_nec.py",
                "../../examples/circuit/elegoo-uno-kit/micropython_pico_nec_send.py": "python/micropython_pico_nec_send.py",
                "../../examples/circuit/elegoo-uno-kit/micropython_esp32_nec_send.py": "python/micropython_esp32_nec_send.py",
                "../../examples/circuit/elegoo-uno-kit/circuitpython_pico_nec_send.py": "python/circuitpython_pico_nec_send.py",
                "node tools/test-uno-kit-ir-transmit-avr.mjs": "node docs/replay/test-uno-kit-ir-transmit-avr.mjs",
                "../uno-kit-native.md": "UNO-kit-native.md",
            }),
            "../../examples/circuit/elegoo-uno-kit/mfrc522.md": ("docs/MFRC522.md", {}),
            "../../docs/elegoo-uno-starter-kit.md": ("docs/UNO-kit-coverage.md", {
                "../bindings/arduino/README.md": "../README.md",
                "uno-kit-native.md": "UNO-kit-native.md",
                "(circuit-api/analog-kit.md)": "(Analog-kit.md)",
                "circuit-api/uno-kit-io.md": "Uno-kit-io.md",
                "circuit-api/rgb-led.md": "RGB-LED.md",
                "circuit-api/pir.md": "PIR.md",
                "circuit-api/sound.md": "Sound.md",
                "../examples/circuit/elegoo-uno-kit/servo-sg90.md": "SG90.md",
                "../examples/circuit/elegoo-uno-kit/eeprom-block.md": "EEPROM-block.md",
                "../examples/circuit/elegoo-uno-kit/max7219-chain-native.md": "MAX7219-native.md",
                "../examples/circuit/elegoo-uno-kit/rotary-encoder.md": "Rotary-encoder.md",
                "../examples/circuit/elegoo-uno-kit/README.md": "UNO-kit.md",
            }),
            "../../examples/circuit/nrf24/README.md": ("docs/nRF24L01.md", {
                "../../../include/crisp/nrf24.h": "../src/crisp/nrf24.h",
                "../../../include/crisp/uno_kit_nrf24.h": "../src/crisp/uno_kit_nrf24.h",
                "../../../c/ports/atmega328p/uno-kit-nrf24-logo.c": "native/uno-kit-nrf24-logo.c",
                "../../../bindings/arduino/examples/RadioLink/RadioLink.ino": "../examples/RadioLink/RadioLink.ino",
                "../../../bindings/arduino/examples/RadioPackets/RadioPackets.ino": "../examples/RadioPackets/RadioPackets.ino",
                "../../../bindings/arduino/examples/RadioNetwork/RadioNetwork.ino": "../examples/RadioNetwork/RadioNetwork.ino",
                "../../../tests/fixtures/arduino/rf24-upstream-peer/rf24-upstream-peer.ino": "replay/rf24-upstream-peer.ino",
                "../../../docs/uno-kit-native.md": "UNO-kit-native.md",
                "../atmega328p/": "native/",
                "../../../bindings/micropython/nrf24.py": "python/nrf24.py",
                "(micropython_packets.py)": "(python/micropython_packets.py)",
                "(micropython_network.py)": "(python/micropython_network.py)",
                "(circuitpython_network.py)": "(python/circuitpython_network.py)",
                "../../../bindings/circuitpython/nrf24_circuitpython.py": "python/nrf24_circuitpython.py",
                "node tools/test-uno-kit-nrf24-paired.mjs": "node docs/replay/test-uno-kit-nrf24-paired.mjs",
                "node tools/test-nrf24-python-bw-board.mjs": "node docs/replay/test-nrf24-python-bw-board.mjs",
                "-I../../../include": "-I../src",
                "../../../c/core/nrf24.c": "../src/nrf24.c",
            }),
        }
        for source, (target, links) in docs.items():
            document = (arduino / source).read_text(encoding="utf-8")
            for old, new in links.items():
                document = document.replace(old, new)
            archive.writestr(f"CrispLib/{target}", document)
            readme = readme.replace(source, target)
        archive.writestr("CrispLib/README.md", readme)
        for relative in ("bindings/micropython/uno_kit.py",
                         "bindings/micropython/keypad4x4.py",
                         "bindings/micropython/lcd1602.py",
                         "bindings/micropython/max7219.py",
                         "bindings/micropython/rotary_encoder.py",
                         "examples/circuit/elegoo-uno-kit/circuitpython_dht11.py",
                         "examples/circuit/elegoo-uno-kit/python_keypad.py",
                         "examples/circuit/elegoo-uno-kit/python_lcd_entry.py",
                         "examples/circuit/elegoo-uno-kit/python_matrix_chain.py",
                         "examples/circuit/elegoo-uno-kit/python_encoder_capture.py",
                         "examples/circuit/elegoo-uno-kit/micropython_pico.py",
                         "examples/circuit/elegoo-uno-kit/circuitpython_clock.py",
                         "examples/circuit/elegoo-uno-kit/python_imu.py",
                         "examples/circuit/elegoo-uno-kit/micropython_seven_segment.py",
                         "examples/circuit/elegoo-uno-kit/python_analog.py",
                         "examples/circuit/elegoo-uno-kit/python_calibration.py",
                         "examples/circuit/elegoo-uno-kit/python_rgb.py",
                         "examples/circuit/elegoo-uno-kit/python_pir.py",
                         "examples/circuit/elegoo-uno-kit/python_servo.py",
                         "examples/circuit/elegoo-uno-kit/python_sound.py",
                         "examples/circuit/elegoo-uno-kit/micropython_pico_nec_send.py",
                         "examples/circuit/elegoo-uno-kit/micropython_esp32_nec_send.py",
                         "examples/circuit/elegoo-uno-kit/circuitpython_pico_nec_send.py",
                         "examples/circuit/elegoo-uno-kit/python_timed_outputs.py",
                         "examples/circuit/nrf24/micropython_packets.py",
                         "examples/circuit/nrf24/micropython_network.py",
                         "examples/circuit/nrf24/circuitpython_network.py",
                         "bindings/circuitpython/nrf24_circuitpython.py",
                         "bindings/micropython/pir.py",
                         "bindings/micropython/rgb_led.py",
                         "bindings/micropython/servo_sg90.py",
                         "bindings/micropython/sound.py",
                         "bindings/micropython/ir_nec.py",
                         "bindings/micropython/nrf24.py",
                         "bindings/micropython/timed_outputs.py",
                         "bindings/micropython/analog_kit.py"):
            path = root / relative
            archive.write(path, f"CrispLib/docs/python/{path.name}")

        for relative in ("uno-kit-native.json", "uno-kit-native.p.inc"):
            archive.write(root / "bindings" / "circuit" / relative, f"CrispLib/docs/native/{relative}")
        for relative in ("bindings/ack/uno_kit_basic.c",
                         "bindings/cowgol/cgen/uno-kit-console.coh",
                         "bindings/cowgol/cgen/uno-kit-controls.coh",
                         "bindings/cowgol/cgen/uno-kit-max7219.coh"):
            path = root / relative
            archive.write(path, f"CrispLib/docs/native/{path.name}")
        for relative in ("tools/test-uno-kit-rgb-avr.mjs", "tools/test-uno-kit-analog-avr.mjs",
                         "tools/test-uno-kit-nrf24-paired.mjs",
                         "tools/test-nrf24-python-bw-board.mjs",
                         "tools/test-uno-kit-ir-transmit-avr.mjs",
                         "tools/test-uno-kit-gpio-avr.mjs",
                         "tests/uno-kit-pir-native.c", "tests/uno-kit-sound-native.c",
                         "tests/uno-kit-signals-native.c", "tests/replay-uno-kit-eeprom.mjs",
                         "tests/replay-uno-kit-max7219-chain.mjs",
                         "tests/replay-uno-kit-nrf24.mjs",
                         "tests/fixtures/arduino/rf24-upstream-peer/rf24-upstream-peer.ino",
                         "tests/replay-uno-kit-encoder-irq.mjs", "tests/uno-kit-encoder-irq.c",
                         "tests/replay-arduino-uno-encoder.mjs",
                         "tests/replay-arduino-uno-servo.mjs", "tests/replay-uno-kit-servo.mjs",
                         "tests/fixtures/arduino/uno-sg90-smoke/uno-sg90-smoke.ino"):
            path = root / relative
            archive.write(path, f"CrispLib/docs/replay/{path.name}")
        archive.write(root / "tests/replay-nrf24-python.py", "CrispLib/docs/tests/replay-nrf24-python.py")
        for name in ("uno-kit", "uno-kit-clock", "uno-kit-imu", "uno-kit-infrared", "uno-kit-infrared-send", "uno-kit-rfid",
                     "uno-kit-lcd", "uno-kit-stepper", "uno-kit-inputs", "uno-kit-sensing",
                     "uno-kit-nrf24-send", "uno-kit-nrf24-receive", "uno-kit-analog",
                     "uno-kit-signals", "uno-kit-eeprom", "uno-kit-rgb", "uno-kit-pir", "uno-kit-servo",
                     "uno-kit-calibration", "uno-kit-sound",
                     "uno-kit-cooperative-signals", "uno-kit-eeprom-block",
                     "uno-kit-lcd-entry", "uno-kit-max7219-chain", "uno-kit-encoder-capture"):
            for ext in ("bas", "p"):
                filename = f"{name}.{ext}"
                archive.write(root / "examples" / "circuit" / "atmega328p" / filename,
                              f"CrispLib/docs/native/{filename}")
        for filename in ("uno-kit-servo.c", "uno-kit-eeprom-block.c",
                         "uno-kit-inputs-hold.c", "uno-kit-inputs-hold.lgo",
                         "uno-kit-lcd-entry.c", "uno-kit-lcd-entry.lgo",
                         "uno-kit-max7219-chain.c", "uno-kit-max7219-chain.lgo",
                         "uno-kit-encoder-capture.c", "uno-kit-encoder-capture.lgo",
                         "uno-kit-calibration.c", "uno-kit-calibration.lgo",
                         "uno-kit-sound.c", "uno-kit-sound.lgo",
                         "uno-kit-nrf24-send.c", "uno-kit-nrf24-receive.lgo",
                         "uno-kit-nrf24-packets-send.c", "uno-kit-nrf24-packets-receive.lgo",
                         "uno-kit-nrf24-packets-send.p", "uno-kit-nrf24-packets-receive.bas",
                         "uno-kit-nrf24-network-send.p", "uno-kit-nrf24-network-receive.bas",
                         "uno-kit-nrf24-network-send.c", "uno-kit-nrf24-network-receive.lgo",
                         "uno-kit-nrf24-queue-send.p", "uno-kit-nrf24-queue-send.bas",
                         "uno-kit-nrf24-queue-send.c", "uno-kit-nrf24-queue-send.lgo",
                         "uno-kit-nrf24-duplex-send.c", "uno-kit-nrf24-duplex-receive.p",
                         "uno-kit-infrared-send.c", "uno-kit-infrared-send.lgo",
                         "ack-uno-kit-encoder-irq.s"):
            archive.write(root / "examples/circuit/atmega328p" / filename,
                          f"CrispLib/docs/native/{filename}")
        for name in ("uno-kit-lcd-entry", "uno-kit-max7219-chain",
                     "uno-kit-inputs-hold", "uno-kit-encoder-capture"):
            for filename in (f"{name}-ack.bas", f"{name}.cow"):
                archive.write(root / "examples/circuit/atmega328p" / filename,
                              f"CrispLib/docs/native/{filename}")
        archive.write(root / "examples/circuit/atmega328p/ack-uno-kit-basic-runtime.s",
                      "CrispLib/docs/native/ack-uno-kit-basic-runtime.s")
        for name in ("calibration", "ds1307", "infrared-send", "mfrc522", "qmi8658c"):
            filename = f"{name}-uno.json"
            archive.write(root / "examples/circuit/elegoo-uno-kit" / filename,
                          f"CrispLib/docs/circuits/{filename}")

        for name in ("analog_kit", "ds1307", "hd44780_gpio", "ir_nec", "ir_nec_encode", "mfrc522", "nrf24",
                     "pir", "qmi8658c", "rgb_led", "seven_segment", "sound", "spi_peripherals", "uno_kit"):
            archive.write(root / "c" / "core" / f"{name}.c", f"CrispLib/src/{name}.c")
        for name in ("analog_kit", "ds1307", "hd44780_gpio", "ir_nec", "mfrc522", "nrf24",
                     "pir", "qmi8658c", "rgb_led", "seven_segment", "sound", "spi_peripherals",
                     "i2c_peripherals", "uno_kit"):
            archive.write(root / "include" / "crisp" / f"{name}.h", f"CrispLib/src/crisp/{name}.h")
        archive.write(root / "include/crisp/uno_kit_nrf24.h", "CrispLib/src/crisp/uno_kit_nrf24.h")
        archive.write(root / "c/ports/atmega328p/uno-kit-nrf24-logo.c", "CrispLib/docs/native/uno-kit-nrf24-logo.c")
        archive.write(root / "include/crisp/uno_kit_infrared_tx.h", "CrispLib/src/crisp/uno_kit_infrared_tx.h")
        archive.write(root / "c/ports/atmega328p/uno-kit-infrared-tx.c", "CrispLib/src/uno-kit-infrared-tx.c")
        archive.write(root / "examples/circuit/nrf24/uno.c", "CrispLib/docs/uno.c")
        archive.write(root / "LICENSE", "CrispLib/LICENSE")


if __name__ == "__main__":
    main()
