"""Render Circuit reference pages from the named signatures."""
# SPDX-License-Identifier: MIT
import json
import re
import runpy
from pathlib import Path

LABELS = {'ack': 'ACK EM BASIC', 'basic': 'CrispBASIC', 'logo': 'CrispLogo',
          'cowgol': 'Cowgol', 'pascal': 'ACK Pascal'}
FENCES = {'ack': 'basic', 'basic': 'basic', 'logo': 'logo', 'cowgol': 'cowgol', 'pascal': 'pascal'}
USAGE = runpy.run_path(str(Path(__file__).with_name('circuit-api-usage.py')))['USAGE']

TICK = chr(96)

ARGUMENTS = {
    'field': 'Zero-based clock field. Pass 0 for seconds, 1 for minutes, 2 for hours, 3 for weekday, 4 for day of month, 5 for month, or 6 for the year since 2000.',
    'port': 'Use 0 for port A or 1 for port B.',
    'direction_mask': 'Eight-bit direction mask. Set a bit for each input and clear it for each output.',
    'pullup_mask': 'Eight-bit pull-up mask. Set a bit to enable that pin’s weak pull-up.',
    'levels': 'Eight-bit output latch value. Bit 0 corresponds to pin 0.',
    'row_mask': 'Eight-bit row pattern. Bit 0 is column 0 on the example wiring.',
    'decimal_point': '0 turns the decimal point off and 1 turns it on.',
    'active_level': 'Electrical level when the button is pressed, 0 or 1.',
    'previous_state': 'State held immediately before the latest scan or poll.',
    'current_state': 'Packed state returned by the latest scan or poll.',
    'port_value': 'Previously sampled byte, 0–255.',
    'latch_value': 'Last byte written to the output latch, 0–255.',
    'bit_index': 'Bit number from 0 (least significant) to 7.',
    'update_mask': 'Byte with a 1 for each output bit to change.',
    'high_bits': 'Byte containing the requested values for the masked bits.',
    'key_state': 'Packed keypad state. Initialize to 0 and keep the result of each successful scan.',
    'scan_result': 'Raw keypad position, 0 for no key, or −2 for an ambiguous scan.',
    'key_position': 'Row-major position from 1–16, or 0 for no key.',
    'axis': 'Axis index. Use 0 for X, 1 for Y, or 2 for Z.',
    'zero_code': 'Raw angle code at the chosen zero position, from 0 to 4095.',
    'color_channel': 'Use 0 for clear, 1 for red, 2 for green, or 3 for blue.',
    'target_mv': 'Requested DAC voltage in millivolts, between zero and the reference.',
    'measured_mv': 'Measured TMP36 output in millivolts, 0–5500.',
    'shunt_milliohms': 'Actual resistance of the shunt in milliohms, 1–32767.',
    'scl': 'Circuit pin number for the I²C clock.', 'sda': 'Circuit pin number for I²C data.',
    'year': 'Full Gregorian year, 2000–2099.', 'month': 'Calendar month, 1–12.',
    'day': 'Day of the month, within the selected month and year.',
    'hour': 'Hour in 24-hour time, 0–23.', 'minute': 'Minute, 0–59.', 'second': 'Second, 0–59.',
    'address': 'Unshifted 7-bit I²C address.', 'pin': 'Circuit pin number for the board.',
    'level': 'Digital level, 0 or 1.', 'milliseconds': 'Delay in milliseconds, 0–32767.',
    'period': 'Length of one PWM cycle in milliseconds.', 'duty': 'High-time percentage, 0–100.',
    'cycles': 'Number of PWM cycles.', 'enable': 'Pin for the L293D enable input.',
    'input1': 'Pin for bridge input 1.', 'input2': 'Pin for bridge input 2.',
    'motor': 'Handle returned by MotorBegin.', 'octet': 'Eight-bit value from 0 to 255.',
    'byte_index': '0 for the low byte, 1 for the high byte.', 'backlight': '0 for off, 1 for on.',
    'slot': 'Zero-based slot in the 16-byte run-local buffer.',
    'start': 'First EEPROM byte offset, 0–255. Pass 256 only with a byte count of zero.',
    'byte_count': 'Number of bytes starting at buffer slot zero, 0–16. The range must fit in EEPROM.',
    'index': 'EEPROM byte offset, 0–255.', 'code': 'DAC output code from 0 to 4095.',
    'clk': 'SPI clock pin.', 'mosi': 'SPI data-out pin.', 'miso': 'SPI data-in pin.',
    'cs': 'Chip-select or LOAD pin.', 'ce': 'nRF24L01+ chip-enable pin.',
    'rf_channel': '2.4 GHz RF channel offset, 0–125 (2400 + channel MHz).',
    'payload_size': 'Static payload width in bytes, 1–2. The second transmit byte is zero padding.',
    'frames': 'Number of 20 ms frames.',
    'pulse': 'Pulse high time in whole milliseconds, 1 or 2.', 'ink': '0 for black, 1 for white.',
    'offset': 'First visible SH1106 RAM column, 0–4.', 'row': 'Zero-based row.',
    'column': 'Zero-based column.', 'page': 'SSD1306 page from 0 to 7.',
    'x': 'Horizontal pixel coordinate from 0 to 127.', 'y': 'Vertical pixel coordinate from 0 to 63.',
    'enabled': '0 to disable or 1 to enable.', 'intensity': 'Brightness level 0–15.',
    'near_intensity': 'Brightness 0–15 for the panel wired to MCU MOSI.',
    'far_intensity': 'Brightness 0–15 for the panel wired to the near panel’s DOUT.',
    'near_pixels': 'Pixel mask 0–255 for the panel wired to MCU MOSI.',
    'far_pixels': 'Pixel mask 0–255 for the panel wired to the near panel’s DOUT.',
    'last_row': 'Last scanned row, 0–7.', 'register_id': 'MAX7219 register address.',
    'channel': 'ADC channel or differential-pair selector, 0–7.',
    'value': 'Decimal value in the range of this clock field.',
    'state': 'Packed state returned by the previous debounce call.',
    'serial_data': 'SER output pin on the controller for a 595, or the pin wired to QH for a 165.',
    'shift_clock': 'GPIO wired to the shift clock input.',
    'latch_pin': 'GPIO wired to RCLK.', 'load_pin': 'GPIO wired to active-low /SH/LD.',
    'digit': 'Hexadecimal digit, 0–15.',
    'r0': 'Logical GPIO wired to keypad R0.',
    'r1': 'Logical GPIO wired to keypad R1.',
    'r2': 'Logical GPIO wired to keypad R2.',
    'r3': 'Logical GPIO wired to keypad R3.',
    'c0': 'Logical GPIO wired to keypad C0.',
    'c1': 'Logical GPIO wired to keypad C1.',
    'c2': 'Logical GPIO wired to keypad C2.',
    'c3': 'Logical GPIO wired to keypad C3.',
    'first_row': 'First of four consecutive GPIO pins wired to R0–R3.',
    'first_column': 'First of four consecutive GPIO pins wired to C0–C3. This range must be separate from the rows.',
    'reference_mv': 'Measured converter reference in millivolts, 1–5500.',
    'samples': 'Number of consecutive matching readings, 1–255.'
}

NATIVE = {
    'l293d': [('Pico firmware', '../pico-l293d.md'), ('STM32 firmware', '../stm32-l293d.md'),
              ('65C02 VIA firmware', '../w65c22-gpio-motor.md#named-l293d-motor-control'),
              ('Z80 latch firmware', '../circuit-platforms.md#all-five-languages-on-z80cpm'),
              ('Uno and Nano firmware', '../circuit-platforms.md#named-l293d-on-uno-r3-and-classic-nano')],
    'hd44780': [('16×2 STM32 builds', '../stm32-i2c-peripherals.md'),
                ('20×4 STM32 string API', '../stm32-lcd20.md'), ('20×4 Pico string API', '../pico-lcd20.md'),
                ('20×4 Z80 and 65C02 wiring, sources, and builds',
                 '../native-display-sensor-servo.md#hd44780-on-z80-and-65c02'),
                ('STC89 20×4 wiring, sources, and builds',
                 '../native-display-sensor-servo.md#hd44780-ssd1306-and-sh1106-on-stc89c52rc')],
    'bmp280': [('Pico firmware', '../pico-bmp-servo.md'),
               ('STC89 wiring, sources, and builds', '../native-display-sensor-servo.md#bmp280-and-rc-servo-on-stc89c52rc')],
    'servo': [('Pico firmware', '../pico-bmp-servo.md'),
              ('STC89 wiring, sources, and builds', '../native-display-sensor-servo.md#bmp280-and-rc-servo-on-stc89c52rc')],
    'tcs34725': [('STM32 clear-light API and firmware', '../i2c-sensor-snapshots.md#native-stm32-sensor-firmware')],
    'ssd1306': [('STM32 buffered text and five complete programs', '../stm32-ssd1306.md'),
                ('Z80 and 65C02 wiring, sources, and memory use',
                 '../native-display-sensor-servo.md#ssd1306-and-sh1106-on-z80-and-65c02'),
                ('STC89 page-aligned text',
                 '../native-display-sensor-servo.md#hd44780-ssd1306-and-sh1106-on-stc89c52rc'),
                ('Framebuffer operations', 'sh1106.md')],
    'sh1106': [('STM32 buffered text and five complete programs', '../stm32-sh1106.md'),
               ('Z80 and 65C02 wiring, sources, and memory use',
                '../native-display-sensor-servo.md#ssd1306-and-sh1106-on-z80-and-65c02'),
               ('STC89 page-aligned text',
                 '../native-display-sensor-servo.md#hd44780-ssd1306-and-sh1106-on-stc89c52rc')],
}


def inline(text):
    return TICK + text + TICK


def details(title, code, fence):
    return f'<details>\n<summary>{title}</summary>\n\n{TICK * 3}{fence}\n{code}\n{TICK * 3}\n\n</details>'


def spell(name, lang, values):
    args = ', '.join(map(str, values))
    if lang == 'pascal' and not values:
        return 'Cl' + name
    if lang in {'pascal', 'cowgol'}:
        return 'Cl' + name + '(' + args + ')'
    if lang == 'basic':
        return 'FNCircuit' + name + (f'({args})' if values else '')
    if lang == 'logo':
        return '(' + ' '.join(['cl' + name.lower(), *map(str, values)]) + ')'
    return 'CALL clb' + name.lower() + '(' + ', '.join([*map(str, values), 'RESULT%']) + ')'


def ack_var(param):
    return {'input1': 'IN1', 'input2': 'IN2', 'load_pin': 'PLPIN'}.get(param, param.replace('_', '').upper()) + '%'

def snippet(fn, hosted_basic):
    name, params = fn['name'], fn['params']
    refs = [ack_var(param) for param in params]
    value_names = ['motor%' if p == 'motor' else p.replace('_', '') + '%' for p in params]
    samples = {
        'ack': (spell(name, 'ack', refs), 'RESULT%'),
        'basic': ('result% = ' + spell(name, 'basic', value_names), 'result%'),
        'logo': ('make "result ' + spell(name, 'logo', [':' + p for p in params]), ':result'),
        'cowgol': ('result := ' + spell(name, 'cowgol', params) + ';', 'result: int16'),
        'pascal': ('result := ' + spell(name, 'pascal', params) + ';', 'result: integer')
    }
    for lang, label in LABELS.items():
        call, result = samples[lang]
        if lang == 'basic' and not hosted_basic:
            label += ' (native)'
        yield f'| {label} | {inline(call)} | {inline(result)} |'


def example(key, device, lang, functions):
    examples = device['example']
    if key == 'hd44780':
        examples = [['Lcd16Begin', 19, 18, 39, 0], ['Lcd16Clear'], ['Lcd16Cursor', 0, 0]]
        for column, row, message in [(0, 0, 'CRISP'), (2, 1, 'OK')]:
            if row:
                examples.append(['Lcd16Cursor', column, row])
            if lang == 'logo':
                examples += [['LcdCapture'], ['PrintToLcd', message], ['LcdRestore']]
            else:
                examples.append(['Lcd16Text', message])
    names = [name for name, *_ in examples]
    numeric_names = [name for name in dict.fromkeys(names) if name not in {'Lcd16Text', 'PrintToLcd'}]
    if lang == 'basic':
        gpio = key != 'gpio' and any(n.startswith('Gpio') or n == 'DelayMs' for n in names)
        modules = ['gpio'] if gpio else []
        if 'AdcSelect' in names and key != 'mcp3008':
            modules.append('mcp3008')
        lines = ['REM USE CRISPLIB ' + ', '.join([*modules, key])]
    elif lang == 'pascal':
        lines = ['program demo(output);']
        if 'Lcd16Text' in names:
            lines += ['type Message = packed array[1..5] of char;']
        lines += ['var result: integer;' + (' motor: integer;' if 'MotorBegin' in names else '') +
                  (' messageText: Message;' if 'Lcd16Text' in names else '')]
        for name in numeric_names:
            params = ', '.join(functions[name]['params']).replace('_', '')
            lines += [f'function Cl{name}' + (f'({params}: integer)' if params else '') + ': integer; extern;']
        if 'Lcd16Text' in names:
            lines += ['function ClLcd16Text(var messageText: Message; length: integer): integer; extern;']
        lines += ['begin']
    elif lang == 'cowgol':
        lines = ['include "cowgol.coh";', 'include "circuit.coh";', 'include "peripherals.coh";']
        if 'Lcd16Text' in names:
            lines += ['# For native builds include "lcd-text.coh" after peripherals.coh.']
        lines += ['var result: int16;']
    elif lang == 'logo':
        lines = ['to demo']
    else:
        lines = []
    assigned = {}
    print_results = set(device.get('print_results', []))

    def print_reading(signed):
        if lang == 'cowgol':
            sign = ['if result < 0 then print("-"); result := -result; end if;'] if signed else []
            return [*sign, 'print_i16(result as uint16); print_nl();']
        return [{'ack': 'PRINT RESULT%', 'basic': 'PRINT result%', 'logo': '  print :result',
                 'pascal': '  writeln(result:1);'}[lang]]

    if key == 'mcp4725':
        comments = [
            'Uno and Nano use A5 (19) for SCL and A4 (18) for SDA.',
            'The fixture uses 7-bit address 97 (hex 61).',
            'Set 2500 mV on the 5000 mV fixture. Readback should be code 2048.'
        ]
        for message in comments:
            lines.append({'basic': f'REM {message}', 'ack': f'REM {message}', 'logo': f'  ; {message}',
                          'cowgol': f'# {message}', 'pascal': f'  {{ {message} }}'}[lang])
    for name, *values in examples:
        if name == 'PrintToLcd':
            lines += [f'  print "{values[0]}']
            continue
        signed = functions.get(name, {}).get('invalid') == -32768
        error = '= -32768' if signed else '< 0'
        if lang == 'ack':
            if name == 'Lcd16Text':
                lines += [f'TEXT$="{values[0]}"', 'CALL clblcd16text(TEXT$, RESULT%)']
            else:
                refs = [ack_var(param) for param in functions[name]['params']]
                assignments = [f'{ref}={"RESULT%" if value == "result" else value}'
                               for ref, value in zip(refs, values) if value != 'motor']
                if assignments:
                    lines += [': '.join(assignments)]
                lines += [spell(name, lang, refs)]
            lines += [f'IF RESULT% {error} THEN 9000']
            if name in print_results:
                lines += print_reading(signed)
            if name == 'MotorBegin':
                lines += ['MOTOR%=RESULT%']
            continue
        if name == 'Lcd16Text':
            message, = values
            if lang == 'pascal':
                lines += [f"  messageText := '{message:<5}';"]
                expression = f'ClLcd16Text(messageText, {len(message)})'
            else:
                expression = spell(name, lang, [f'"{message}"'])
        else:
            args = [(f':{value}' if lang == 'logo' else f'{value}%' if lang == 'basic' else value)
                    if value in ('motor', 'result') else value for value in values]
            params = functions[name]['params']
            if lang == 'basic':
                for index, (param, value) in enumerate(zip(params, values)):
                    if not isinstance(value, int):
                        continue
                    variable = param.replace('_', '') + '%'
                    if assigned.get(variable) != value:
                        lines.append(f'{variable} = {value}')
                        assigned[variable] = value
                    args[index] = variable
            elif params:
                roles = ', '.join(f'{param.replace("_", " ")} = {value}'
                                  for param, value in zip(params, values) if isinstance(value, int))
                if roles:
                    lines.append({'logo': f'  ; {roles}', 'cowgol': f'# {roles}',
                                  'pascal': f'  {{ {roles} }}'}[lang])
            expression = spell(name, lang, args)
        if lang == 'basic':
            lines += [f'result% = {expression}', f'IF result% {error} THEN ERROR 100, "Circuit call failed"']
            if name == 'MotorBegin':
                lines += ['motor% = result%']
        elif lang == 'pascal':
            lines += [f'  result := {expression};', f'  if result {error} then halt;']
            if name == 'MotorBegin':
                lines += ['  motor := result;']
        elif lang == 'cowgol':
            lines += [f'result := {expression};', f'if result {"== -32768" if signed else "< 0"} then ExitWithError(); end if;']
            if name == 'MotorBegin':
                lines += ['var motor := result;']
        elif lang == 'logo':
            lines += [f'  make "result {expression}', f'  if :result {"< -32767" if signed else "< 0"} [print :result stop]']
            if name == 'MotorBegin':
                lines += ['  make "motor :result']
        if name in print_results:
            lines += print_reading(signed)
    if not print_results:
        lines += print_reading(functions.get(names[-1], {}).get('invalid') == -32768)
        if lang == 'pascal':
            lines[-1] = lines[-1].removesuffix(';')
    if lang == 'ack':
        return '\n'.join(f'{(index + 1) * 10} {line}' for index, line in enumerate(lines + ['END'])) + '\n9000 PRINT RESULT%\n9010 END'
    lines += {'basic': ['END'], 'pascal': ['end.'], 'logo': ['end', 'demo'], 'cowgol': []}[lang]
    return '\n'.join(lines)


def coverage_records(catalog):
    root = Path(__file__).resolve().parents[1]
    manifest = json.loads((root / 'abi/circuit-coverage.json').read_text())
    if manifest.get('schemaVersion') != 1:
        raise ValueError('Unsupported Circuit coverage schema')
    records = manifest['records']
    covered = set()
    for row in records:
        if row['mode'] not in {'Hosted Circuit', 'Native simulator', 'Physical hardware'}:
            raise ValueError(f"Unknown Circuit coverage mode {row['mode']}")
        if (not row['profiles'] or not row['devices'] or not row['languages']
                or set(row['devices']) - catalog.keys() or set(row['languages']) - LABELS.keys()):
            raise ValueError(f"Invalid Circuit coverage record {row}")
        target = row['evidence'].split('#')[0]
        if not (root / 'docs/circuit-api' / target).is_file():
            raise ValueError(f"Missing Circuit coverage evidence {target}")
        covered.update(row['devices'])
    pending = set(manifest.get('pending', []))
    if pending & covered or pending - catalog.keys():
        raise ValueError('Pending Circuit devices must be known and have no qualified record')
    if covered | pending != catalog.keys():
        raise ValueError(f"Missing Circuit coverage for {', '.join(catalog.keys() - covered - pending)}")
    return records


def coverage_table(key, records):
    if not any(key in row['devices'] for row in records):
        return ['## Tested boards and languages', '',
                'Wired Circuit and physical board results are pending for this device.', '']
    lines = ['## Tested boards and languages', '',
             '| Execution route | Board profiles | Languages | Scope and evidence |',
             '| --- | --- | --- | --- |']
    for row in records:
        if key in row['devices']:
            boards = ', '.join(row['profiles'])
            langs = ('All five' if set(row['languages']) == LABELS.keys() else
                     ', '.join(LABELS[lang] for lang in row['languages']))
            scope = row.get('scope', '')
            lines += [f"| {row['mode']} | {boards} | {langs} | {scope} [Replay and setup]({row['evidence']}) |"]
    lines += ['', 'All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. '
              'Other board and language combinations await a provider, toolchain, or wired replay.', '']
    if not any(row['mode'] == 'Physical hardware' and key in row['devices'] for row in records):
        lines += ['Physical board measurements are pending.', '']
    return lines


def readme_device_reference(catalog):
    root = Path(__file__).resolve().parents[1]
    reference = (root / 'docs/circuit-api/README.md').read_text()
    section = reference.split('## Device reference\n', 1)[1].split('\n## ', 1)[0]
    table = '\n'.join(line for line in section.splitlines() if line.startswith('| '))
    devices = set(re.findall(r'\(([a-z0-9-]+)\.md\)', table))
    if devices != catalog.keys():
        raise ValueError(f'Circuit device reference differs from the API catalog: {sorted(devices ^ catalog.keys())}')
    table = re.sub(r'\(([a-z0-9-]+\.md)\)', r'(docs/circuit-api/\1)', table)
    readme = (root / 'README.md').read_text()
    start = '<!-- circuit-device-reference:start -->'
    end = '<!-- circuit-device-reference:end -->'
    before, generated = readme.split(start, 1)
    _, after = generated.split(end, 1)
    return before + start + '\n\n' + table + '\n\n' + end + after


def render(catalog, basic_available):
    yield 'README.md', readme_device_reference(catalog)
    functions = {fn['name']: fn for device in catalog.values() for fn in device['functions']}
    records = coverage_records(catalog)
    for key, device in catalog.items():
        behavior, first_use = USAGE[key]
        lines = [f"# {device['title']}", '', device['description'], '',
                 '## How it works', '', behavior, '',
                 '## How to use it', '', device['wiring'], '', first_use, '',
                 '[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)', '']
        lines += ['## Quick start', '']
        has_signed = any(fn.get('invalid') == -32768 for fn in device['functions'])
        lines += [('Choose your language. Signed readings can be negative. Check the return convention '
                   'for each function.' if has_signed else 'Choose your language. A negative return is an error. '
                   'Read functions return the reading directly.'), '']
        if key in {'ina219', 'tmp36', 'mpu6050', 'bmp280'}:
            lines += ['The signed measurement functions document −32768 as the error result. '
                      'Treat other negative results from those functions as valid measurements.', '']
        if key == 'hd44780':
            lines += ['On the 16×2 display, the first row shows CRISP. The second row shows OK '
                      'starting in the third column. Set the cursor before each whole-string write. '
                      'The program also prints a result on its console.', '']
        if key == 'ds3231':
            lines += [
                'On the hosted Uno fixture, A5 (19) is SCL and A4 (18) is SDA. '
                'Choose the bus with RtcSelect, set 29 February 2024 at 12:34:56, '
                'then capture a snapshot with RtcReadClock. The example prints 29 from RtcDay. '
                'The snapshot stays available while you read other I²C devices. The hosted calendar '
                'was replayed with all five languages on Uno, Nano, Mega, Pico, ESP8266, micro:bit, '
                'STM32F030 and STC89.', ''
            ]
        if key == 'sh1106':
            lines += ['The example uses a 7-bit address of 0x3C and visible column offset 2. '
                      'The clear, pixel, glyph, text and show functions are shared with '
                      'the [SSD1306 OLED API](ssd1306.md#functions). To draw a word or sentence, use '
                      '[OledText](ssd1306.md#oledtextx-y-ink-text). '
                      'The [STM32 firmware guide](../stm32-sh1106.md) includes native wiring and builds.', '']
        if key == 'max7219':
            lines += ['For two panels, connect the near panel’s DOUT to the far panel’s DIN. '
                      'Both panels share CLK, LOAD, power, and ground. Call MatrixSelect, then '
                      'MatrixPairBegin with the two brightness levels. Use MatrixPairRow to change '
                      'the same row on both panels. Pass the near panel’s value first in your program. '
                      'The library shifts the far panel’s word first so it reaches the second chip '
                      'before LOAD rises.', '',
                      'The native pair examples use the same functions on each board. '
                      'Choose [Uno or Nano](../avr-spi-device-cards.md#two-max7219-matrices), '
                      '[Pico or Pico 2](../pico-spi-device-cards.md#two-max7219-matrices), '
                      '[STM32F030 or STM32G030](../stm32-spi-device-cards.md#two-max7219-matrices), '
                      'or [micro:bit V2](../microbit-v2-spi-device-cards.md#two-max7219-matrices) for wiring, '
                      'build steps, and complete programs in all five languages.', '']
        if key == 'l293d':
            lines += ['For the C-generating Cowgol firmware backend, see the '
                      '[native L293D functions](#native-cowgol-l293d-functions).', '']
        for lang, title in LABELS.items():
            lines += [details(title, example(key, device, lang, functions), FENCES[lang]), '']
        if key == 'ds3231':
            lines += [
                '## Set the calendar on STM32', '',
                'The native example passes year, month, day, hour, minute and second as ordinary '
                'numbers. It rejects February 29 in 2023, sets 23:58:59 on February 29 in 2024, '
                'and reads back all seven fields, including weekday 5 (Thursday). The set call '
                'uses the fixed clock bus. Pass SCL 0 and SDA 1 to RtcReadClock on these boards.', '',
                'After commissioning a clock, read it back before clearing the oscillator-stop '
                'flag. The underlying [C driver](../../include/crisp/i2c_peripherals.h) can also '
                'accept an application-supplied weekday. A transport failure after a write starts '
                'can leave some values changed. Read the clock before relying on its contents.', '',
            ]
            demo = Path(__file__).resolve().parents[1] / 'examples/circuit/stm32f030'
            for lang, suffix in [('ack', '-ack.bas'), ('basic', '.bas'), ('logo', '.lgo'),
                                 ('cowgol', '.cow'), ('pascal', '.p')]:
                source = (demo / ('ds3231-calendar' + suffix)).read_text().rstrip()
                lines += [details(LABELS[lang], source, FENCES[lang]), '']
            lines += [
                'Build the five demo images with ' + inline('tools/build-stm32f030-circuit.sh ds3231-calendar OUTPUT stm32f030') +
                '. Pass ' + inline('stm32g030') + ' for the G030. Load the resulting firmware on the '
                'DS3231 or I²C peripherals fixture.', ''
            ]
        if key == 'at24c02':
            lines += [
                '## Build native STM32 firmware', '',
                'The STM32F030F4 and STM32G030C6 examples use the same named block functions on '
                'PA0 (SCL) and PA1 (SDA). In Circuit Examples, choose an STM32 chip and your language, '
                'then start the simulation. The console prints I2C OK when the block passes readback.', '',
                '[Build commands, source files, and simulator replay](../../reports/stm32-calendar-eeprom-qualification.md#native-eeprom-block-programs)', '',
                '## Transfer a block from native C', '',
                'Use the [native C driver](../../include/crisp/i2c_peripherals.h) to save or load '
                'an array of bytes. The chip holds 256 bytes. The driver splits writes at the '
                'eight-byte page boundary and polls for the device to acknowledge the next write '
                'address. Reads may cross pages. The example starts at offset 7 and spans two pages.', '',
                '```c',
                'unsigned char settings[] = {42, 18, 200};',
                'unsigned char readback[sizeof(settings)];',
                'int done, status;',
                'status = crisp_at24c02_write_block(&bus, 0x50, 7, settings, sizeof(settings), &done);',
                'if (status == 0)',
                '    status = crisp_at24c02_read_block(&bus, 0x50, 7, readback, sizeof(readback), &done);',
                '```', '',
                'Both functions take the same arguments in the same order.', '',
                '- ' + inline('bus') + ' points to a configured I²C transport.',
                '- ' + inline('address') + ' is the 7-bit device address, 0x50–0x57.',
                '- ' + inline('word') + ' is the zero-based byte offset.',
                '- ' + inline('data') + ' points to the destination for a read or the source for a write.',
                '- ' + inline('length') + ' is the number of bytes, from 0 to the remaining capacity.',
                '- ' + inline('bytes_done') + ' points to a separate integer for the completed byte count.', '',
                'Both calls return 0 on success and set ' + inline('done') + ' to the number of bytes '
                'completed for that call. A failed read leaves the suffix untouched. A failed write '
                'can leave its last page partly changed. Before retrying, verify that page. '
                'The chip can acknowledge writes with WP asserted, so compare readback when '
                'stored content matters. Empty transfers are valid through offset 256.', '',
                'Connect a bus that supports an address-only write probe and transfers of up to nine '
                'write octets and eight read octets. ' + inline('crisp_i2c_gpio_bind') + ' provides this '
                'transport. Native C callers supply their own array and can transfer the whole chip.', ''
            ]
        if key == 'mcp4725':
            lines += [
                '## Output levels and waveforms', '',
                'To set a target voltage, round 4096 × target voltage ÷ VDD to a whole-number code '
                'in the range 0–4095. For example, 1.65 V with a 3.3 V supply corresponds to code 2048. '
                'A code of 4095 gives just under VDD.', '',
                'For a waveform, call DacWrite with successive codes and wait between writes. '
                'Try 2048, 2772, 3072, 2772, 2048, 1324, 1024, 1324, then repeat. '
                'That gives eight steps per cycle around midscale. A 20 ms pause per step gives '
                'about 6 Hz, with the actual period also including I²C transfer and program time. '
                'Observe the stepped waveform at VOUT with the circuit scope.', '']
        lines += ['## Functions', '']
        for fn in device['functions']:
            params = fn['params']
            lines += [f"### {fn['name']}({', '.join(params)})", '', fn['returns'], '']
            if params:
                lines += [f'- {inline(param)} — {ARGUMENTS[param]}' for param in params]
                lines.append('')
            lines += ['<details>', '<summary>See calls in each language</summary>', '',
                      '| Language | Example call | Result |', '| --- | --- | --- |',
                      *snippet(fn, basic_available(fn)), '', '</details>', '']
        if key == 'hd44780':
            lines += ['### Lcd16Text', '',
                      'Write a complete string at the current cursor. Each byte advances the cursor. Limit the string to 16 minus the starting column and set the cursor explicitly before each row. '
                      'The byte count in C and ACK Pascal excludes any terminator.', '',
                      '| Language | Example |', '| --- | --- |',
                      '| ACK EM BASIC | ' + inline('TEXT$="CRISP": CALL clblcd16text(TEXT$, RESULT%)') + ' |',
                      '| CrispBASIC | ' + inline('result% = FNCircuitLcd16Text("CRISP")') + ' |',
                      '| CrispLogo | Call ' + inline('cllcdcapture') + ', then ' + inline('print "CRISP') + ', then ' + inline('cllcdrestore') + '. The latter returns the first display error. |',
                      '| Cowgol | ' + inline('result := ClLcd16Text("CRISP");') + ' |',
                      '| ACK Pascal | ' + inline('result := ClLcd16Text(messageText, 5);') + ' |', '']
            lines += ['### Lcd20Text(text)', '',
                      'Write a complete string at the current cursor on a 20×4 display. Returns 0 or the first write error. '
                      'Use Lcd20Cursor before each line. Limit the string to 20 minus the starting column so the controller’s address counter stays on the intended line.', '',
                      '| Language | Example |', '| --- | --- |',
                      '| ACK EM BASIC | ' + inline('MESSAGE$="READY": CALL clblcd20text(MESSAGE$, STATUS%)') + '. Compact native firmware uses ' + inline('CALL clblcdprint(MESSAGE$, STATUS%)') + '. |',
                      '| CrispBASIC | ' + inline('result% = FNCircuitLcd20Text("READY")') + ' |',
                      '| CrispLogo | Use ' + inline('cllcdcapture') + ', ' + inline('print "READY') + ', and ' + inline('cllcdrestore') + '. |',
                      '| Cowgol | ' + inline('status := ClLcd20Text("READY");') + ' with ' + inline('peripherals.coh') +
                      ' and ' + inline('lcd-text.coh') + '. The C backend also offers ' + inline('LcdPrint("READY")') +
                      ' in ' + inline('hd44780.coh') + '. |',
                      '| ACK Pascal | Store ' + inline("'READY               '") + ' in the 20-character packed array, then call ' + inline('ClLcd20Text(message, 5)') + '. Compact native firmware exposes ' + inline('crisp_lcd_write(message, 5)') + '. |', '',
                      'The native firmware guides below show the setup and complete programs for all five languages.', '']
        if key == 'ssd1306':
            lines += ['### OledText(x, y, ink, text)', '',
                      'Draw a string into the active frame. Pass the top-left pixel as x (0–127) and y (0–63). '
                      'Ink 0 erases the glyph pixels and ink 1 sets them. '
                      'Characters advance eight pixels. Glyphs clip at the right and bottom edges. '
                      'Call OledShow to publish the frame. Returns 0 or a negative status.', '',
                      '| Language | Example |', '| --- | --- |',
                      '| ACK EM BASIC | ' + inline('X%=20: Y%=23: INK%=1: MESSAGE$="READY"') + ', then '
                      + inline('CALL clboledtext(X%, Y%, INK%, MESSAGE$, RESULT%)') + ' |',
                      '| CrispBASIC | ' + inline('result% = FNCircuitOledText(20, 23, 1, "READY")') + ' |',
                      '| CrispLogo | ' + inline('cloledcapture 20 23 1') + ', then '
                      + inline('print "READY') + ' and ' + inline('cloledrestore') + ' |',
                      '| Cowgol | ' + inline('status := ClOledText(20, 23, 1, "READY");') + ' |',
                      '| ACK Pascal | Set a five-character packed array to ' + inline("'READY'") + ', then '
                      + inline('status := ClOledText(20, 23, 1, message, 5);') + ' |', '',
                      'ACK Pascal passes the character count explicitly. CrispBASIC compact takes a literal. The STC89 streaming backend uses page-aligned text to fit its smaller memory. '
                      'See the [SH1106 firmware guide](../stm32-sh1106.md) for compact firmware examples.', '']
        if key == 'l293d':
            lines += ['## Native Cowgol L293D functions', '',
                      'Include ' + inline('l293d.coh') + ' with the C-generating Cowgol backend. Link '
                      '[l293d_circuit.c](../../c/core/l293d_circuit.c) and the board’s Circuit provider. '
                      'The Circuit editor binding for Cowgol uses the ' + inline('ClMotor…') + ' calls above.', '',
                      '| Function signature | Arguments and result | Example call |',
                      '| --- | --- | --- |',
                      '| ' + inline('L293DBegin(enable, input1, input2: int16) → int16') +
                      ' | Three distinct board pin numbers for EN, IN1, and IN2. The provider defines the usable pins within 0–31. '
                      'Starts coasting and returns a nonnegative motor handle. | ' +
                      inline('motor := L293DBegin(9, 4, 5);') + ' |']
            for name, effect in (
                ('L293DForward', 'Enable the bridge with IN1 high and IN2 low.'),
                ('L293DReverse', 'Enable the bridge with IN1 low and IN2 high.'),
                ('L293DCoast', 'Disable the bridge and let the motor spin down.'),
                ('L293DBrake', 'Enable the bridge with both inputs low to brake.')
            ):
                lines += ['| ' + inline(f'{name}(motor: int16) → int16') + ' | ' + effect +
                          ' | ' + inline(f'status := {name}(motor);') + ' |']
            lines += ['', 'Check the result of L293DBegin before saving the handle. Pass that handle unchanged to the four '
                      'commands. A command returns 0 on success. Invalid pins or handles return −1. A board operation '
                      'can also return a nonzero error status. Forward and reverse keep the requested state until a '
                      'subsequent command or board reset. Use a board delay and L293DCoast for a timed move.', '',
                      '[Cowgol binding](../../bindings/cowgol/cgen/l293d.coh) · '
                      '[Complete Uno and Nano example](../../examples/circuit/atmega328p/l293d.cow)', '']
        hosted_guide = device['guide'] == 'gpio-peripheral-batch.md'
        lines += coverage_table(key, records)
        if key in {'gpio', 'pcf8574', '74hc595', '74hc165', 'keypad-4x4'}:
            lines += [
                'The digital helpers on this page were tested in editable Circuit programs in all five languages '
                'and as compiled CrispBASIC firmware on the STC89 simulator. The earlier native gallery records '
                'above cover the firmware and calls listed in each linked replay.',
                '',
                '[Digital helper test results](https://github.com/CrispStrobe/brickwright/blob/main/'
                'docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#digital-input-and-output-examples)',
                ''
            ]
        if device.get('native_reference'):
            lines += [*device['native_reference'], '']
            yield f'docs/circuit-api/{key}.md', '\n'.join(lines)
            continue
        lines += ['## Wiring and replay' if hosted_guide else '## Wiring and native builds', '']
        label = 'Fixture wiring and replay' if hosted_guide else 'Wiring and firmware examples'
        native = NATIVE.get(key, [(label, '../' + device['guide'])])
        lines += [f'- [{text}]({link})' for text, link in native]
        if hosted_guide:
            basic_source = ('../../tools/circuit-api-basic.py' if key == 'tmp36' else
                            '../../bindings/basic/gpio-peripherals.bas')
            lines += ['', '## Library source', '',
                      '- [Shared C implementation](../../include/crisp/circuit_gadgets.h)',
                      f'- [CrispBASIC implementation]({basic_source})']
        if key in {'gpio', 'pcf8574', '74hc595', '74hc165', 'keypad-4x4'}:
            lines += ['', '[Digital helper implementation](../../include/crisp/circuit_digital.h) · '
                      '[CrispBASIC digital helpers](../../bindings/basic/digital-controls.bas)', '']
        lines += ['', '[Native C declarations](../../include/crisp/circuit_api.h) · '
                      '[Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)', '']
        yield f'docs/circuit-api/{key}.md', '\n'.join(lines)
