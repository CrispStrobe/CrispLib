"""BBC BASIC source bindings for Brickwright's wired Circuit interpreter."""
# SPDX-License-Identifier: MIT
import re

TRANSPORT = {
    'PCF_READ': ('clpcfread', ('wide_bus', 'address')),
    'PCF_WRITE': ('clpcfwrite', ('wide_bus', 'address', 'octet')),
    'LCD_CLEAR': ('cllcdclear', ('clLcdPins', 'clLcdAddress', 'clLcdBacklight')),
    'LCD_SEEK': ('cllcdcursor', ('clLcdPins', 'clLcdAddress', 'clLcdBacklight', 'clLcdGeometry', 'row', 'column')),
    'LCD_PUT': ('cllcdput', ('clLcdPins', 'clLcdAddress', 'clLcdBacklight', 'octet')),
    'RTC_SELECT': ('clrtcselect', ('scl', 'sda')),
    'RTC_DATETIME': ('clrtcsetdatetime', ('year', 'month', 'day', 'hour', 'minute', 'second')),
    'RTC_SNAPSHOT': ('clrtcsnapshot', ('bus',)),
    'RTC_FIELD': ('clrtcfield', ('a',)),
    'RTC_SET': ('clrtcset', ('bus', 'c', 'd')),
    'RTC_PROPERTY': ('clrtcproperty', ('bus', 'c')),
    'DAC_READ': ('cldacread', ('bus', 'address')),
    'DAC_WRITE': ('cldacwrite', ('bus', 'address', 'code')),
    'EEPROM_READ': ('cleepromread', ('a', 'b', 'c')),
    'EEPROM_WRITE': ('cleepromwrite', ('a', 'b', 'c', 'd')),
    'EEPROM_SELECT': ('cleepromselect', ('scl', 'sda', 'address')),
    'EEPROM_PUT': ('cleepromput', ('slot', 'octet')),
    'EEPROM_GET': ('cleepromget', ('slot',)),
    'EEPROM_SAVE': ('cleepromblock', ('start', 'byte_count', 'eeprom_save')),
    'EEPROM_LOAD': ('cleepromblock', ('start', 'byte_count', 'eeprom_load')),
    'EEPROM_COMPLETED': ('cleepromcompleted', ()),
    'MATRIX_FILL': ('clmatrixfill', ('clCircuitSpi', 'a')),
    'MATRIX_INIT': ('clmatrixinit', ('clCircuitSpi', 'a')),
    'MATRIX_WRITE': ('clmatrixreg', ('clCircuitSpi', 'a', 'b')),
    'MATRIX_PAIR_INIT': ('clmatrixpairinit', ('clCircuitSpi', 'a', 'b')),
    'MATRIX_PAIR_WRITE': ('clmatrixpairreg', ('clCircuitSpi', 'a', 'b', 'c')),
    'ADC_READ': ('cladcread', ('clCircuitSpi', 'a', 'b')),
    'NRF24_BEGIN': ('clnrfbegin', ('clCircuitSpi', 'a', 'b', 'c')),
    'NRF24_CHANNEL': ('clnrfchannel', ('clCircuitSpi', 'a')),
    'NRF24_LISTEN': ('clnrflisten', ('clCircuitSpi', 'a')),
    'NRF24_SEND': ('clnrfsend', ('clCircuitSpi', 'a', 'b')),
    'NRF24_AVAILABLE': ('clnrfavailable', ('clCircuitSpi',)),
    'NRF24_READ': ('clnrfread', ('clCircuitSpi',)),
    'NRF24_CARRIER': ('clnrfcarrier', ('clCircuitSpi',)),
    'LIGHT_START': ('cllightstart', ('bus', 'address')),
    'ANGLE_READ': ('clangle', ('bus', 'c')),
    'OLED_INIT': ('cloledinit', ('bus', 'address')),
    'OLED_BEGIN': ('cloledcanvasbegin', ('a', 'b', 'c', 'd')),
    'OLED_FILL': ('cloledfill', ('a',)),
    'OLED_GLYPH': ('cloledglyph', ('a', 'b', 'c', 'd')),
    'OLED_PIXEL': ('cloledpixel', ('a', 'b', 'c')),
    'OLED_PUT': ('cloledput', ('a', 'address', 'page', 'column', 'octet')),
    'BMP_START': ('clbmpstart', ('bus', 'address')),
    'BMP_READ': ('clbmpsample', ('bus', 'address')),
    'BMP_FIELD': ('clbmpfield', ('a',)),
    'SENSOR_INIT': ('clsensorinit', ('a', 'b', 'c')),
    'SENSOR_READ': ('clsensorread', ('a', 'b', 'c')),
    'SENSOR_BYTE': ('clsensorbyte', ('a', 'b')),
    'SERVO': ('clservo', ('a', 'b', 'c')),
    'SHIFT595': ('clshift595', ('a', 'b', 'c', 'd')),
    'SHIFT165': ('clshift165', ('a', 'b', 'c')),
    'SEGMENT595_POINT': ('clsegment595draw', ('serial_data', 'shift_clock', 'latch_pin', 'digit', 'decimal_point')),
    'SEGMENT595': ('clsegment595', ('a', 'b', 'c', 'd')),
    'KEYPAD4': ('clkeypad4', ('a', 'b')),
    'DEBOUNCE': ('cldebounce', ('a', 'b', 'c')),
}


def available(fn):
    return fn['service'] not in {
        'LCD_STDOUT', 'OLED_CONSOLE', 'KEYPAD4_ROWS', 'KEYPAD4_COLS'
    }


def parameter(name):
    # Keep the argument names identical in prose and source. BBC BASIC uses
    # a type suffix and keywords are avoided by the canonical argument names.
    return name.replace('_', '') + '%'


def call(name, args):
    return f'FNCircuit{name}({", ".join(args)})' if args else f'FNCircuit{name}'


def render_function(fn, operands):
    name = fn['name']
    service = fn['service']
    if not available(fn):
        return ''
    params = fn['params']
    start = [f'DEF {call(name, [parameter(p) for p in params])}']
    limits = dict(fn.get('bounds', {}))
    if 'scl' in params:
        limits.setdefault('scl', [0, 127])
        limits.setdefault('sda', [0, 127])
    for key, (lo, hi) in limits.items():
        var = parameter(key)
        start.append(f'IF {var} < {lo} OR {var} > {hi} THEN ={fn.get("invalid", -1)}')

    def expr(arg):
        return re.sub(r'\b[a-z_][a-z_0-9]*\b', lambda match: parameter(match[0]), str(arg))

    values = {**{p: parameter(p) for p in params}, **dict(zip('abcd', map(expr, operands))),
              'wide_bus': 'scl% * 256 + sda%', 'bus': 'scl% * 128 + sda%',
              'eeprom_save': '1', 'eeprom_load': '0'}
    if service.startswith(('DS1307_', 'MCP23017_', 'I2C_MEASURE_')):
        if name == 'Ds1307Sample':
            actual = ['bus']
        elif 'address' in params:
            actual = ['bus', *params[2:]]
        else:
            actual = params
        body = ['=' + call(name, [values[p] for p in actual]).replace('FNCircuit', 'FNcl', 1)]
    elif name == 'AngleDegreesTenths':
        body = ['LOCAL rawAngle%', 'rawAngle%=FNclangle(scl% * 128 + sda%, 0)',
                'IF rawAngle% < 0 THEN =rawAngle%',
                '=(((rawAngle%-zerocode%+4096) MOD 4096)*3600+2048) DIV 4096']
    elif name == 'AngleMagnetPresent':
        body = ['LOCAL magnetBits%', 'magnetBits%=FNclangle(scl% * 128 + sda%, 2)',
                'IF magnetBits% < 0 THEN =magnetBits%',
                '=magnetBits% DIV 32 MOD 2']
    elif name == 'Bmp280TemperatureTenthsC':
        body = ['LOCAL centidegrees%', 'centidegrees%=FNclbmpfield(0)',
                'IF centidegrees% < 0 THEN =-32768',
                'centidegrees%=centidegrees%-4000',
                'IF centidegrees% < 0 THEN =-((5-centidegrees%) DIV 10)',
                '=(centidegrees%+5) DIV 10']
    elif service == 'SENSOR_VALUE':
        kind, field, view, _ = operands
        field = expr(field)
        body = ['LOCAL sampleField%, wordValue%, denominator%',
                f'IF clSensorKind% <> {kind} OR clSensorReady% = 0 THEN ={fn.get("invalid", -1)}',
                f'sampleField%={field}',
                'wordValue%=FNclsensorbyte(sampleField%,1)*256+FNclsensorbyte(sampleField%,0)']
        if kind == 1:
            body += [f'=wordValue% {"MOD" if view else "DIV"} 1000']
        elif kind == 4:
            body += ['=(672*wordValue%+5000) DIV 10000']
        else:
            body += ['IF wordValue% >= 32768 THEN wordValue%=wordValue%-65536']
            if name == 'Mpu6050AccelerationMg':
                body += ['wordValue%=wordValue%*1000', 'denominator%=16384']
            elif name == 'Mpu6050TemperatureTenthsC':
                body += ['wordValue%=wordValue%*10+124202', 'denominator%=340']
            else:
                body += ['wordValue%=wordValue%*10', 'denominator%=131']
            body += ['IF wordValue% < 0 THEN =-((denominator% DIV 2-wordValue%) DIV denominator%)',
                     '=(wordValue%+denominator% DIV 2) DIV denominator%']
    elif service == 'DIGITAL_VALUE':
        body = [f'=FNcldigital({", ".join(map(expr, operands))})']
    elif service == 'BUTTON_POLL':
        body = ['LOCAL raw%', 'raw%=FNdigitalRead(pin%)',
                'IF raw% < 0 THEN =raw%',
                'IF raw%=activelevel% THEN =FNcldebounce(state%, 1, samples%)',
                '=FNcldebounce(state%, 0, samples%)']
    elif service in TRANSPORT:
        callee, args = TRANSPORT[service]
        body = []
        if service in {'LCD_CLEAR', 'LCD_SEEK', 'LCD_PUT'}:
            body.append('IF NOT clLcdReady% THEN =-1')
        if service in {'MATRIX_INIT', 'MATRIX_WRITE', 'MATRIX_FILL', 'MATRIX_PAIR_INIT', 'MATRIX_PAIR_WRITE', 'ADC_READ',
                       'NRF24_BEGIN', 'NRF24_CHANNEL', 'NRF24_LISTEN', 'NRF24_SEND', 'NRF24_AVAILABLE', 'NRF24_READ', 'NRF24_CARRIER'}:
            body.append('IF NOT clCircuitSpiReady% THEN =-1')
        arguments = ", ".join(values.get(arg, parameter(arg)) for arg in args)
        body.append(f'=FN{callee}({arguments})' if args else f'=FN{callee}')
    elif service == 'DAC_MV':
        body = ['LOCAL code%', 'IF targetmv% > referencemv% THEN =-1',
                'code%=(4096*targetmv%+referencemv% DIV 2) DIV referencemv%',
                'IF code% > 4095 THEN code%=4095',
                '=FNcldacwrite(scl% * 128 + sda%, address%, code%)']
    elif service in {'ADC_MV', 'TMP36_MV', 'TMP36_DECI_C'}:
        if service == 'ADC_MV':
            body = ['LOCAL adcCode%', 'adcCode%=FNCircuitAdcReadSingle(channel%)',
                    'IF adcCode% < 0 THEN =adcCode%',
                    '=(adcCode% * referencemv% + 512) DIV 1024']
        elif service == 'TMP36_MV':
            body = ['=FNCircuitAdcReadMillivolts(channel%, referencemv%)']
        else:
            body = ['=FNCircuitTmp36FromMillivolts(FNCircuitTmp36Millivolts(channel%, referencemv%))']
    elif service == 'TMP36_FROM_MV':
        body = ['=measuredmv% - 500']
    elif service == 'LIGHT_LUX_PART':
        body = ['IF NOT clCircuitLuxReady% THEN =-1',
                f'=clCircuitLux% {"MOD" if operands[0] else "DIV"} 1000']
    elif service == 'INA219_VALUE':
        field = operands[0]
        body = ['LOCAL shunt%, bus%, magnitude%, current%, reading%',
                f'IF clSensorKind% <> 2 OR clSensorReady% <> 2 THEN ={fn.get("invalid", -1)}',
                'bus%=FNclsensorbyte(1,1)*256+FNclsensorbyte(1,0)']
        if field == 0:
            body.append('=(bus% DIV 8)*4')
        else:
            body += ['shunt%=FNclsensorbyte(0,1)*256+FNclsensorbyte(0,0)',
                     'IF shunt% >= 32768 THEN shunt%=shunt%-65536',
                     'magnitude%=ABS(shunt%)']
            if field == 1:
                body.append('reading%=(magnitude%+5) DIV 10')
            else:
                body += ['IF bus% MOD 2 THEN =-32768',
                         'current%=(10*magnitude%+shuntmilliohms% DIV 2) DIV shuntmilliohms%',
                         'IF current% > 32767 THEN =-32768',
                         'reading%='+ ('current%' if field == 2 else '(current%*((bus% DIV 8)*4)+500) DIV 1000'),
                         'IF reading% > 32767 THEN =-32768']
            body += ['IF shunt% < 0 THEN =-reading%', '=reading%']
    elif service == 'MODE':
        body = [f'PROCpinMode(pin%, "{["input", "output", "input-pullup"][operands[1]]}")', '=0']
    elif service == 'WRITE':
        body = ['PROCdigitalWrite(pin%, level%)', '=0']
    elif service == 'READ':
        body = ['=FNdigitalRead(pin%)']
    elif service == 'WAIT':
        body = ['PROCdelay(milliseconds%)', '=0']
    elif service == 'PWM':
        body = ['PROCclpwm(pin%, duty%, period%, cycles%)', '=0']
    elif service == 'L293D_BEGIN':
        body = ['IF enable% < 0 OR enable% > 31 OR input1% < 0 OR input1% > 31 OR input2% < 0 OR input2% > 31 THEN =-1',
                'IF enable% = input1% OR enable% = input2% OR input1% = input2% THEN =-1',
                'PROCpinMode(enable%, "output")', 'PROCdigitalWrite(enable%, 0)',
                'PROCpinMode(input1%, "output")', 'PROCpinMode(input2%, "output")',
                'PROCclmotor(enable%, input1%, input2%, 0)', '=enable% * 1024 + input1% * 32 + input2%']
    elif service == 'L293D_COMMAND':
        body = ['IF motor% < 0 OR motor% > 32767 THEN =-1',
                f'PROCclmotor(motor% DIV 1024, (motor% DIV 32) MOD 32, motor% MOD 32, {operands[1]})', '=0']
    elif service == 'MOTOR':
        body = [f'PROCclmotor(enable%, input1%, input2%, {operands[3]})', '=0']
    elif service == 'SPI_PINS':
        body = [f'clCircuitSpi%=FNclspipins({", ".join(map(expr, operands))})',
                'clCircuitSpiReady%=clCircuitSpi% >= 0', 'IF NOT clCircuitSpiReady% THEN =-1', '=0']
    elif service == 'LIGHT_READ':
        body = ['clCircuitLux%=FNcllightlux(scl% * 128 + sda%, address%)',
                'clCircuitLuxReady%=clCircuitLux% >= 0', 'IF NOT clCircuitLuxReady% THEN =clCircuitLux%', '=0']
    elif service == 'LIGHT_BYTE':
        body = ['IF NOT clCircuitLuxReady% THEN =-1',
                f'=(clCircuitLux% DIV {256 if operands[0] else 1}) MOD 256']
    elif service == 'OLED_SHOW':
        body = ['=FNcloledshow']
    elif service == 'LCD_BACKLIGHT':
        body = ['LOCAL status%', 'IF NOT clLcdReady% THEN =-1',
                'status%=FNclpcfwrite(clLcdPins%, clLcdAddress%, enabled%*8)',
                'IF status%=0 THEN clLcdBacklight%=enabled%', '=status%']
    elif service in {'LCD_INIT', 'LCD_BEGIN'}:
        body = ['LOCAL status%', 'clLcdReady%=0', 'clLcdPins%=scl% * 256 + sda%',
                'clLcdAddress%=address%', 'clLcdBacklight%=backlight%',
                f'clLcdGeometry%={operands[2] if service == "LCD_BEGIN" else 0}',
                'status%=FNcllcdinit(clLcdPins%, clLcdAddress%, clLcdBacklight%)',
                'clLcdReady%=status% = 0', '=status%']
    else:
        raise ValueError(f"No hosted CrispBASIC binding for {name}")
    return '\n'.join(start + body)


def modules(catalog, operands):
    files = {}
    for key, device in catalog.items():
        functions = [render_function(fn, operands(fn)) for fn in device['functions'] if available(fn)]
        if key == 'hd44780':
            for width in (16, 20):
                functions.append(f'DEF FNCircuitLcd{width}Text(message$)\nIF NOT clLcdReady% THEN =-1\n'
                                 '=FNcllcdtext(clLcdPins%, clLcdAddress%, clLcdBacklight%, message$)')
        if key == 'ssd1306':
            functions.append('DEF FNCircuitOledText(x%, y%, ink%, message$)\n=FNcloledtext(x%, y%, ink%, message$)')
        if functions:
            files[key] = '\n\n'.join(functions) + '\n'
    return files
