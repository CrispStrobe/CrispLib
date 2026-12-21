"""Device behavior and first experiments for the generated Circuit reference."""
# SPDX-License-Identifier: MIT

USAGE = {
    'ds1307': (
        'The oscillator runs the calendar from a crystal. A backup battery keeps it running when the main supply is off. The highest bit of the seconds register stops the oscillator.',
        'Select the clock bus, set a complete time and date, and take one snapshot. The quick start sets the hour to noon on leap day in 2024. The year field returns 24. Check the halt flag before trusting the fields.'),
    'mcp23017': (
        'The expander maintains separate direction, output-latch, input and pull-up registers for each port. A pin configured as an input can be sampled even while nearby pins drive outputs.',
        'Write 1 to the latch for port A before configuring its directions, then set the input mask to 254 (binary 11111110) to make GPA0 an output. With a switch from GPA1 to ground and its pull-up enabled, bit 1 reads 1 when released.'),
    'ds1621': (
        'The sensor converts temperature to a signed half-degree reading. The DONE bit shows when the conversion has finished.',
        'Start a conversion and wait one second. On a successful sample, divide the reading by two for degrees Celsius. Stop the sensor when finished.'),
    'adxl345': (
        'The chip measures acceleration along three axes. At rest, the vertical axis usually measures about 1 g, and the other axes read near zero.',
        'Start the accelerometer, wait for a sample, then read all three axes. Tilt the sensor and sample again. Multiply each count by about 0.0039 for acceleration in g.'),
    'sht3x': (
        'The sensor captures temperature and relative humidity together. Each result word carries a CRC, so a failed bus transfer or checksum invalidates both readings.',
        'Take a sample and read both values from it. Divide each by 100 for degrees Celsius and percent relative humidity.'),
    '74hc165': (
        'The parallel-load pulse captures all eight inputs together. The controller then clocks the stored bits out of QH, leaving the input switches free to change before the next capture.',
        'Set one input high and capture the port. Use Shift165Input to inspect any input from that capture. If you move a switch, call Shift165Read again to obtain its new level. The quick start reads 165 (binary 10100101) and prints 1 because parallel input A, bit 0, is high.'),
    '74hc595': (
        'The shift clock moves serial data through an internal register. The latch clock copies that register to QA–QH, so the outputs change together after all eight bits arrive.',
        'Drive OE low and keep reset high. Write 165 (binary 10100101) and retain that byte in your program. Set bit 1 with Shift595SetOutput to get 167 (binary 10100111), then write the new byte. Only QB changes. Keep the last successfully written byte if you want to update more outputs later.'),
    'as5600': (
        'A rotating magnet changes the field measured by the chip. Its raw angle covers a turn in 4096 steps. The position register can represent a separately programmed range.',
        'Center a diametrically magnetized magnet above the sensor. Check magnet status first, then turn the magnet and read the raw angle. Code 3072 represents 270° from the raw zero. AngleDegreesTenths accepts the raw code of a different mechanical zero. Use AngleMagnetPresent to check detection before using the angle.'),
    'at24c02': (
        'The chip stores 256 bytes without power. Programming happens in eight-byte pages. EepromSave splits blocks at page boundaries and polls for the chip to acknowledge each completed page.',
        'On the hosted Uno example, A5 (19) is SCL, A4 (18) is SDA, and address 80 is 0x50. Select the device and use EepromPut to fill a 16-byte buffer owned by this program run. EepromSave writes from slot 0, and EepromLoad fills from slot 0. The quick start saves two bytes across offsets 7 and 8, clears the second buffer slot, then reloads and prints 166. After an error, EepromBytesCompleted counts bytes read or pages acknowledged. Verify saved data before retrying, especially if WP is asserted. The hosted block calls share one buffer per running program.'),
    'bh1750': (
        'The sensor integrates light over a measurement interval. The library caches the latest lux word so both byte reads refer to the same measurement.',
        'Enter continuous measurement mode, refresh a sample, then compute lux as low byte + 256 × high byte. Cover the sensor and refresh again to see the reading fall.'),
    'bmp280': (
        'The chip measures pressure and temperature. Factory calibration coefficients convert the raw readings. Both values read from the library come from the same compensated snapshot.',
        'Start the sensor, sample once, then read the temperature and pressure. Read Bmp280TemperatureTenthsC and Bmp280PressureTenthsHpa. Divide each by 10 for °C and hPa. The fixture returns −12.5 °C and 987.6 hPa. When using the legacy temperature code, subtract 4000 before dividing by 100 for °C.'),
    'ds3231': (
        'A temperature-compensated oscillator keeps the calendar running. The chip stores calendar digits in binary-coded decimal and the library returns ordinary decimal field values.',
        'Read one snapshot, then obtain hours, minutes, and seconds from it. Check the oscillator-stop flag before trusting the calendar. Take another snapshot a second later; the earlier cached fields remain coherent until refreshed.'),
    'gpio': (
        'An output drives an electrical logic level. A pull-up gives an input a defined high level while the switch is open, and the closed switch pulls it to ground. Mechanical contacts can bounce.',
        'Configure the button as a pull-up input and use active level 0. Start with state 0 and keep a separate state for each button. To debounce, try polling every 5 ms with a threshold of 3 samples. Keep the new state only after a successful call, and pass both the old and new states to ButtonEvent. A hold produces one press event. The quick start waits briefly and prints 1 for a pressed button or 0 for a released button.'),
    'hd44780': (
        'The character controller stores character codes in its display memory and draws the glyphs. The I²C backpack translates bus writes into parallel data and control pulses.',
        'Initialize the display, choose the row and column, then write a string. Row and column are zero-based. The 16×2 example writes CRISP on the first row and OK starting in the third column of the second row.'),
    'ina219': (
        'The monitor measures the small signed drop across a shunt and the bus voltage relative to ground. Reversing shunt current reverses the signed measurement. The raw bus register also contains status bits.',
        'Take one snapshot and read both voltages from it. Use the conversion in the API below before printing raw codes as millivolts. To estimate current, divide the shunt voltage in volts by the actual shunt resistance in ohms.'),
    'keypad-4x4': (
        'Each key closes a switch between one row and one column. The scan drives rows in turn and reads the columns to find their intersection.',
        'Assign all eight wires in row and column order. Start with state 0 and call Keypad4Debounce on each scan, including scans with no key held. Keep the last successful state. Compare the old and new states with Keypad4PressedKey and Keypad4ReleasedKey. With a 5 ms interval, a threshold of 3 requires three matching scans. Keypad4KeyAscii maps position 10 to ASCII 56 (the character 8). For a different legend, index a row-major list of your own labels.'),
    'l293d': (
        'An H-bridge swaps the electrical polarity across the motor. The enable input controls when the bridge drives. Coasting disables drive, while braking commands the bridge to slow the motor.',
        'Wire the enable and direction inputs, and share ground between the controller and motor supply. Save the handle returned by MotorBegin. Run forward briefly, coast, then reverse; swap the motor leads if the observed forward direction is reversed.'),
    'led-pwm': (
        'The LED switches fully on and off during each cycle. Duty is the percentage of each cycle spent high and sets average on-time.',
        'Wire the LED with a series resistor. Try 25% duty and a 20 ms period. That makes each cycle 5 ms high and 15 ms low. Run enough cycles to see the pattern on the circuit scope.'),
    'max7219': (
        'The controller stores eight row bytes and refreshes the matrix itself. A bit in a row byte controls one pixel. In a chain, data for the far device travels through the near device before LOAD latches both commands.',
        'Select the clock, data, and LOAD pins, initialize brightness, then write byte 255 to light all pixels in one row. Clear that row with 0. Check orientation on the display before drawing letters.'),
    'mcp3008': (
        'The converter compares an analog input against VREF and reports one of 1024 codes. Single-ended mode measures a channel against ground; differential mode uses a channel pair.',
        'Connect ground, VREF, and the four SPI signals. With a knob or voltage source, read one single-ended channel at ground, near half VREF, and near VREF. Expect codes near 0, 512, and 1023 respectively.'),
    'mcp4725': (
        'The 12-bit DAC holds the last code written in its output register. Its supply is also its voltage reference, so the ideal output is VDD × code ÷ 4096. Register readback returns the digital code. Measure VOUT to verify the analog voltage.',
        'Connect SCL, SDA, VDD and GND, and select the address used by your module. Set 0, 2048, and 3072 to get ground, about half VDD, and about three-quarters VDD. On a 3.3 V fixture the latter steps are about 1.65 V and 2.48 V. Watch VOUT with the circuit meter or scope.'),
    'mpu6050': (
        'The accelerometer reports specific force, including gravity when at rest. The gyroscope reports angular rate. A burst read captures all axes and the internal temperature together.',
        'Lay the sensor flat and take a snapshot. Expect roughly one g on the vertical axis and small gyro readings at rest. Tilt or rotate the board and take another snapshot. Use Mpu6050AccelerationMg, Mpu6050GyroTenthsDps and Mpu6050TemperatureTenthsC after sampling. 1000 mg equals one g. The converted calls use the ranges selected by Mpu6050Begin.'),
    'nrf24': (
        'The transceiver sends and receives addressed packets over a 2.4 GHz radio link. Select SPI pins and initialize CE, channel, and payload width once, then switch between transmitting and listening.',
        'Wire SCK, MOSI, CSN, MISO, and CE, initialize both radios on the same channel with payload width 1, call NrfListen(1) on the receiver, and transmit a byte with NrfSend or NrfSendNoAck. Poll NrfAvailable before reading with NrfRead. The quick start sends the byte 65 without requesting acknowledgment and prints 0 when transmission completes. To see data arrive, open CrispLib nRF24 packet exchange in Circuit or Code. The example uses two simulated radios and prints the received bytes 65 and 67. The hosted calls carry one application byte. Native C callers can send full packets with their own byte arrays.'),
    'pcf8574': (
        'Each pin shares an output latch and an input sense circuit. Writing 0 drives low. Writing 1 releases the pin to its weak pull-up so a switch or another output can pull it low.',
        'Write 255 to release all eight pins. Try Pcf8574Pin on a snapshot with the switch at P0 open and closed. Keep a separate variable for the last successfully written latch, since a grounded switch makes the sampled pin read low while its latch stays high. The quick start clears P2 in the saved latch (251), writes the result, and reads P2 back as 0. Pcf8574UpdateLatch can change several outputs in one write.'),
    'servo': (
        'A servo interprets the high time of a recurring control pulse as a position command. The rest of the 20 ms frame is low. It takes multiple frames for the shaft to move to the new position.',
        'Power the servo from an appropriate supply with a common ground. Send a train of 1 ms pulses, then one of 2 ms pulses, and observe the movement. Check the servo specifications before relying on an exact angle.'),
    'seven-segment': (
        'Each segment is a separate LED. The 74HC595 holds the segment pattern between writes, so one mask displays a digit without a refresh loop.',
        'Connect the common cathode to ground and use a resistor for each segment. Display digit 0, then 10 for A. If the letter is distorted, verify the segment-to-output order.'),
    'sgp30': (
        'The sensor responds to gases and reports raw hydrogen and ethanol signals. The chip sends a CRC for each word, which the driver checks before accepting the sample.',
        'Read both channels from the same snapshot. Treat the results as raw sensor signals; compare changes over time under consistent conditions. The raw driver supplies neither calibrated gas concentration nor an air-quality index.'),
    'sh1106': (
        'The display stores pixels in 8-pixel-high pages. Its controller RAM is wider than the visible panel. The offset tells the driver where the visible columns begin.',
        'Set the module offset and I²C address, clear the local buffer, draw text or pixels, and show the frame. If the content is shifted horizontally, check the module offset before changing the drawing coordinates.'),
    'ssd1306': (
        'The screen is arranged in eight pages, each eight pixels tall. A byte sets one vertical strip. On buffered targets, drawing updates RAM on the controller running the program until you send the frame.',
        'Initialize the panel and write 255 to one page and column. The panel should show eight stacked pixels. On a buffered target, draw your text in the local buffer and call show to transfer it to the panel.'),
    'tcs34725': (
        'The chip integrates light into clear, red, green, and blue channels. Raw values depend on lighting, gain, and integration time.',
        'Take a snapshot under steady lighting. Record the clear reading and then compare RGB values for objects under the same lighting. Keep gain and integration fixed if you want to compare runs. For each channel, multiply the thousands of counts by 1000 and add the remainder. For example, 65 and 535 represent 65,535 counts.'),
    'tmp36': (
        'The sensor output rises by 10 mV per °C and is 500 mV at 0 °C. The library converts the ADC code using the reference voltage you supply.',
        'Connect VOUT to the selected MCP3008 channel and pass the actual ADC reference in millivolts. A result of 750 mV corresponds to 25.0 °C. A result of 400 mV corresponds to −10.0 °C.'),
    'veml7700': (
        'The ambient and white channels measure light with different spectral responses. Their raw counts depend on the configured gain and integration time.',
        'Take a snapshot at a fixed configuration, then cover and uncover the sensor. Compare the readings from the same channel. Call Veml7700Lux after Veml7700Begin and Veml7700Sample for nominal whole lux. The default 1× gain and 100 ms integration use 0.0672 lux per count. The white channel remains a raw count.'),
}
