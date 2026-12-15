// SPDX-License-Identifier: MIT
#include "CrispLib.h"
#include <limits.h>

namespace Crisp {

static int wireExchange(void *context, int address, const unsigned char *tx, int txSize,
                    unsigned char *rx, int rxSize) {
    auto &wire = *static_cast<TwoWire *>(context);
    wire.beginTransmission(address);
    const size_t written = wire.write(tx, txSize);
    const uint8_t status = wire.endTransmission(rxSize == 0 || written != static_cast<size_t>(txSize));
    if (status || written != static_cast<size_t>(txSize)) return -2;
    if (rxSize && wire.requestFrom(static_cast<uint8_t>(address), static_cast<uint8_t>(rxSize)) != rxSize)
        return -2;
    for (int i = 0; i < rxSize; ++i) rx[i] = wire.read();
    return 0;
}

static int wireDelay(void *, int milliseconds) {
    delay(milliseconds);
    return 0;
}

crisp_i2c_bus DS1307::bus() { return {&wire_, wireExchange, wireDelay}; }

bool DS1307::begin() {
    wire_.begin();
    return isRunning() >= 0;
}

bool DS1307::now(DateTime &value) {
    auto transport = bus();
    uint8_t fields[CRISP_RTC_FIELDS];
    if (crisp_ds1307_read(&transport, fields)) return false;
    value = {2000u + fields[CRISP_RTC_YEAR], fields[CRISP_RTC_MONTH], fields[CRISP_RTC_DAY],
             fields[CRISP_RTC_HOURS], fields[CRISP_RTC_MINUTES], fields[CRISP_RTC_SECONDS],
             fields[CRISP_RTC_WEEKDAY]};
    return true;
}

bool DS1307::adjust(const DateTime &value) {
    if (value.year < 2000 || value.year > 2099) return false;
    auto transport = bus();
    const uint8_t fields[] = {value.second, value.minute, value.hour, value.weekday, value.day,
                              value.month, static_cast<uint8_t>(value.year - 2000)};
    return crisp_ds1307_set(&transport, fields) == 0;
}

int DS1307::isRunning() {
    auto transport = bus();
    return crisp_ds1307_running(&transport);
}

bool DS1307::setRunning(bool enabled) {
    auto transport = bus();
    return crisp_ds1307_set_running(&transport, enabled) == 0;
}

bool DS1307::squareWave(crisp_ds1307_output mode) {
    auto transport = bus();
    return crisp_ds1307_square_wave(&transport, mode) == 0;
}

bool DS1307::readRam(uint8_t offset, uint8_t *bytes, uint8_t size) {
    if (offset + size > CRISP_DS1307_RAM_SIZE || (!bytes && size)) return false;
    auto transport = bus();
    if (size <= 30) return crisp_ds1307_ram_read(&transport, offset, bytes, size) == 0;
    return readRam(offset, bytes, 30) && readRam(offset + 30, bytes + 30, size - 30);
}

bool DS1307::writeRam(uint8_t offset, const uint8_t *bytes, uint8_t size) {
    if (offset + size > CRISP_DS1307_RAM_SIZE || (!bytes && size)) return false;
    auto transport = bus();
    if (size <= 30) return crisp_ds1307_ram_write(&transport, offset, bytes, size) == 0;
    return writeRam(offset, bytes, 30) && writeRam(offset + 30, bytes + 30, size - 30);
}

bool QMI8658C::begin(uint8_t address, const crisp_qmi8658c_config *config) {
    wire_.begin();
    bus_ = {&wire_, wireExchange, wireDelay};
    if (address) return crisp_qmi8658c_begin(&imu_, &bus_, address, config) == 0;
    return crisp_qmi8658c_begin(&imu_, &bus_, CRISP_QMI8658C_ADDRESS_HIGH, config) == 0 ||
           crisp_qmi8658c_begin(&imu_, &bus_, CRISP_QMI8658C_ADDRESS_LOW, config) == 0;
}

int QMI8658C::read(crisp_qmi8658c_sample &sample) { return crisp_qmi8658c_read(&imu_, &sample); }
int QMI8658C::readRaw(crisp_qmi8658c_raw &sample) { return crisp_qmi8658c_read_raw(&imu_, &sample); }
bool QMI8658C::end() { return crisp_qmi8658c_end(&imu_) == 0; }

void HC_SR04::begin() {
    digitalWrite(trigger_, LOW);
    pinMode(trigger_, OUTPUT);
    pinMode(echo_, INPUT);
}

int HC_SR04::distanceMm(unsigned long timeoutUs) {
    digitalWrite(trigger_, LOW);
    delayMicroseconds(2);
    digitalWrite(trigger_, HIGH);
    delayMicroseconds(10);
    digitalWrite(trigger_, LOW);
    return crisp_hcsr04_mm(pulseIn(echo_, HIGH, timeoutUs));
}

float HC_SR04::distanceCm(unsigned long timeoutUs) {
    const int mm = distanceMm(timeoutUs);
    return mm < 0 ? -1.0f : mm / 10.0f;
}

float HC_SR04::averageCm(uint8_t samples, unsigned long timeoutUs) {
    unsigned long total = 0;
    int minimum = 4000, maximum = 0;
    unsigned int valid = 0;
    for (unsigned int i = 0; i < samples; ++i) {
        if (i) delay(60);
        const int distance = distanceMm(timeoutUs);
        if (distance < 0) continue;
        if (distance < minimum) minimum = distance;
        if (distance > maximum) maximum = distance;
        total += distance;
        ++valid;
    }
    if (!valid) return -1.0f;
    if (valid >= 3) {
        total -= minimum + maximum;
        valid -= 2;
    }
    return total / (10.0f * valid);
}

void DHT11::begin() {
    pinMode(pin_, INPUT_PULLUP);
    last_ = millis();
    sampling_ = false;
    valid_ = false;
}

int DHT11::pulse(uint8_t level) {
    if (digitalRead(pin_) != level) return -1;
    const unsigned long start = micros();
    unsigned long elapsed;
    do {
        elapsed = micros() - start;
        if (elapsed >= 110) return -1;
    } while (digitalRead(pin_) == level);
    return static_cast<int>(elapsed);
}

bool DHT11::capture() {
    uint8_t frame[5] = {};
    pinMode(pin_, INPUT_PULLUP);
    const unsigned long start = micros();
    while (digitalRead(pin_) == HIGH) {
        if (micros() - start >= 110) return false;
    }
    if (pulse(LOW) < 45 || pulse(HIGH) < 45) return false;
    for (auto &byte : frame) {
        for (int bit = 0; bit < 8; ++bit) {
            if (pulse(LOW) < 15) return false;
            const int high = pulse(HIGH);
            if (high < 12) return false;
            byte = (byte << 1) | (high >= 45);
        }
    }
    return crisp_dht11_decode(frame, &temperature_, &humidity_) == 0;
}

void DHT11::values(float &temperatureC, float &humidityPercent) const {
    temperatureC = temperature_ / 10.0f;
    humidityPercent = humidity_ / 10.0f;
}

DHT11::Sample DHT11::poll(float &temperatureC, float &humidityPercent) {
    const unsigned long now = millis();
    if (!sampling_) {
        if (now - last_ >= 2000) {
            digitalWrite(pin_, LOW);
            pinMode(pin_, OUTPUT);
            last_ = now;
            sampling_ = true;
        }
        return Sample::Waiting;
    }
    if (now - last_ < 20) return Sample::Waiting;
    sampling_ = false;
    valid_ = capture();
    if (!valid_) return Sample::Error;
    values(temperatureC, humidityPercent);
    return Sample::Ready;
}

bool DHT11::read(float &temperatureC, float &humidityPercent) {
    poll(temperatureC, humidityPercent);
    if (sampling_) {
        const unsigned long elapsed = millis() - last_;
        if (elapsed < 20) delay(20 - elapsed);
        poll(temperatureC, humidityPercent);
    }
    if (!valid_) return false;
    values(temperatureC, humidityPercent);
    return true;
}

int LCD1602::nibble(void *context, int rs, unsigned char nibble) {
    auto &lcd = *static_cast<LCD1602 *>(context);
    digitalWrite(lcd.rs_, rs);
    for (uint8_t i = 0; i < 4; ++i) digitalWrite(lcd.pins_[i], (nibble >> i) & 1);
    digitalWrite(lcd.enable_, HIGH);
    delayMicroseconds(1);
    digitalWrite(lcd.enable_, LOW);
    return 0;
}

static void waitMicroseconds(unsigned int us) {
    if (us >= 1000) delay(us / 1000);
    if (us % 1000) delayMicroseconds(us % 1000);
}

void LCD1602::waitUs(void *, unsigned int us) { waitMicroseconds(us); }

void LCD1602::begin() {
    digitalWrite(enable_, LOW);
    pinMode(enable_, OUTPUT);
    pinMode(rs_, OUTPUT);
    for (auto pin : pins_) pinMode(pin, OUTPUT);
    flags_ = 4;
    entry_ = 2;
    auto transport = bus();
    crisp_lcd4_begin(&transport);
}

void LCD1602::command(uint8_t value) {
    auto transport = bus();
    crisp_lcd4_command(&transport, value);
}

void LCD1602::clear() {
    command(1);
    // Clear resets the controller to increment mode without changing the shift flag.
    if (!(entry_ & 2)) command(4 | entry_);
}
void LCD1602::home() { command(2); }
void LCD1602::scrollLeft() { command(0x18); }
void LCD1602::scrollRight() { command(0x1c); }

bool LCD1602::setCursor(uint8_t column, uint8_t row) {
    auto transport = bus();
    return crisp_lcd4_cursor(&transport, column, row) == 0;
}

bool LCD1602::createChar(uint8_t slot, const uint8_t (&rows)[8]) {
    if (slot > 7) return false;
    const bool decrement = !(entry_ & 2);
    if (decrement) command(4 | entry_ | 2);
    auto transport = bus();
    const bool written = crisp_lcd4_glyph(&transport, slot, rows) == 0;
    if (decrement) command(4 | entry_);
    return written;
}

size_t LCD1602::write(uint8_t value) {
    auto transport = bus();
    return crisp_lcd4_put(&transport, value) == 0 ? 1 : 0;
}

void LCD1602::displayFlag(uint8_t mask, bool on) {
    flags_ = on ? (flags_ | mask) : (flags_ & ~mask);
    command(8 | flags_);
}

void LCD1602::display(bool on) { displayFlag(4, on); }
void LCD1602::cursor(bool on) { displayFlag(2, on); }
void LCD1602::blink(bool on) { displayFlag(1, on); }

void LCD1602::entryFlag(uint8_t mask, bool on) {
    entry_ = on ? (entry_ | mask) : (entry_ & ~mask);
    auto transport = bus();
    crisp_lcd4_entry_mode(&transport, (entry_ >> 1) & 1, entry_ & 1);
}

void LCD1602::leftToRight() { entryFlag(2, true); }
void LCD1602::rightToLeft() { entryFlag(2, false); }
void LCD1602::autoscroll(bool on) { entryFlag(1, on); }

int Max7219Matrix::transfer(void *context, const unsigned char *bytes, unsigned char *, int size) {
    auto &selection = *static_cast<Selection *>(context);
    auto &matrix = selection.matrix;
    digitalWrite(matrix.select_, LOW);
    for (uint8_t remaining = matrix.deviceCount_; remaining != 0; --remaining) {
        const bool selected = selection.device == matrix.deviceCount_ ||
                              selection.device == remaining - 1;
        for (int i = 0; i < size; ++i)
            shiftOut(matrix.data_, matrix.clock_, MSBFIRST, selected ? bytes[i] : 0);
    }
    digitalWrite(matrix.select_, HIGH);
    return 0;
}

void Max7219Matrix::command(int reg, int value, uint8_t device) {
    Selection selected = {*this, device};
    crisp_spi_bus transport = {&selected, transfer};
    crisp_max7219_write(&transport, reg, value);
}

bool Max7219Matrix::begin(uint8_t intensity) {
    if (intensity > 15) return false;
    digitalWrite(select_, HIGH);
    digitalWrite(clock_, LOW);
    pinMode(select_, OUTPUT);
    pinMode(data_, OUTPUT);
    pinMode(clock_, OUTPUT);
    Selection all = {*this, deviceCount_};
    crisp_spi_bus transport = {&all, transfer};
    if (crisp_max7219_init(&transport, intensity)) return false;
    for (uint8_t device = 0; device < deviceCount_; ++device)
        memset(rows(device), 0, 8);
    return true;
}

bool Max7219Matrix::brightness(uint8_t intensity, uint8_t device) {
    if (intensity > 15 || device >= deviceCount_) return false;
    command(10, intensity, device);
    return true;
}

void Max7219Matrix::sleep(bool enabled, uint8_t device) {
    if (device < deviceCount_) command(12, !enabled, device);
}

void Max7219Matrix::clear(uint8_t device) {
    if (device >= deviceCount_) return;
    for (uint8_t index = 0; index < 8; ++index) row(index, 0, device);
}

bool Max7219Matrix::row(uint8_t index, uint8_t pattern, uint8_t device) {
    if (index >= 8 || device >= deviceCount_) return false;
    rows(device)[index] = pattern;
    command(index + 1, pattern, device);
    return true;
}

bool Max7219Matrix::column(uint8_t index, uint8_t pattern, uint8_t device) {
    if (index >= 8 || device >= deviceCount_) return false;
    for (uint8_t i = 0; i < 8; ++i) pixel(i, index, pattern & (128 >> i), device);
    return true;
}

bool Max7219Matrix::pixel(uint8_t y, uint8_t x, bool on, uint8_t device) {
    if (y >= 8 || x >= 8 || device >= deviceCount_) return false;
    const uint8_t mask = 128 >> x;
    const uint8_t previous = rows(device)[y];
    return row(y, on ? (previous | mask) : (previous & ~mask), device);
}

void ShiftRegister595::begin() {
    pinMode(data_, OUTPUT);
    digitalWrite(clock_, LOW);
    pinMode(clock_, OUTPUT);
    pinMode(latch_, OUTPUT);
    write(0);
}

void ShiftRegister595::writeChain(const uint8_t *bytes, size_t count) {
    if (!bytes || !count) return;
    digitalWrite(latch_, LOW);
    for (size_t i = 0; i < count; ++i) shiftOut(data_, clock_, MSBFIRST, bytes[i]);
    digitalWrite(latch_, HIGH);
    output_ = bytes[count - 1];
}

void ShiftRegister595::write(uint8_t value) { writeChain(&value, 1); }

bool ShiftRegister595::writePin(uint8_t pin, bool value) {
    if (pin >= 8) return false;
    const uint8_t mask = 1u << pin;
    write(value ? (output_ | mask) : (output_ & ~mask));
    return true;
}

static constexpr unsigned long DigitSlotUs = 2500;

SevenSegment4::SevenSegment4(ShiftRegister595 &segments, const uint8_t (&digitPins)[4],
                             bool commonAnode, bool digitActiveHigh)
    : segments_(segments), pins_{digitPins[0], digitPins[1], digitPins[2], digitPins[3]},
      commonAnode_(commonAnode), activeHigh_(digitActiveHigh) {}

void SevenSegment4::begin() {
    for (auto pin : pins_) {
        digitalWrite(pin, !activeHigh_);
        pinMode(pin, OUTPUT);
    }
    segments_.begin();
    segments_.write(commonAnode_ ? 255 : 0);
    showing_ = false;
    digit_ = 3;
    started_ = micros() - DigitSlotUs;
}

bool SevenSegment4::setNumber(long value, uint8_t decimals, bool leadingZeroes) {
    return crisp_seven_segment_number(patterns_, 4, value, decimals, leadingZeroes) == 0;
}

bool SevenSegment4::setText(const char *text) {
    return crisp_seven_segment_text(patterns_, 4, text) == 0;
}

void SevenSegment4::setSegments(const uint8_t (&patterns)[4]) {
    for (uint8_t i = 0; i < 4; ++i) patterns_[i] = patterns[i];
}

void SevenSegment4::blankDigit() {
    if (!showing_) return;
    digitalWrite(pins_[digit_], !activeHigh_);
    showing_ = false;
}

void SevenSegment4::clear() {
    for (auto &pattern : patterns_) pattern = 0;
    blankDigit();
}

bool SevenSegment4::brightness(uint8_t percent) {
    if (percent > 100) return false;
    duty_ = percent;
    if (!duty_) blankDigit();
    return true;
}

void SevenSegment4::refresh() {
    const unsigned long now = micros();
    const unsigned long elapsed = now - started_;
    if (elapsed < DigitSlotUs) {
        if (elapsed >= DigitSlotUs * duty_ / 100) blankDigit();
        return;
    }
    blankDigit();
    digit_ = (digit_ + 1) & 3;
    started_ = now;
    const uint8_t pattern = patterns_[digit_];
    segments_.write(commonAnode_ ? static_cast<uint8_t>(~pattern) : pattern);
    if (!duty_ || !pattern) return;
    digitalWrite(pins_[digit_], activeHigh_);
    showing_ = true;
}

bool RotaryEncoder::begin(uint8_t edgesPerDetent) {
    if (edgesPerDetent != 1 && edgesPerDetent != 2 && edgesPerDetent != 4) return false;
    pinMode(a_, INPUT_PULLUP);
    pinMode(b_, INPUT_PULLUP);
    previous_ = levels();
    edges_ = edgesPerDetent;
    reset();
    return true;
}

uint8_t RotaryEncoder::levels() const {
    return (digitalRead(a_) == HIGH) | ((digitalRead(b_) == HIGH) << 1);
}

int RotaryEncoder::update() {
    const uint8_t current = levels();
    if (current == previous_) return 0;
    const int edge = crisp_quadrature_edge(previous_, current);
    previous_ = current;
    if (!edge) {
        partial_ = 0;
        return 0;
    }
    partial_ += edge;
    if (partial_ != edges_ && partial_ != -edges_) return 0;
    partial_ = 0;
    if ((edge > 0 && position_ == LONG_MAX) || (edge < 0 && position_ == LONG_MIN)) return 0;
    position_ += edge;
    return edge;
}

Keypad4x4::Keypad4x4(const uint8_t (&rows)[4], const uint8_t (&columns)[4]) {
    for (uint8_t i = 0; i < 4; ++i) {
        rows_[i] = rows[i];
        columns_[i] = columns[i];
    }
}

void Keypad4x4::begin(uint16_t debounceMs) {
    debounceMs_ = debounceMs;
    for (uint8_t i = 0; i < 4; ++i) {
        pinMode(rows_[i], INPUT);
        pinMode(columns_[i], INPUT_PULLUP);
    }
    candidate_ = stable_ = pressed_ = released_ = 0;
    changed_ = millis();
}

bool Keypad4x4::scan(uint16_t &mask) {
    uint8_t observed[4] = {};
    mask = 0;
    for (uint8_t row = 0; row < 4; ++row) {
        digitalWrite(rows_[row], LOW);
        pinMode(rows_[row], OUTPUT);
        delayMicroseconds(3);
        for (uint8_t col = 0; col < 4; ++col) {
            if (digitalRead(columns_[col]) == LOW) observed[row] |= 1u << col;
        }
        pinMode(rows_[row], INPUT);
        for (uint8_t prior = 0; prior < row; ++prior) {
            const uint8_t common = observed[row] & observed[prior];
            // Two common columns can be a phantom rectangle on the undioded keypad.
            if (common & (common - 1)) return false;
        }
        mask |= static_cast<uint16_t>(observed[row]) << (row * 4);
    }
    return true;
}

bool Keypad4x4::update() {
    uint16_t observed;
    pressed_ = released_ = 0;
    const unsigned long now = millis();
    if (!scan(observed)) {
        changed_ = now;
        return false;
    }
    if (observed != candidate_) {
        candidate_ = observed;
        changed_ = now;
    }
    if (now - changed_ < debounceMs_ || candidate_ == stable_) return false;
    pressed_ = candidate_ & ~stable_;
    released_ = stable_ & ~candidate_;
    stable_ = candidate_;
    return true;
}

char Keypad4x4::firstPressed(const char *layout) const {
    if (layout) {
        for (uint8_t i = 0; i < 16 && layout[i]; ++i) {
            if (pressed_ & (1u << i)) return layout[i];
        }
    }
    return '\0';
}

void Stepper28BYJ48::begin() {
    for (auto pin : pins_) {
        digitalWrite(pin, LOW);
        pinMode(pin, OUTPUT);
    }
    last_ = micros();
}

bool Stepper28BYJ48::setSpeed(unsigned int halfStepsPerSecond) {
    if (!halfStepsPerSecond || halfStepsPerSecond > 1000) return false;
    interval_ = 1000000UL / halfStepsPerSecond;
    return true;
}

bool Stepper28BYJ48::run() {
    const unsigned long now = micros();
    if (!moving() || now - last_ < interval_) return false;
    const int direction = target_ > position_ ? 1 : -1;
    phase_ = (phase_ + direction + 8) % 8;
    const int coils = crisp_stepper_coils(phase_);
    for (uint8_t i = 0; i < 4; ++i) digitalWrite(pins_[i], (coils >> i) & 1);
    position_ += direction;
    last_ = now;
    return true;
}

void Stepper28BYJ48::release() {
    stop();
    for (const auto pin : pins_) digitalWrite(pin, LOW);
}

bool RF24::begin(uint8_t channel, const uint8_t (&address)[5], uint8_t payloadSize) {
    digitalWrite(ce_, LOW);
    digitalWrite(csn_, HIGH);
    pinMode(ce_, OUTPUT);
    pinMode(csn_, OUTPUT);
    spi_.begin();
    return crisp_nrf24_init(&radio_, channel, address, payloadSize) == 0;
}

bool RF24::setAutoAck(bool enabled, uint8_t retries, uint16_t retryDelayUs) {
    if (retryDelayUs > 4000) return false;
    return crisp_nrf24_set_auto_ack(&radio_, enabled, retries, retryDelayUs) == 0;
}

bool RF24::listen(bool enabled) { return crisp_nrf24_listen(&radio_, enabled) == 0; }

bool RF24::setDynamicPayloads(bool enabled) {
    return crisp_nrf24_set_dynamic_payloads(&radio_, enabled) == 0;
}

bool RF24::send(const uint8_t *bytes, uint8_t size) { return crisp_nrf24_send(&radio_, bytes, size) == 0; }

int RF24::receive(uint8_t *bytes, uint8_t size) { return crisp_nrf24_receive(&radio_, bytes, size); }

int RF24::receivePacket(uint8_t *bytes, uint8_t capacity) {
    return crisp_nrf24_receive_dynamic(&radio_, bytes, capacity);
}

int RF24::readByte() {
    uint8_t byte;
    const int status = receive(&byte, 1);
    return status > 0 ? byte : -1;
}

int RF24::transfer(void *context, const unsigned char *tx, unsigned char *rx, int size) {
    auto &radio = *static_cast<RF24 *>(context);
    radio.spi_.beginTransaction(SPISettings(4000000, MSBFIRST, SPI_MODE0));
    digitalWrite(radio.csn_, LOW);
    for (int i = 0; i < size; ++i) {
        const uint8_t answer = radio.spi_.transfer(tx[i]);
        if (rx) rx[i] = answer;
    }
    digitalWrite(radio.csn_, HIGH);
    radio.spi_.endTransaction();
    return 0;
}

int RF24::enable(void *context, int level) {
    digitalWrite(static_cast<RF24 *>(context)->ce_, level ? HIGH : LOW);
    return 0;
}

void RF24::waitUs(void *, unsigned int us) { waitMicroseconds(us); }

} // namespace Crisp
