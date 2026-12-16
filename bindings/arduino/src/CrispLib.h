// SPDX-License-Identifier: MIT
#ifndef CRISPLIB_ARDUINO_H
#define CRISPLIB_ARDUINO_H

#include <Arduino.h>
#include <SPI.h>
#include <Wire.h>

extern "C" {
#include "crisp/ds1307.h"
#include "crisp/nrf24.h"
#include "crisp/hd44780_gpio.h"
#include "crisp/uno_kit.h"
#include "crisp/analog_kit.h"
#include "crisp/qmi8658c.h"
#include "crisp/seven_segment.h"
}

namespace Crisp {

inline int analogScale(int raw, int zero, int full) { return crisp_analog_scale(raw, zero, full); }
inline int joystickAxis(int raw, int low, int center, int high, int deadZone) {
    return crisp_joystick_axis(raw, low, center, high, deadZone);
}
inline int ntcTemperature(int raw, bool highSide = true) {
    return crisp_ntc3950_temperature(raw, highSide);
}

struct DateTime {
    unsigned int year;
    uint8_t month, day, hour, minute, second, weekday;
};

class DS1307 {
public:
    explicit DS1307(TwoWire &wire = Wire) : wire_(wire) {}
    bool begin();
    bool now(DateTime &value);
    bool adjust(const DateTime &value);
    int isRunning();
    bool setRunning(bool enabled);
    bool squareWave(crisp_ds1307_output mode);
    bool readRam(uint8_t offset, uint8_t *bytes, uint8_t size);
    bool writeRam(uint8_t offset, const uint8_t *bytes, uint8_t size);
private:
    TwoWire &wire_;
    crisp_i2c_bus bus();
};

class QMI8658C {
public:
    explicit QMI8658C(TwoWire &wire = Wire) : wire_(wire) {}
    QMI8658C(const QMI8658C &) = delete;
    QMI8658C &operator=(const QMI8658C &) = delete;
    // Omit address to probe both possible I2C addresses.
    bool begin(uint8_t address = 0, const crisp_qmi8658c_config *config = nullptr);
    int read(crisp_qmi8658c_sample &sample);
    int readRaw(crisp_qmi8658c_raw &sample);
    bool end();
private:
    TwoWire &wire_;
    crisp_i2c_bus bus_ = {};
    crisp_qmi8658c imu_ = {};
};

class HC_SR04 {
public:
    HC_SR04(uint8_t trigger, uint8_t echo) : trigger_(trigger), echo_(echo) {}
    void begin();
    int distanceMm(unsigned long timeoutUs = 30000UL);
    float distanceCm(unsigned long timeoutUs = 30000UL);
    float averageCm(uint8_t samples = 5, unsigned long timeoutUs = 30000UL);
private:
    uint8_t trigger_, echo_;
};

class DHT11 {
public:
    enum class Sample { Waiting, Ready, Error };
    explicit DHT11(uint8_t pin) : pin_(pin) {}
    void begin();
    // Returns a cached sample during the two-second sampling interval.
    bool read(float &temperatureC, float &humidityPercent);
    Sample poll(float &temperatureC, float &humidityPercent);
private:
    uint8_t pin_;
    unsigned long last_ = 0;
    bool sampling_ = false, valid_ = false;
    int temperature_ = 0, humidity_ = 0;
    int pulse(uint8_t level);
    bool capture();
    void values(float &temperatureC, float &humidityPercent) const;
};

class LCD1602 : public Print {
public:
    LCD1602(uint8_t rs, uint8_t enable, uint8_t d4, uint8_t d5, uint8_t d6, uint8_t d7)
        : rs_(rs), enable_(enable), pins_{d4, d5, d6, d7} {}
    void begin();
    void clear();
    void home();
    bool setCursor(uint8_t column, uint8_t row);
    bool createChar(uint8_t slot, const uint8_t (&rows)[8]);
    void scrollLeft();
    void scrollRight();
    void leftToRight();
    void rightToLeft();
    void autoscroll(bool on = true);
    void display(bool on = true);
    void cursor(bool on = true);
    void blink(bool on = true);
    using Print::write;
    size_t write(uint8_t value) override;
private:
    uint8_t rs_, enable_, pins_[4], flags_ = 4, entry_ = 2;
    crisp_lcd4 bus() { return {this, nibble, waitUs}; }
    void command(uint8_t value);
    void displayFlag(uint8_t mask, bool on);
    void entryFlag(uint8_t mask, bool on);
    static int nibble(void *, int, unsigned char);
    static void waitUs(void *, unsigned int);
};

class Max7219Matrix {
public:
    Max7219Matrix(uint8_t data, uint8_t clock, uint8_t select)
        : data_(data), clock_(clock), select_(select) {}
    // Provide eight writable row bytes for every device after the first.
    template <size_t ExtraDevices>
    Max7219Matrix(uint8_t data, uint8_t clock, uint8_t select,
                  uint8_t (&extraRows)[ExtraDevices][8])
        : data_(data), clock_(clock), select_(select), deviceCount_(ExtraDevices + 1),
          extraRows_(extraRows) {
        static_assert(ExtraDevices < 255, "Too many chained MAX7219 devices");
    }
    bool begin(uint8_t intensity = 4);
    bool brightness(uint8_t intensity, uint8_t device = 0);
    void sleep(bool enabled, uint8_t device = 0);
    void clear(uint8_t device = 0);
    bool row(uint8_t index, uint8_t pattern, uint8_t device = 0);
    bool column(uint8_t index, uint8_t pattern, uint8_t device = 0);
    bool pixel(uint8_t row, uint8_t column, bool on = true, uint8_t device = 0);
private:
    struct Selection {
        Max7219Matrix &matrix;
        uint8_t device;
    };
    uint8_t data_, clock_, select_, deviceCount_ = 1, rows_[8] = {};
    uint8_t (*extraRows_)[8] = nullptr;
    uint8_t *rows(uint8_t device) { return device == 0 ? rows_ : extraRows_[device - 1]; }
    void command(int reg, int value, uint8_t device);
    static int transfer(void *, const unsigned char *, unsigned char *, int);
};

class ShiftRegister595 {
public:
    ShiftRegister595(uint8_t data, uint8_t clock, uint8_t latch)
        : data_(data), clock_(clock), latch_(latch), output_(0) {}
    void begin();
    void write(uint8_t value);
    bool writePin(uint8_t pin, bool value);
    uint8_t output() const { return output_; }
    // MSB first. Pass the byte for the farthest device first in a chain.
    void writeChain(const uint8_t *bytes, size_t count);
private:
    uint8_t data_, clock_, latch_, output_;
};

class SevenSegment4 {
public:
    SevenSegment4(ShiftRegister595 &segments, const uint8_t (&digitPins)[4],
                  bool commonAnode = false, bool digitActiveHigh = true);
    void begin();
    bool setNumber(long scaledValue, uint8_t decimals = 0, bool leadingZeroes = false);
    bool setText(const char *text);
    void setSegments(const uint8_t (&patterns)[4]);
    void clear();
    bool brightness(uint8_t percent);
    void refresh();
private:
    ShiftRegister595 &segments_;
    uint8_t pins_[4], patterns_[4] = {}, digit_ = 3, duty_ = 100;
    bool commonAnode_, activeHigh_, showing_ = false;
    unsigned long started_ = 0;
    void blankDigit();
};

class RotaryEncoder {
public:
    RotaryEncoder(uint8_t a, uint8_t b) : a_(a), b_(b) {}
    bool begin(uint8_t edgesPerDetent = 4);
    int update();
    long position() const { return position_; }
    void reset(long position = 0) { position_ = position; partial_ = 0; }
private:
    uint8_t a_, b_, edges_ = 4, previous_ = 0;
    int8_t partial_ = 0;
    long position_ = 0;
    uint8_t levels() const;
};

class Keypad4x4 {
public:
    Keypad4x4(const uint8_t (&rows)[4], const uint8_t (&columns)[4]);
    void begin(uint16_t debounceMs = 20);
    // Snapshots are row-major. Take pressed/released after each update.
    bool update();
    uint16_t pressed() const { return pressed_; }
    uint16_t released() const { return released_; }
    uint16_t down() const { return stable_; }
    char firstPressed(const char *layout = "123A456B789C*0#D") const;
private:
    uint8_t rows_[4], columns_[4];
    uint16_t debounceMs_ = 20, candidate_ = 0, stable_ = 0, pressed_ = 0, released_ = 0;
    unsigned long changed_ = 0;
    bool scan(uint16_t &mask);
};

class Stepper28BYJ48 {
public:
    Stepper28BYJ48(uint8_t in1, uint8_t in2, uint8_t in3, uint8_t in4)
        : pins_{in1, in2, in3, in4} {}
    void begin();
    bool setSpeed(unsigned int halfStepsPerSecond);
    void moveTo(long position) { target_ = position; }
    long position() const { return position_; }
    bool moving() const { return position_ != target_; }
    bool run();
    void stop() { target_ = position_; }
    void release();
private:
    uint8_t pins_[4], phase_ = 0;
    long position_ = 0, target_ = 0;
    unsigned long interval_ = 4000, last_ = 0;
};

class RF24 {
public:
    enum DataRate : uint8_t { Rate1Mbps, Rate2Mbps, Rate250Kbps };
    enum CrcLength : uint8_t { CrcOff, Crc8, Crc16 };

    RF24(uint8_t ce, uint8_t csn, SPIClass &spi = SPI) : ce_(ce), csn_(csn), spi_(spi) {}
    RF24(uint8_t ce, uint8_t csn, uint32_t spiHz, SPIClass &spi = SPI)
        : ce_(ce), csn_(csn), spi_(spi), spiHz_(spiHz > 10000000 ? 10000000 : spiHz) {}
    RF24(const RF24 &) = delete;
    RF24 &operator=(const RF24 &) = delete;
    bool begin(uint8_t channel, const uint8_t (&address)[5], uint8_t payloadSize = 1);
    bool begin();
    bool setAutoAck(bool enabled = true, uint8_t retries = 3, uint16_t retryDelayUs = 750);
    bool setPipeAutoAck(uint8_t pipe, bool enabled);
    bool setAutoAckAll(bool enabled = true);
    bool setRetries(uint8_t delay, uint8_t count);
    bool setDynamicPayloads(bool enabled = true);
    bool setDynamicAck(bool enabled = true);
    bool setAckPayloads(bool enabled = true);
    bool enableDynamicPayloads() { return setDynamicPayloads(); }
    bool disableDynamicPayloads() { return setDynamicPayloads(false); }
    bool enableDynamicAck() { return setDynamicAck(); }
    bool enableAckPayload() { return setAckPayloads(); }
    bool disableAckPayload() { return setAckPayloads(false); }
    bool writeAckPayload(uint8_t pipe, const uint8_t *bytes, uint8_t size);
    bool listen(bool enabled = true);
    bool startListening() { return listen(); }
    bool stopListening() { return listen(false); }
    bool openWritingPipe(const uint8_t *address);
    bool openWritingPipe(uint64_t address);
    bool openReadingPipe(uint8_t pipe, const uint8_t *address);
    bool openReadingPipe(uint8_t pipe, uint64_t address);
    bool closeReadingPipe(uint8_t pipe);
    bool toggleAllPipes(bool enabled);
    bool available(uint8_t *pipe = nullptr);
    bool send(const uint8_t *bytes, uint8_t size);
    bool send(uint8_t byte) { return send(&byte, 1); }
    bool sendNoAck(const uint8_t *bytes, uint8_t size);
    bool write(const void *bytes, uint8_t size, bool noAck = false);
    bool startWrite(const void *bytes, uint8_t size, bool noAck = false);
    bool startFastWrite(const void *bytes, uint8_t size, bool noAck = false, bool startTx = true);
    bool writeFast(const void *bytes, uint8_t size, bool noAck = false);
    bool writeBlocking(const void *bytes, uint8_t size, uint32_t timeoutMs);
    bool txStandBy(uint32_t timeoutMs = 100, bool startTx = false);
    bool reUseTX();
    int receive(uint8_t *bytes, uint8_t size);
    int receivePacket(uint8_t *bytes, uint8_t capacity);
    int receiveFrom(uint8_t *bytes, uint8_t capacity, uint8_t *pipe = nullptr);
    int read(void *bytes, uint8_t capacity) { return receiveFrom(static_cast<uint8_t *>(bytes), capacity); }
    bool isAckPayloadAvailable() { return !radio_.listening && available(); }
    int readByte();
    bool setAddressWidth(uint8_t width);
    bool setPayloadSize(uint8_t size);
    uint8_t getPayloadSize() const { return radio_.payload_size; }
    int getDynamicPayloadSize();
    bool setChannel(uint8_t channel);
    int getChannel();
    bool setDataRate(DataRate rate);
    int getDataRate();
    bool setPALevel(uint8_t level, bool lnaEnable = true);
    int getPALevel();
    bool setCRCLength(CrcLength length);
    int getCRCLength();
    bool powerUp();
    bool powerDown();
    bool isChipConnected();
    bool maskIRQ(bool txOk, bool txFail, bool rxReady);
    bool whatHappened(bool &txOk, bool &txFail, bool &rxReady);
    int getARC();
    int fifoStatus();
    bool flushTx();
    bool flushRx();
    bool testRPD();
    bool testCarrier() { return testRPD(); }
    bool rxFifoFull();
    int isFifo(bool tx);
    bool isFifo(bool tx, bool checkEmpty) { return isFifo(tx) == (checkEmpty ? 1 : 2); }
    bool setRadiation(uint8_t level, DataRate rate, bool lnaEnable = true);
    bool printDetails(Print &output = Serial);
    bool isPVariant();
    bool startConstCarrier(uint8_t level, uint8_t channel);
    bool stopConstCarrier();
private:
    uint8_t ce_, csn_;
    SPIClass &spi_;
    uint32_t spiHz_ = 4000000;
    crisp_nrf24 radio_ = {{this, transfer}, enable, waitUs, 0, 0, 0, 0, 0, {0}, {0}};
    uint8_t addressWidth_ = 5, readingMask_ = 0, config_ = 0x0e;
    uint8_t txAddress_[5] = {}, rx0Address_[5] = {};
    bool standby() const { return radio_.payload_size && !radio_.listening; }
    bool command(uint8_t op);
    bool writeRegister(uint8_t reg, uint8_t value);
    bool writeFrame(uint8_t op, const uint8_t *bytes, uint8_t size);
    bool readFrame(uint8_t op, uint8_t *bytes, uint8_t size);
    int readRegister(uint8_t reg);
    bool updateRegister(uint8_t reg, uint8_t mask, uint8_t bits);
    int status();
    int packetWidth(uint8_t pipe);
    bool applyConfig(uint8_t config);
    bool enableAckFeatures(bool dynamic, bool ackPayload);
    bool queuePacket(const void *bytes, uint8_t size, bool noAck);
    bool waitForTxSpace(uint32_t timeoutMs, bool retry);
    bool resumeTx();
    static int transfer(void *, const unsigned char *, unsigned char *, int);
    static int enable(void *, int);
    static void waitUs(void *, unsigned int);
};

} // namespace Crisp
#endif
