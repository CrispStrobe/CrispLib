// SPDX-License-Identifier: MIT
#include "CrispLib.h"

namespace {
enum : uint8_t {
    Config = 0, AutoAck = 1, RxEnable = 2, AddressWidth = 3, Retries = 4,
    Channel = 5, RfSetup = 6, Status = 7, ObserveTx = 8, Rpd = 9,
    RxAddress = 0x0a, TxAddress = 0x10, RxWidth = 0x11, FifoStatus = 0x17,
    DynamicPipes = 0x1c, Feature = 0x1d,
    ReadWidth = 0x60, ReadPayload = 0x61, WritePayload = 0xa0, WriteAck = 0xa8, WriteNoAck = 0xb0,
    FlushTx = 0xe1, FlushRx = 0xe2, ReuseTx = 0xe3, Nop = 0xff,
    RxDr = 0x40, TxDs = 0x20, MaxRt = 0x10,
    EnDpl = 4, EnAckPayload = 2, EnDynAck = 1, Power = 2, PrimRx = 1
};

void addressBytes(uint64_t address, uint8_t *bytes) {
    for (uint8_t index = 0; index < 5; ++index) {
        bytes[index] = address & 255;
        address >>= 8;
    }
}
}

namespace Crisp {

bool RF24::begin() {
    const uint8_t address[5] = {0xe7, 0xe7, 0xe7, 0xe7, 0xe7};
    return begin(76, address, 32) && writeRegister(AutoAck, 0x3f) && setRetries(5, 15);
}

bool RF24::command(uint8_t op) { return transfer(this, &op, nullptr, 1) == 0; }

bool RF24::writeFrame(uint8_t op, const uint8_t *bytes, uint8_t size) {
    uint8_t frame[33];
    frame[0] = op;
    memcpy(frame + 1, bytes, size);
    return transfer(this, frame, nullptr, size + 1) == 0;
}

bool RF24::readFrame(uint8_t op, uint8_t *bytes, uint8_t size) {
    uint8_t frame[33], response[33];
    frame[0] = op;
    memset(frame + 1, Nop, size);
    if (transfer(this, frame, response, size + 1)) return false;
    memcpy(bytes, response + 1, size);
    return true;
}

bool RF24::writeRegister(uint8_t reg, uint8_t value) { return writeFrame(0x20 | reg, &value, 1); }

int RF24::readRegister(uint8_t reg) {
    uint8_t value;
    return radio_.payload_size && readFrame(reg, &value, 1) ? value : -2;
}

bool RF24::updateRegister(uint8_t reg, uint8_t mask, uint8_t bits) {
    const int value = readRegister(reg);
    return value >= 0 && writeRegister(reg, (value & ~mask) | bits);
}

int RF24::status() {
    const uint8_t op = Nop;
    uint8_t value;
    return radio_.payload_size && transfer(this, &op, &value, 1) == 0 ? value : -2;
}

bool RF24::applyConfig(uint8_t config) {
    if (!radio_.payload_size || !writeRegister(Config, config)) return false;
    config_ = config;
    return true;
}

bool RF24::setAutoAck(bool enabled, uint8_t retries, uint16_t retryDelayUs) {
    if (retryDelayUs > 4000) return false;
    return crisp_nrf24_set_auto_ack(&radio_, enabled, retries, retryDelayUs) == 0;
}

bool RF24::setPipeAutoAck(uint8_t pipe, bool enabled) {
    if (!standby() || pipe > 5 || (!enabled && pipe == 0 && radio_.dynamic_payloads)) return false;
    const uint8_t mask = 1 << pipe;
    return updateRegister(AutoAck, mask, enabled ? mask : 0);
}

bool RF24::setAutoAckAll(bool enabled) {
    return standby() && (enabled || !radio_.dynamic_payloads) &&
        writeRegister(AutoAck, enabled ? 0x3f : 0);
}

bool RF24::setRetries(uint8_t delay, uint8_t count) {
    return standby() && delay <= 15 && count <= 15 && writeRegister(Retries, (delay << 4) | count);
}

bool RF24::enableAckFeatures(bool dynamic, bool ackPayload) {
    if (!standby()) return false;
    const int ack = readRegister(AutoAck);
    if (ack < 0 || (dynamic && !(ack & 1))) return false;
    const uint8_t mask = EnDpl | EnAckPayload;
    const uint8_t feature = dynamic ? EnDpl | (ackPayload ? EnAckPayload : 0) : 0;
    const uint8_t pipes = dynamic ? 0x3f : 0;
    if (!updateRegister(Feature, mask, feature) || !writeRegister(DynamicPipes, pipes)) return false;
    const int actualFeature = readRegister(Feature);
    if (actualFeature < 0 || (actualFeature & mask) != feature ||
        readRegister(DynamicPipes) != pipes || !flushTx() || !flushRx()) return false;
    radio_.dynamic_payloads = dynamic;
    return true;
}

bool RF24::setDynamicPayloads(bool enabled) {
    const int feature = readRegister(Feature);
    return feature >= 0 && enableAckFeatures(enabled, feature & EnAckPayload);
}

bool RF24::setDynamicAck(bool enabled) {
    const uint8_t bit = enabled ? EnDynAck : 0;
    if (!standby() || !updateRegister(Feature, EnDynAck, bit)) return false;
    const int feature = readRegister(Feature);
    return feature >= 0 && (feature & EnDynAck) == bit;
}

bool RF24::setAckPayloads(bool enabled) {
    return enableAckFeatures(enabled || radio_.dynamic_payloads, enabled);
}

bool RF24::writeAckPayload(uint8_t pipe, const uint8_t *bytes, uint8_t size) {
    const int feature = readRegister(Feature), ack = readRegister(AutoAck), fifo = fifoStatus();
    return pipe <= 5 && bytes && size >= 1 && size <= 32 && feature >= 0 && ack >= 0 && fifo >= 0 &&
        (feature & EnAckPayload) && (ack & (1 << pipe)) && !(fifo & 0x20) &&
        writeFrame(WriteAck | pipe, bytes, size);
}

bool RF24::openWritingPipe(const uint8_t *address) {
    if (!standby() || !address || !writeFrame(0x20 | TxAddress, address, addressWidth_) ||
        !writeFrame(0x20 | RxAddress, address, addressWidth_)) return false;
    memcpy(txAddress_, address, addressWidth_);
    return true;
}

bool RF24::openWritingPipe(uint64_t address) {
    uint8_t bytes[5];
    addressBytes(address, bytes);
    return openWritingPipe(bytes);
}

bool RF24::openReadingPipe(uint8_t pipe, const uint8_t *address) {
    if (!standby() || pipe > 5 || !address) return false;
    if (pipe == 0) {
        memcpy(rx0Address_, address, addressWidth_);
    } else if (!writeFrame(0x20 | (RxAddress + pipe), address, pipe == 1 ? addressWidth_ : 1)) {
        return false;
    }
    if (!writeRegister(RxWidth + pipe, radio_.payload_size)) return false;
    readingMask_ |= 1 << pipe;
    return true;
}

bool RF24::openReadingPipe(uint8_t pipe, uint64_t address) {
    uint8_t bytes[5];
    addressBytes(address, bytes);
    return openReadingPipe(pipe, bytes);
}

bool RF24::closeReadingPipe(uint8_t pipe) {
    if (!standby() || pipe > 5) return false;
    readingMask_ &= ~(1 << pipe);
    return true;
}

bool RF24::toggleAllPipes(bool enabled) {
    if (!standby()) return false;
    readingMask_ = enabled ? 0x3f : 0;
    return true;
}

bool RF24::listen(bool enabled) {
    if (!radio_.payload_size || !(config_ & Power)) return false;
    enable(this, 0);
    const int feature = readRegister(Feature);
    if (feature < 0 || (!enabled && radio_.listening && (feature & EnAckPayload) && !flushTx())) return false;
    const uint8_t *address = enabled ? rx0Address_ : txAddress_;
    const uint8_t pipes = enabled ? readingMask_ : readingMask_ | 1;
    if (!writeFrame(0x20 | RxAddress, address, addressWidth_) || !writeRegister(RxEnable, pipes) ||
        !applyConfig((config_ & ~PrimRx) | (enabled ? PrimRx : 0))) return false;
    radio_.listening = enabled;
    if (enabled) enable(this, 1);
    waitUs(this, 150);
    return true;
}

bool RF24::send(const uint8_t *bytes, uint8_t size) {
    return (config_ & Power) && crisp_nrf24_send(&radio_, bytes, size) == 0;
}

bool RF24::sendNoAck(const uint8_t *bytes, uint8_t size) {
    return (config_ & Power) && crisp_nrf24_send_no_ack(&radio_, bytes, size) == 0;
}

bool RF24::write(const void *bytes, uint8_t size, bool noAck) {
    if (!bytes || size < 1 || size > 32 || !radio_.payload_size) return false;
    const auto *payload = static_cast<const uint8_t *>(bytes);
    uint8_t padded[32] = {};
    if (!radio_.dynamic_payloads && size < radio_.payload_size) {
        memcpy(padded, bytes, size);
        payload = padded;
        size = radio_.payload_size;
    }
    return noAck ? sendNoAck(payload, size) : send(payload, size);
}

bool RF24::available(uint8_t *pipe) {
    if (!pipe) {
        const int fifo = fifoStatus();
        return fifo >= 0 && !(fifo & 1);
    }
    const int flags = status();
    if (flags < 0 || ((flags >> 1) & 7) > 5) return false;
    *pipe = (flags >> 1) & 7;
    return true;
}

int RF24::packetWidth(uint8_t pipe) {
    const int dynamic = readRegister(DynamicPipes);
    const int feature = readRegister(Feature);
    const int ack = readRegister(AutoAck);
    if (dynamic < 0 || feature < 0 || ack < 0) return -2;
    const bool variable = (feature & EnDpl) && (dynamic & ack & (1 << pipe));
    const int width = readRegister(variable ? ReadWidth : RxWidth + pipe);
    if (width < 0 || (width >= 1 && width <= 32)) return width;
    return flushRx() ? -6 : -2;
}

int RF24::receiveFrom(uint8_t *bytes, uint8_t capacity, uint8_t *pipe) {
    if (!bytes || !capacity || !radio_.payload_size) return -1;
    const int flags = status();
    if (flags < 0) return flags;
    const uint8_t incoming = (flags >> 1) & 7;
    if (incoming > 5) return 0;
    const int width = packetWidth(incoming);
    if (width < 0) return width;
    if (width > capacity) return -5;
    if (!readFrame(ReadPayload, bytes, width) || !writeRegister(Status, RxDr)) return -2;
    if (pipe) *pipe = incoming;
    return width;
}

int RF24::receive(uint8_t *bytes, uint8_t size) {
    if (!radio_.listening || radio_.dynamic_payloads || size != radio_.payload_size) return -1;
    const int result = receiveFrom(bytes, size);
    return result > 0 ? 1 : result;
}

int RF24::receivePacket(uint8_t *bytes, uint8_t capacity) { return receiveFrom(bytes, capacity); }

int RF24::readByte() {
    uint8_t value;
    return receive(&value, 1) == 1 ? value : -1;
}

bool RF24::setAddressWidth(uint8_t width) {
    if (!standby() || width < 3 || width > 5 || !writeRegister(AddressWidth, width - 2)) return false;
    addressWidth_ = width;
    return true;
}

bool RF24::setPayloadSize(uint8_t size) {
    if (!standby() || size < 1 || size > 32) return false;
    for (uint8_t pipe = 0; pipe < 6; ++pipe) {
        if (!writeRegister(RxWidth + pipe, size)) return false;
    }
    radio_.payload_size = size;
    return true;
}

int RF24::getDynamicPayloadSize() {
    uint8_t pipe;
    return available(&pipe) ? packetWidth(pipe) : 0;
}

bool RF24::setChannel(uint8_t channel) { return standby() && channel <= 125 && writeRegister(Channel, channel); }

int RF24::getChannel() { return readRegister(Channel); }

bool RF24::setDataRate(DataRate rate) {
    if (!standby() || rate > Rate250Kbps) return false;
    const uint8_t value = rate == Rate250Kbps ? 0x20 : rate == Rate2Mbps ? 8 : 0;
    return updateRegister(RfSetup, 0x28, value) && getDataRate() == rate;
}

int RF24::getDataRate() {
    const int value = readRegister(RfSetup);
    if (value < 0 || (value & 0x28) == 0x28) return -2;
    return value & 0x20 ? Rate250Kbps : value & 8 ? Rate2Mbps : Rate1Mbps;
}

bool RF24::setPALevel(uint8_t level, bool lnaEnable) {
    return standby() && level <= 3 && updateRegister(RfSetup, 7, (level << 1) | lnaEnable);
}

int RF24::getPALevel() {
    const int value = readRegister(RfSetup);
    return value < 0 ? value : (value >> 1) & 3;
}

bool RF24::setCRCLength(CrcLength length) {
    if (!standby() || length > Crc16 || (length == CrcOff && readRegister(AutoAck) != 0)) return false;
    const uint8_t value = length == Crc16 ? 12 : length == Crc8 ? 8 : 0;
    return applyConfig((config_ & ~12) | value);
}

int RF24::getCRCLength() {
    return config_ & 8 ? (config_ & 4 ? Crc16 : Crc8) : CrcOff;
}

bool RF24::powerUp() {
    if (!radio_.payload_size) return false;
    if (config_ & Power) return true;
    if (!applyConfig(config_ | Power)) return false;
    waitUs(this, 5000);
    return true;
}

bool RF24::powerDown() {
    if (radio_.listening && !listen(false)) return false;
    enable(this, 0);
    return applyConfig(config_ & ~Power);
}

bool RF24::isChipConnected() {
    const int width = readRegister(AddressWidth);
    return 1 <= width && width <= 3;
}

bool RF24::maskIRQ(bool txOk, bool txFail, bool rxReady) {
    const uint8_t mask = (txOk ? TxDs : 0) | (txFail ? MaxRt : 0) | (rxReady ? RxDr : 0);
    return applyConfig((config_ & ~0x70) | mask);
}

bool RF24::whatHappened(bool &txOk, bool &txFail, bool &rxReady) {
    const int flags = status();
    if (flags < 0 || !writeRegister(Status, TxDs | MaxRt | RxDr)) return false;
    txOk = flags & TxDs;
    txFail = flags & MaxRt;
    rxReady = flags & RxDr;
    return true;
}

int RF24::getARC() {
    const int value = readRegister(ObserveTx);
    return value < 0 ? value : value & 15;
}

int RF24::fifoStatus() { return readRegister(FifoStatus); }

bool RF24::flushTx() { return radio_.payload_size && command(FlushTx); }

bool RF24::flushRx() { return radio_.payload_size && command(FlushRx) && writeRegister(Status, RxDr); }

bool RF24::testRPD() { return readRegister(Rpd) == 1; }

bool RF24::rxFifoFull() {
    const int fifo = fifoStatus();
    return fifo >= 0 && (fifo & 2);
}

int RF24::isFifo(bool tx) {
    const int fifo = fifoStatus();
    return fifo < 0 ? fifo : (fifo >> (tx ? 4 : 0)) & 3;
}

bool RF24::setRadiation(uint8_t level, DataRate rate, bool lnaEnable) {
    return setDataRate(rate) && setPALevel(level, lnaEnable);
}

bool RF24::printDetails(Print &output) {
    const uint8_t registers[] = {Config, AutoAck, RxEnable, AddressWidth, Retries, Channel,
        RfSetup, Status, ObserveTx, FifoStatus, DynamicPipes, Feature};
    for (const uint8_t reg : registers) {
        const int value = readRegister(reg);
        if (value < 0) return false;
        output.print(reg, HEX);
        output.print(' ');
        output.println(value, HEX);
    }
    return true;
}

bool RF24::queuePacket(const void *bytes, uint8_t size, bool noAck) {
    if (!standby() || !(config_ & Power) || !bytes || size < 1 || size > 32) return false;
    if (noAck) {
        const int feature = readRegister(Feature);
        if (feature < 0 || !(feature & EnDynAck)) return false;
    }
    const int fifo = fifoStatus();
    if (fifo < 0 || (fifo & 0x20)) return false;
    const auto *payload = static_cast<const uint8_t *>(bytes);
    uint8_t padded[32] = {};
    if (!radio_.dynamic_payloads) {
        if (size > radio_.payload_size) return false;
        if (size < radio_.payload_size) {
            memcpy(padded, bytes, size);
            payload = padded;
            size = radio_.payload_size;
        }
    }
    return writeFrame(noAck ? WriteNoAck : WritePayload, payload, size);
}

bool RF24::startWrite(const void *bytes, uint8_t size, bool noAck) {
    if (!standby()) return false;
    enable(this, 0);
    if (!writeRegister(Status, TxDs | MaxRt) || !queuePacket(bytes, size, noAck)) return false;
    enable(this, 1);
    waitUs(this, 15);
    enable(this, 0);
    return true;
}

bool RF24::startFastWrite(const void *bytes, uint8_t size, bool noAck, bool startTx) {
    if (!queuePacket(bytes, size, noAck)) return false;
    if (startTx) enable(this, 1);
    return true;
}

bool RF24::reUseTX() {
    const int fifo = fifoStatus();
    if (!standby() || !(config_ & Power) || fifo < 0 || (fifo & 0x10)) return false;
    enable(this, 0);
    if (!writeRegister(Status, MaxRt) || !command(ReuseTx)) return false;
    enable(this, 1);
    return true;
}

bool RF24::resumeTx() {
    enable(this, 0);
    if (!writeRegister(Status, MaxRt)) return false;
    enable(this, 1);
    return true;
}

bool RF24::waitForTxSpace(uint32_t timeoutMs, bool retry) {
    const uint32_t started = millis();
    do {
        const int flags = status(), fifo = fifoStatus();
        if (flags < 0 || fifo < 0) return false;
        if ((flags & MaxRt) && (!retry || !resumeTx())) return false;
        if (!(fifo & 0x20)) return true;
    } while (uint32_t(millis() - started) < timeoutMs);
    return false;
}

bool RF24::writeFast(const void *bytes, uint8_t size, bool noAck) {
    return standby() && waitForTxSpace(100, false) && startFastWrite(bytes, size, noAck);
}

bool RF24::writeBlocking(const void *bytes, uint8_t size, uint32_t timeoutMs) {
    return standby() && waitForTxSpace(timeoutMs, true) && startFastWrite(bytes, size);
}

bool RF24::txStandBy(uint32_t timeoutMs, bool startTx) {
    if (!standby() || !(config_ & Power)) return false;
    if (startTx) enable(this, 1);
    const uint32_t started = millis();
    do {
        const int flags = status(), fifo = fifoStatus();
        if (flags < 0 || fifo < 0) break;
        if (fifo & 0x10) {
            enable(this, 0);
            return true;
        }
        if ((flags & MaxRt) && !resumeTx()) break;
    } while (uint32_t(millis() - started) < timeoutMs);
    enable(this, 0);
    flushTx();
    writeRegister(Status, MaxRt);
    return false;
}

bool RF24::isPVariant() {
    if (!standby()) return false;
    const int prior = getDataRate();
    if (prior < 0) return false;
    const bool plus = setDataRate(Rate250Kbps);
    return setDataRate(static_cast<DataRate>(prior)) && plus;
}

bool RF24::startConstCarrier(uint8_t level, uint8_t channel) {
    if (!standby() || level > 3 || channel > 125) return false;
    enable(this, 0);
    if (!powerUp() || !setChannel(channel) || !flushTx() ||
        !updateRegister(RfSetup, 0x96, 0x90 | (level << 1))) return false;
    enable(this, 1);
    return true;
}

bool RF24::stopConstCarrier() {
    return powerDown() && updateRegister(RfSetup, 0x90, 0);
}

} // namespace Crisp
