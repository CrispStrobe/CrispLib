/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <limits.h>
#include <string.h>
#include "crisp/qmi8658c.h"
#include "crisp/seven_segment.h"

struct fake_imu {
    unsigned char reg[256];
    int elapsed, writes, reads, stuck_command, short_read;
};

static int exchange(void *context, int address, const unsigned char *tx, int n,
                    unsigned char *rx, int m)
{
    struct fake_imu *chip = context;
    int reg = tx[0], saved;
    assert(address == 0x6a && n >= 1 && reg + n - 1 + m <= 256);
    if (m) {
        ++chip->reads;
        if (reg == 0x33 && chip->short_read) return -9;
        memcpy(rx, chip->reg + reg, (size_t)m);
        if (reg == 0x2d && (chip->reg[0x2d] & 1)) chip->reg[0x2d] |= 2;
        if (reg + m == 0x41) chip->reg[0x2d] &= (unsigned char)~3;
    } else {
        ++chip->writes;
        assert(n == 2);
        chip->reg[reg] = tx[1];
        if (reg == 0x60) {
            assert(tx[1] == 0xb0);
            saved = chip->reg[0];
            memset(chip->reg, 0, sizeof chip->reg);
            chip->reg[0] = (unsigned char)saved;
            chip->reg[0x4d] = 0x80;
        } else if (reg == 0x0a && !chip->stuck_command) {
            if (tx[1]) chip->reg[0x2d] |= 0x80;
            else chip->reg[0x2d] &= 0x7f;
        }
    }
    return 0;
}

static int delay_ms(void *context, int ms)
{
    struct fake_imu *chip = context;
    chip->elapsed += ms;
    return 0;
}

static void test_imu(void)
{
    const unsigned char data[] = {0x80, 0x18, 0x00, 0x40, 0x00, 0xc0, 0x00, 0x80,
                                  0x80, 0x00, 0x80, 0xff, 0x00, 0x80};
    const struct crisp_qmi8658c_config config = {
        16, 1024, CRISP_QMI8658C_28_HZ, CRISP_QMI8658C_FILTER_OFF, CRISP_QMI8658C_FILTER_13_37_PERCENT
    };
    struct fake_imu chip;
    struct crisp_i2c_bus bus = {0, exchange, delay_ms};
    struct crisp_qmi8658c imu = {0, 0, 0, 0, 0};
    struct crisp_qmi8658c_sample sample;
    struct crisp_qmi8658c_raw raw;
    memset(&chip, 0, sizeof chip);
    bus.context = &chip;
    assert(crisp_qmi8658c_begin(&imu, &bus, 0x68, 0) < 0 && !chip.reads);
    assert(crisp_qmi8658c_begin(&imu, &bus, 0x6a, 0) < 0 && !chip.writes);
    chip.reg[0] = 5;
    chip.stuck_command = 1;
    assert(crisp_qmi8658c_begin(&imu, &bus, 0x6a, 0) < 0 && chip.elapsed == 45 && !imu.active);
    chip.stuck_command = 0;
    assert(crisp_qmi8658c_begin(&imu, &bus, 0x6a, 0) == 0);
    assert(chip.reg[2] == 0x40 && chip.reg[3] == 6 && chip.reg[4] == 0x46 && chip.reg[6] == 0x55);
    assert(chip.reg[8] == 0x83 && chip.reg[9] == 0x80 && chip.reg[0x0b] == 1);
    sample.temperature_c = 99;
    assert(crisp_qmi8658c_read(&imu, &sample) == 0 && sample.temperature_c == 99);
    chip.reg[0x2d] = 1;
    memcpy(chip.reg + 0x33, data, sizeof data);
    assert(crisp_qmi8658c_read(&imu, &sample) == 1 && sample.temperature_c == 24.5f);
    assert(sample.accel_g[0] == 1 && sample.accel_g[1] == -1 && sample.accel_g[2] == -2);
    assert(sample.gyro_dps[0] == 1 && sample.gyro_dps[1] == -1 && sample.gyro_dps[2] == -256);
    chip.reg[0x2d] = 1;
    chip.short_read = 1;
    raw.temperature = 99;
    assert(crisp_qmi8658c_read_raw(&imu, &raw) == -9 && raw.temperature == 99 && !(chip.reg[0x2d] & 3));
    chip.short_read = 0;
    chip.reg[0x2d] = 2;
    assert(crisp_qmi8658c_read_raw(&imu, &raw) == 1 && raw.accel[2] == (-32767 - 1));
    assert(crisp_qmi8658c_end(&imu) == 0 && !chip.reg[8] && !chip.reg[0x0b]);
    assert(crisp_qmi8658c_read_raw(&imu, &raw) < 0);
    assert(crisp_qmi8658c_begin(&imu, &bus, 0x6a, &config) == 0);
    assert(chip.reg[3] == 0x38 && chip.reg[4] == 0x68 && chip.reg[6] == 0x70);
}

static void test_display(void)
{
    unsigned char out[4], saved[4];
    assert(crisp_seven_segment_number(out, 4, -5, 2, 0) == 0);
    assert(out[0] == 0x40 && out[1] == 0xbf && out[2] == 0x3f && out[3] == 0x6d);
    assert(crisp_seven_segment_number(out, 4, 17, 0, 1) == 0);
    assert(out[0] == 0x3f && out[1] == 0x3f && out[2] == 6 && out[3] == 7);
    assert(crisp_seven_segment_number(out, 4, 9999, 3, 0) == 0 && out[0] == 0xef);
    memcpy(saved, out, sizeof saved);
    assert(crisp_seven_segment_number(out, 4, -1000, 0, 0) < 0);
    assert(crisp_seven_segment_number(out, 4, LONG_MIN, 0, 0) < 0);
    assert(crisp_seven_segment_number(out, 4, 1, 4, 0) < 0);
    assert(crisp_seven_segment_text(out, 4, "Ab?d") < 0);
    assert(crisp_seven_segment_text(out, 4, "A..") < 0);
    assert(memcmp(out, saved, sizeof saved) == 0);
    assert(crisp_seven_segment_text(out, 4, "Ab.C-") == 0);
    assert(out[0] == 0x77 && out[1] == 0xfc && out[2] == 0x39 && out[3] == 0x40);
    assert(crisp_seven_segment_number(out, 1, 0, 0, 0) == 0 && out[0] == 0x3f);
}

int main(void)
{
    test_imu();
    test_display();
    return 0;
}
