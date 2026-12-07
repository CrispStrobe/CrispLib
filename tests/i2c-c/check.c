/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <stddef.h>
#include <string.h>
#include <crisp/hd44780.h>

struct script {
    unsigned char octets[100];
    int wait[20];
    int writes, waits, fail_at, read_value, address;
};

static int put(void *context, int address, int octet)
{
    struct script *state = context;
    assert(address == state->address);
    assert(state->writes < (int)sizeof(state->octets));
    state->octets[state->writes++] = (unsigned char)octet;
    return state->writes == state->fail_at ? -3 : 0;
}

static int read_port(void *context, int address)
{
    struct script *state = context;
    assert(address == state->address);
    return state->read_value;
}

static int wait(void *context, int duration)
{
    struct script *state = context;
    assert(state->waits < 20);
    state->wait[state->waits++] = duration;
    return 0;
}

int main(void)
{
    static struct script state;
    static const struct crisp_i2c_byte_bus bus = {&state, put, read_port};
    static const struct crisp_hd44780 lcd = {&bus, 0x27, 1, wait};
    static const unsigned char init[] = {
        0x0a, 0x38, 0x3c, 0x38, 0x38, 0x3c, 0x38, 0x38, 0x3c, 0x38, 0x28, 0x2c, 0x28,
        0x28, 0x2c, 0x28, 0x88, 0x8c, 0x88,
        0x08, 0x0c, 0x08, 0x88, 0x8c, 0x88,
        0x08, 0x0c, 0x08, 0x18, 0x1c, 0x18,
        0x08, 0x0c, 0x08, 0x68, 0x6c, 0x68,
        0x08, 0x0c, 0x08, 0xc8, 0xcc, 0xc8
    };
    static const unsigned char seek_and_put[] = {
        0xc8, 0xcc, 0xc8, 0x28, 0x2c, 0x28, 0x49, 0x4d, 0x49, 0xf9, 0xfd, 0xf9
    };
    static const unsigned char row_ends[] = {
        0x98, 0x9c, 0x98, 0x38, 0x3c, 0x38, /* row 1, column 20 */
        0xd8, 0xdc, 0xd8, 0x38, 0x3c, 0x38, /* row 2, column 20 */
        0xa8, 0xac, 0xa8, 0x78, 0x7c, 0x78, /* row 3, column 20 */
        0xe8, 0xec, 0xe8, 0x78, 0x7c, 0x78  /* row 4, column 20 */
    };
    static const int delays[] = {40, 5, 1, 1, 1, 1, 1, 2, 1, 1};
    int i;

    memset(&state, 0, sizeof(state));
    state.address = 0x27;
    for (i = 0; i < 8; ++i) {
        assert(crisp_pcf8574_address(i, 0) == 0x20 + i);
        assert(crisp_pcf8574_address(i, 1) == 0x38 + i);
    }
    assert(crisp_pcf8574_address(-1, 1) == -1);
    assert(crisp_pcf8574_address(8, 0) == -1);
    assert(crisp_pcf8574_address(1, 2) == -1);
    assert(crisp_pcf8574_write(&bus, 0x28, 0) == -1);
    assert(crisp_pcf8574_write(&bus, 0x27, 256) == -1);
    assert(state.writes == 0);
    state.read_value = 0xfa;
    assert(crisp_pcf8574_read(&bus, 0x27) == 0xfa);
    state.read_value = -4;
    assert(crisp_pcf8574_read(&bus, 0x27) == -4);
    state.read_value = 256;
    assert(crisp_pcf8574_read(&bus, 0x27) == -1);

    assert(crisp_hd44780_init(&lcd) == 0);
    assert(state.writes == (int)sizeof(init));
    assert(memcmp(state.octets, init, sizeof(init)) == 0);
    assert(state.waits == (int)(sizeof(delays) / sizeof(*delays)));
    assert(memcmp(state.wait, delays, sizeof(delays)) == 0);
    assert(crisp_hd44780_seek(&lcd, 2, 0) == -1);
    assert(crisp_hd44780_seek(&lcd, 0, 16) == -1);
    assert(crisp_hd44780_put(&lcd, -1) == -1);
    assert(state.writes == (int)sizeof(init));
    assert(crisp_hd44780_seek(&lcd, 1, 2) == 0);
    assert(crisp_hd44780_put(&lcd, 'O') == 0);
    assert(memcmp(state.octets + sizeof(init), seek_and_put, sizeof(seek_and_put)) == 0);

    state.writes = state.waits = 0;
    assert(crisp_hd44780_seek_geometry(&lcd, CRISP_LCD_20X4, 4, 0) == -1);
    assert(crisp_hd44780_seek_geometry(&lcd, CRISP_LCD_20X4, 3, 20) == -1);
    assert(crisp_hd44780_seek_geometry(&lcd, (enum crisp_hd44780_geometry)9, 0, 0) == -1);
    assert(state.writes == 0 && state.waits == 0);
    for (i = 0; i < 4; ++i)
        assert(crisp_hd44780_seek_geometry(&lcd, CRISP_LCD_20X4, i, 19) == 0);
    assert(state.writes == (int)sizeof(row_ends));
    assert(memcmp(state.octets, row_ends, sizeof(row_ends)) == 0);

    state.writes = state.waits = 0;
    assert(crisp_hd44780_text(&lcd, "") == 0);
    assert(state.writes == 0 && state.waits == 0);
    assert(crisp_hd44780_text(&lcd, "OK") == 0);
    assert(state.writes == 12 && state.waits == 2);
    assert(memcmp(state.octets, seek_and_put + 6, 6) == 0);
    assert(state.octets[6] == 0x49 && state.octets[9] == 0xb9);
    assert(crisp_hd44780_text(&lcd, NULL) == -1);

    state.writes = state.waits = 0;
    state.fail_at = 1;
    assert(crisp_hd44780_text(&lcd, "OK") == -3);
    assert(state.writes == 1 && state.waits == 0);

    state.writes = state.waits = 0;
    state.fail_at = 2;
    assert(crisp_hd44780_clear(&lcd) == -3);
    assert(state.writes == 3 && state.octets[2] == 8);
    assert(state.waits == 0);
    return 0;
}
