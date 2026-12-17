/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include <crisp/ssd1306_canvas.h>

struct mock {
    unsigned char frame[CRISP_SSD1306_FRAME_BYTES];
    int page, writes, frames, fail_page, fail_init;
    int column, page_start, saw_dc_dc;
};

static int exchange(void *context, int address, const unsigned char *data,
    int count, unsigned char *rx, int rx_count)
{
    struct mock *device = context;
    assert(address == 60 && !rx && !rx_count);
    ++device->writes;
    if (device->fail_init)
        return -9;
    if (data[0] == 0x40) {
        assert(count == 129 && device->page >= 0 && device->page < 8);
        if (device->page == device->fail_page)
            return -9;
        memcpy(device->frame + device->page * 128, data + 1, 128);
        assert(device->column == device->page_start);
        ++device->frames;
    } else {
        assert(data[0] == 0 && count == 2);
        if (data[1] >= 0xb0 && data[1] <= 0xb7)
            device->page = data[1] - 0xb0;
        if (data[1] <= 0x0f)
            device->column = (device->column & 0xf0) | data[1];
        else if (data[1] <= 0x1f)
            device->column = (device->column & 0x0f) | (data[1] - 0x10) * 16;
        if (data[1] == 0xad)
            device->saw_dc_dc = 1;
    }
    return 0;
}

int main(void)
{
    struct crisp_ssd1306_canvas canvas = {0, 0, {0}, 0};
    struct mock device = {{0}, -1, 0, 0, -1, 0, 0, 0, 0};
    struct crisp_i2c_bus bus = {0, exchange, 0};
    unsigned char expected[CRISP_SSD1306_FRAME_BYTES] = {0};

    bus.context = &device;
    assert(crisp_ssd1306_canvas_show(&canvas) == -1);
    assert(crisp_ssd1306_canvas_begin(&canvas, &bus, 0x3e) == -1);
    assert(device.writes == 0);
    device.fail_init = 1;
    assert(crisp_ssd1306_canvas_begin(&canvas, &bus, 60) == -9);
    assert(crisp_ssd1306_canvas_fill(&canvas, 1) == -1);
    device.fail_init = 0;
    assert(crisp_ssd1306_canvas_begin(&canvas, &bus, 60) == 0);
    assert(device.frames == 0 && memcmp(canvas.frame, expected, sizeof expected) == 0);
    device.writes = 0;

    assert(crisp_ssd1306_canvas_fill(&canvas, 2) == -1);
    assert(crisp_ssd1306_canvas_fill(&canvas, 1) == 0);
    memset(expected, 255, sizeof expected);
    assert(memcmp(canvas.frame, expected, sizeof expected) == 0);
    assert(crisp_ssd1306_canvas_text(&canvas, 126, 61, "XAB", 3, 0) == 0);
    expected[1022] = 0x9f;
    expected[1023] = 0x1f;
    assert(memcmp(canvas.frame, expected, sizeof expected) == 0);
    assert(crisp_ssd1306_canvas_fill(&canvas, 0) == 0);
    memset(expected, 0, sizeof expected);

    /* A straddles the page boundary at y=8. Bits are listed in GDDRAM order. */
    assert(crisp_ssd1306_canvas_text(&canvas, 4, 5, "A", 1, 1) == 0);
    expected[4] = 0x80; expected[5] = 0xc0; expected[6] = 0x60;
    expected[7] = 0x60; expected[8] = 0xc0; expected[9] = 0x80;
    expected[132] = 0x0f; expected[133] = 0x0f; expected[134] = 0x02;
    expected[135] = 0x02; expected[136] = 0x0f; expected[137] = 0x0f;
    assert(crisp_ssd1306_canvas_text(&canvas, -1, 0, "X", 1, 1) == -1);
    assert(crisp_ssd1306_canvas_text(&canvas, 0, 64, "X", 1, 1) == -1);
    assert(memcmp(canvas.frame, expected, sizeof expected) == 0);
    assert(device.writes == 0);

    device.fail_page = 3;
    assert(crisp_ssd1306_canvas_show(&canvas) == -9 && device.frames == 3);
    device.fail_page = -1;
    assert(crisp_ssd1306_canvas_show(&canvas) == 0 && device.frames == 11);
    assert(memcmp(device.frame, expected, sizeof expected) == 0);

    device.writes = 0;
    assert(crisp_sh1106_canvas_begin(&canvas, &bus, 60, 5) == -1);
    assert(crisp_sh1106_canvas_begin(&canvas, &bus, 60, -1) == -1);
    assert(device.writes == 0);
    assert(crisp_sh1106_canvas_begin(&canvas, &bus, 60, 2) == 0);
    assert(device.saw_dc_dc);
    device.page_start = 2;
    assert(crisp_ssd1306_canvas_text(&canvas, 4, 5, "A", 1, 1) == 0);
    assert(crisp_ssd1306_canvas_show(&canvas) == 0);
    assert(memcmp(device.frame, expected, sizeof expected) == 0);
    assert(crisp_sh1106_canvas_begin(&canvas, &bus, 60, 4) == 0);
    assert(crisp_ssd1306_canvas_pixel(&canvas, 127, 63, 1) == 0);
    assert(crisp_ssd1306_canvas_pixel(&canvas, 127, 62, 1) == 0);
    assert(crisp_ssd1306_canvas_pixel(&canvas, 127, 63, 0) == 0);
    assert(crisp_ssd1306_canvas_pixel(&canvas, 128, 63, 1) == -1);
    assert(crisp_ssd1306_canvas_pixel(&canvas, 127, 64, 1) == -1);
    assert(canvas.frame[1023] == 0x40 && canvas.frame[1022] == 0);
    device.page_start = 4;
    assert(crisp_ssd1306_canvas_show(&canvas) == 0);
    return 0;
}
