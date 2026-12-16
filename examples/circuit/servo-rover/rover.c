/* SPDX-License-Identifier: MIT */
/* Raspberry Pi Pico. Build with ACK C or the Pico SDK. */
#include <crisp/rp2040_servo.h>

#define LEFT_PIN 16
#define RIGHT_PIN 17
#define LEFT_NEUTRAL 1500
#define RIGHT_NEUTRAL 1500

static int drive(int left_us, int right_us, int frames)
{
    return crisp_rp2040_servo_pair_us(LEFT_PIN, RIGHT_PIN, left_us, right_us, frames);
}

int main(void)
{
    int side;
    int result = drive(LEFT_NEUTRAL, RIGHT_NEUTRAL, 25);
    for (side = 0; side < 4 && !result; ++side) {
        result = drive(LEFT_NEUTRAL + 200, RIGHT_NEUTRAL - 200, 50);
        if (!result) result = drive(LEFT_NEUTRAL, RIGHT_NEUTRAL, 10);
        if (!result) result = drive(LEFT_NEUTRAL + 150, RIGHT_NEUTRAL + 150, 25);
        if (!result) result = drive(LEFT_NEUTRAL, RIGHT_NEUTRAL, 10);
    }
    if (drive(LEFT_NEUTRAL, RIGHT_NEUTRAL, 25)) return 1;
    return result != 0;
}
