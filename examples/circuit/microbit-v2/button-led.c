/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_api.h>

int main(void)
{
    int state = 0;
    if (clgpioinputpullup(0) || clgpiooutput(16))
        return 1;
    for (;;) {
        int level = clgpioread(0);
        if (level < 0)
            break;
        state = clbuttondebounce(state, !level, 5);
        if (state < 0 || clgpiowrite(16, state & 1) || cldelayms(5))
            break;
    }
    clgpiowrite(16, 0);
    return 1;
}
