/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_api.h>

int main(void)
{
    int motor = clmotorbegin(8, 12, 16);
    if (motor < 0)
        return 1;
    if (cldelayms(30) || clmotorforward(motor) || cldelayms(120) ||
        clmotorcoast(motor) || cldelayms(50) || clmotorreverse(motor) ||
        cldelayms(130) || clmotorbrake(motor) || cldelayms(70)) {
        clmotorcoast(motor);
        return 1;
    }
    return clmotorcoast(motor);
}
