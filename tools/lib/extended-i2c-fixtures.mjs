// SPDX-License-Identifier: MIT
export const extendedI2cDevices = {
    ds1307: {},
    mcp23017: {},
    ds1621: {temperature: -10.5},
    adxl345: {ax: 0.25, ay: -0.5, az: 1},
    sht3x: {temperature: -10.5, humidity: 50}
};

export const extendedI2cTargets = {
    'microbit-v2': {kind: 'microbit_breakout'},
    pico: {kind: 'pi_pico'},
    pico2: {kind: 'pi_pico', params: {variant: 'pico2'}},
    stm32f030: {kind: 'stm32f030'},
    stm32g030: {kind: 'mcu', params: {device: 'stm32g030', pins: ['vcc', 'gnd', 'pa0', 'pa1', 'vcc2']}}
};

export function extendedI2cFixture(platform, device, held) {
    const stm32 = platform.startsWith('stm32');
    const microbit = platform === 'microbit-v2';
    const controller = microbit ? 'mcu' : stm32 ? 'stm32' : 'pico';
    const [scl, sda] = microbit ? ['p0', 'p1'] : stm32 ? ['pa0', 'pa1'] : ['gp5', 'gp4'];
    const levelShift = device === 'ds1307';
    const bench = {vcc: levelShift ? 5 : 3.3, parts: [], wires: []};
    const part = (id, kind, x, y, params = {}) => bench.parts.push({id, kind, x, y, params: structuredClone(params)});
    const pin = endpoint => {
        const [part, terminal] = endpoint.split('.');
        return {part, terminal};
    };
    const wire = (a, b) => bench.wires.push({id: a + '-' + b, from: pin(a), to: pin(b)});
    part('VCC', 'vcc', 310, 80);
    part('GND', 'gnd', 310, 350);
    const {kind, params} = extendedI2cTargets[platform];
    part(controller, kind, 130, 205, params);
    part(device, device, 465, 205, extendedI2cDevices[device]);
    const vcc = 'VCC.vcc';
    const ground = 'GND.gnd';
    let logicSupply = vcc;
    if (levelShift) {
        part('supply3v3', 'battery', 130, 80, {volts: 3.3});
        part('level', 'level_shifter4', 310, 205);
        logicSupply = 'supply3v3.pos';
        wire('supply3v3.neg', ground);
        wire(logicSupply, 'level.lv');
        wire(vcc, 'level.hv');
        wire(ground, 'level.gnd');
    }
    if (microbit) {
        wire(logicSupply, controller + '.3v_l');
        wire(ground, controller + '.gnd_l');
    } else if (stm32) {
        wire(logicSupply, controller + '.vdd');
        wire(logicSupply, controller + '.vdda');
        wire(ground, controller + '.vss');
    } else {
        wire(logicSupply, controller + '.3v3');
        wire(ground, controller + '.gnd_1');
    }
    wire(vcc, device + '.vcc');
    wire(ground, device + '.gnd');
    for (const [signal, gpio, channel] of [['scl', scl, 1], ['sda', sda, 2]]) {
        const pin = controller + '.' + gpio;
        const target = device + '.' + signal;
        const pull = 'pull-' + signal;
        part(pull, 'resistor', 410, 110 + channel * 35, {ohms: 4700});
        wire(vcc, pull + '.a');
        wire(pull + '.b', target);
        if (levelShift) {
            wire(pin, 'level.lv' + channel);
            wire('level.hv' + channel, target);
        } else wire(pin, target);
    }
    if (device === 'mcp23017' || device === 'ds1621')
        for (const addr of ['a0', 'a1', 'a2']) wire(ground, device + '.' + addr);
    if (device === 'adxl345') {
        wire(vcc, device + '.cs');
        wire(ground, device + '.sdo');
    }
    if (device === 'sht3x') {
        wire(vcc, device + '.nreset');
        wire(ground, device + '.addr');
    }
    if (device === 'mcp23017') {
        part('load', 'resistor', 600, 170, {ohms: 1000000});
        part('limit', 'resistor', 600, 225, {ohms: 1000});
        part('led', 'led', 670, 225, {color: 'green'});
        wire(vcc, device + '.reset');
        wire(device + '.gpa1', 'load.a');
        wire('load.b', ground);
        wire(device + '.gpa0', 'limit.a');
        wire('limit.b', 'led.anode');
        wire('led.cathode', ground);
    }
    if (held) {
        part('hold', 'switch', 190, 325);
        wire(controller + '.' + held.toLowerCase(), 'hold.a');
        wire('hold.b', ground);
    }
    return bench;
}
