const crc = crispLib.crc16;
console.log(crc([]), crc([49,50,51,52,53,54,55,56,57]), crc([0,128,255]));
console.log(crc([128,255], crc([0])), crispLib.crc16Byte(65535, 49));
for (const invoke of [
    () => crc([], 65536), () => crc([-1]), () => crc([1.5]), () => crc([true])
]) {
    try { invoke(); } catch (error) { if (error instanceof RangeError) continue; throw error; }
    throw new Error("Invalid CRC input accepted");
}
