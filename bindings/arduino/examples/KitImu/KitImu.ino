#include <CrispLib.h>

Crisp::QMI8658C imu;
bool ready = false;

void setup() {
    Serial.begin(115200);
    ready = imu.begin();
    if (!ready) Serial.println(F("Check QMI8658C power, level shifting and I2C wiring"));
}

void loop() {
    if (!ready) return;
    crisp_qmi8658c_sample sample;
    const int status = imu.read(sample);
    if (status < 0) Serial.println(F("QMI8658C read failed"));
    if (status == 1) {
        Serial.print(F("accel g: "));
        for (auto axis : sample.accel_g) {
            Serial.print(axis, 3);
            Serial.print(' ');
        }
        Serial.print(F(" gyro deg/s: "));
        for (auto axis : sample.gyro_dps) {
            Serial.print(axis, 3);
            Serial.print(' ');
        }
        Serial.print(F(" die C: "));
        Serial.println(sample.temperature_c, 2);
    }
    delay(50);
}
