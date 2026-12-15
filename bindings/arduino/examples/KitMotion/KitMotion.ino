#include <CrispLib.h>

Crisp::HC_SR04 distance(2, 3);
Crisp::Stepper28BYJ48 motor(4, 5, 6, 7);
Crisp::ShiftRegister595 lights(8, 9, 10);
Crisp::Max7219Matrix matrix(11, 13, 12);
Crisp::DHT11 climate(A0);

void setup() {
    Serial.begin(9600);
    distance.begin();
    motor.begin();
    lights.begin();
    matrix.begin();
    climate.begin();
    motor.setSpeed(250);
    motor.moveTo(512);
}

void loop() {
    // Keep calling run while the motor moves. These sensor reads can block.
    if (motor.moving()) {
        motor.run();
        return;
    }
    motor.release();
    int mm = distance.distanceMm();
    bool nearby = mm >= 0 && mm < 250;
    lights.writePin(0, nearby);
    matrix.pixel(0, 0, nearby);
    float temperature, humidity;
    if (climate.read(temperature, humidity)) {
        Serial.print(temperature);
        Serial.print(F(" C, "));
        Serial.print(humidity);
        Serial.println(F("% RH"));
    }
    delay(2000);
}
