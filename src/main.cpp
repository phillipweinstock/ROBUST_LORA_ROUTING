#include <Arduino.h>
#include <WiFi.h>
#include <WiFiUdp.h>
#include <PubSubClient.h>
#include <RadioLib.h>
#include <SPI.h>
#include <esp_system.h>

// Debug macros
#define DEBUG_PRINT(...) if(serialDebugEnabled) Serial.print(__VA_ARGS__)
#define DEBUG_PRINTF(...) if(serialDebugEnabled) Serial.printf(__VA_ARGS__)
#define DEBUG_PRINTLN(...) if(serialDebugEnabled) Serial.println(__VA_ARGS__)

#define USE_ENTERPRISE_WIFI  // Comment out for standard WiFi

#ifdef USE_ENTERPRISE_WIFI
#include <esp_wpa2.h>
#endif


#include "secrets.h"

#ifndef WIFI_SSID
  #error "WIFI_SSID not defined - see secrets.h.example"
#endif
#ifndef WIFI_PASSWORD
  #error "WIFI_PASSWORD not defined - see secrets.h.example"
#endif
#ifdef USE_ENTERPRISE_WIFI
  #ifndef WIFI_IDENTITY
    #error "WIFI_IDENTITY not defined - see secrets.h.example"
  #endif
#endif

// LoRa pins (Heltec V3)
#define LoRa_nss 8
#define LoRa_dio1 14
#define LoRa_nrst 12
#define LoRa_busy 13

// Battery ADC (Heltec V3)
#define BATTERY_PIN 1
#define ADC_CTRL 37
#define ADC_READ_STABILIZE 10

Module* mod = new Module(LoRa_nss, LoRa_dio1, LoRa_nrst, LoRa_busy);
SX1262 radio(mod);


#ifdef USE_ENTERPRISE_WIFI
const char* ssid = WIFI_SSID;
const char* identity = WIFI_IDENTITY;
const char* password = WIFI_PASSWORD;
#else
const char* ssid = WIFI_SSID;
const char* password = WIFI_PASSWORD;
#endif

// MQTT
const char* mqtt_server = "broker.hivemq.com";
const int mqtt_port = 1883;

WiFiClient espClient;
PubSubClient client(espClient);

uint8_t my_addr;


char pendingCommand[256];
bool commandPending = false;

unsigned long lastHeartbeat = 0;

struct Packet {
    uint8_t src;
    uint8_t dest;
    uint8_t ttl;
    uint16_t packet_id;     // (src << 8) | seq
    uint32_t tx_timestamp;
    char payload[95];
};


bool transmitting = false;
float txRate = 0.0;
unsigned long lastTxTime = 0;
uint8_t seqNum = 0;

bool ignoreSelfOriginated = true;
bool serialDebugEnabled = true;

// Generate node ID (1-254) from MAC address
static uint8_t deriveNodeIdFromMac() {
    uint64_t mac = ESP.getEfuseMac();
    uint8_t bytes[6];
    for (int i = 0; i < 6; ++i) {
        bytes[i] = (mac >> (8 * i)) & 0xFF;
    }

    uint16_t hash = 5381; // DJB2 hash
    for (int i = 0; i < 6; ++i) {
        hash = ((hash << 5) + hash) ^ bytes[i];
    }

    uint8_t nodeId = (hash % 254) + 1; // Keep within 1-254 inclusive
    if (nodeId == 0) {
        nodeId = 1;
    }
    return nodeId;
}

// Last TX packet info
uint8_t lastTxSrc = 0;
uint8_t lastTxDest = 0;
uint8_t lastTxTtl = 0;
uint16_t lastTxId = 0;
uint32_t lastTxTimestamp = 0;
char lastTxPayload[100] = "";

volatile bool receivedFlag = false;
volatile bool transmittedFlag = false;
volatile uint16_t lastRxIrqStatus = 0;
volatile uint16_t lastTxIrqStatus = 0;

// LoRa config tracking
float currentFreq = 433.0;
int currentSF = 7;
float currentBW = 125.0;
int currentCR = 5;
int currentPower = 20;
int currentPreamble = 8;
int currentSyncWord = 0x12;

// ISRs - swapped due to RadioLib ESP32 bug
#if defined(ESP32)
ICACHE_RAM_ATTR
#endif
void setReceivedFlag(void) { transmittedFlag = true; }

#if defined(ESP32)
ICACHE_RAM_ATTR
#endif
void setTransmittedFlag(void) { receivedFlag = true; }

uint8_t txDest = 1;
uint8_t initialTTL = 3;
char txPayload[100] = "test data";

WiFiUDP ntpUDP;
const char* ntpServer = "pool.ntp.org";
const long gmtOffset_sec = 0;
const int daylightOffset_sec = 0;
unsigned long lastNTPUpdate = 0;
const unsigned long ntpUpdateInterval = 3600000;
unsigned long currentTime = 0;

unsigned long getNTPTime() {
    static bool ntpInProgress = false;
    
    if (ntpInProgress || millis() - lastNTPUpdate < ntpUpdateInterval) {
        return currentTime + (millis() - lastNTPUpdate) / 1000;
    }
    
    ntpInProgress = true;
    ntpUDP.begin(123);
    byte packetBuffer[48] = {0};
    packetBuffer[0] = 0b11100011;
    
    ntpUDP.beginPacket(ntpServer, 123);
    ntpUDP.write(packetBuffer, 48);
    ntpUDP.endPacket();
    
    delay(100); // Reduced delay
    
    if (ntpUDP.parsePacket()) {
        ntpUDP.read(packetBuffer, 48);
        unsigned long highWord = word(packetBuffer[40], packetBuffer[41]);
        unsigned long lowWord = word(packetBuffer[42], packetBuffer[43]);
        unsigned long secsSince1900 = highWord << 16 | lowWord;
        currentTime = secsSince1900 - 2208988800UL + gmtOffset_sec;
        lastNTPUpdate = millis();
    }
    
    ntpInProgress = false;
    return currentTime + (millis() - lastNTPUpdate) / 1000;
}

float getBatteryVoltage() {
    pinMode(ADC_CTRL, OUTPUT);
    digitalWrite(ADC_CTRL, LOW);
    delay(ADC_READ_STABILIZE);
    int analogValue = analogRead(BATTERY_PIN);
    digitalWrite(ADC_CTRL, HIGH);
    return 0.00403532794741887 * analogValue;
}

void mqttCallback(char* topic, byte* payload, unsigned int length) {
   
    if (strstr(topic, "control") != NULL && length < sizeof(pendingCommand)) {
        memcpy(pendingCommand, payload, length);
        pendingCommand[length] = '\0';
        commandPending = true;
    }
}

void reconnectMQTT();

void setup() {
    Serial.begin(921600);

    analogReadResolution(12);
    pinMode(BATTERY_PIN, INPUT);
    pinMode(ADC_CTRL, OUTPUT);
    digitalWrite(ADC_CTRL, HIGH);

    SPI.begin(9, 11, 10, 8);
    SPI.setFrequency(1000000);

    DEBUG_PRINT(F("[SX1262] Initializing ... "));
    int state = radio.begin(433.0);
    if (state == RADIOLIB_ERR_NONE) {
        DEBUG_PRINTLN(F("success!"));
    } else {
        DEBUG_PRINT(F("failed, code "));
        DEBUG_PRINTLN(state);
        DEBUG_PRINTLN("Check LoRa module connections and power");
        DEBUG_PRINTLN("Trying to reset radio...");
        radio.reset();
        delay(100);
    state = radio.begin(433.0);
        if (state == RADIOLIB_ERR_NONE) {
            DEBUG_PRINTLN("Reset successful!");
        } else {
            Serial.println("Reset failed, halting");
            while (true);
        }
    }

    DEBUG_PRINTLN("Setting LoRa parameters...");
    int sf_state = radio.setSpreadingFactor(7);
    DEBUG_PRINTF("SF7: %s\n", sf_state == RADIOLIB_ERR_NONE ? "OK" : "FAILED");
    
    int bw_state = radio.setBandwidth(125.0);
    DEBUG_PRINTF("BW 125kHz: %s\n", bw_state == RADIOLIB_ERR_NONE ? "OK" : "FAILED");
    
    int cr_state = radio.setCodingRate(5);
    DEBUG_PRINTF("CR 4/5: %s\n", cr_state == RADIOLIB_ERR_NONE ? "OK" : "FAILED");
    
    int pa_state = radio.setPaConfig(0x04, 0x00, 0x07, 0x01);
    DEBUG_PRINTF("PA Config: %s\n", pa_state == RADIOLIB_ERR_NONE ? "OK" : "FAILED");
    
    int pwr_state = radio.setOutputPower(22);
    DEBUG_PRINTF("Power 22dBm: %s\n", pwr_state == RADIOLIB_ERR_NONE ? "OK" : "FAILED");
    
    int pre_state = radio.setPreambleLength(8);
    DEBUG_PRINTF("Preamble 8: %s\n", pre_state == RADIOLIB_ERR_NONE ? "OK" : "FAILED");
    
    int sync_state = radio.setSyncWord(0x12);
    DEBUG_PRINTF("Sync word 0x12: %s\n", sync_state == RADIOLIB_ERR_NONE ? "OK" : "FAILED");

    DEBUG_PRINTLN("LoRa parameters set to defaults");

    pinMode(LoRa_dio1, INPUT);
    DEBUG_PRINTF("DIO1 pin (%d) configured\n", LoRa_dio1);
    
    radio.setPacketReceivedAction(setReceivedFlag);
    radio.setPacketSentAction(setTransmittedFlag);


    DEBUG_PRINTLN("Testing radio...");
    uint8_t test_data[4] = {0x01, 0x02, 0x03, 0x04};
    lastTxSrc = my_addr;
    lastTxDest = 255;
    lastTxTtl = 1;
    lastTxId = 8888;
    strcpy(lastTxPayload, "INIT");
    
    int test_state = radio.startTransmit(test_data, 4);
    if (test_state == RADIOLIB_ERR_NONE) {
        DEBUG_PRINTLN("Radio test: STARTED");
        unsigned long startTime = millis();
        while (!transmittedFlag && (millis() - startTime) < 1000) {
            delay(1);
        }
        if (transmittedFlag) {
            DEBUG_PRINTLN("Radio test: COMPLETED");
            transmittedFlag = false;
        } else {
            DEBUG_PRINTLN("Radio test: TIMEOUT");
        }
    } else {
        DEBUG_PRINTF("Radio test: FAILED (code %d)\n", test_state);
    }
    
    int rxInitResult = radio.startReceive();
    if (rxInitResult == RADIOLIB_ERR_NONE) {
        DEBUG_PRINTLN("Radio successfully started in receive mode");
    } else {
        DEBUG_PRINTF("Failed to start initial receive mode, error: %d\n", rxInitResult);
    }

    DEBUG_PRINTLN("LoRa initialized successfully");

#ifdef USE_ENTERPRISE_WIFI
    DEBUG_PRINTLN();
    DEBUG_PRINT("Connecting to ");
    DEBUG_PRINTLN(ssid);

    WiFi.disconnect(true);
    WiFi.mode(WIFI_STA);

    esp_wifi_sta_wpa2_ent_set_identity((uint8_t *)identity, strlen(identity));
    esp_wifi_sta_wpa2_ent_set_username((uint8_t *)identity, strlen(identity));
    esp_wifi_sta_wpa2_ent_set_password((uint8_t *)password, strlen(password));
    esp_wifi_sta_wpa2_ent_enable();

    WiFi.begin(ssid);

    int attempt = 0;
    while (WiFi.status() != WL_CONNECTED && attempt < 20) {
        delay(500);
        DEBUG_PRINT(".");
        attempt++;
    }

    if (WiFi.status() == WL_CONNECTED) {
        DEBUG_PRINTLN("");
        Serial.println("WiFi connected");
        DEBUG_PRINTLN("IP: ");
        DEBUG_PRINTLN(WiFi.localIP());
        
        my_addr = deriveNodeIdFromMac();
        DEBUG_PRINTF("Node ID: %d\n", my_addr);
        
        getNTPTime();
    } else {
        DEBUG_PRINTLN("");
        Serial.println("WiFi connection failed");
    }
#else
    WiFi.begin(ssid, password);
    DEBUG_PRINT("Connecting to WiFi");
    while (WiFi.status() != WL_CONNECTED) {
        delay(500);
        DEBUG_PRINT(".");
    }
    Serial.println("\nWiFi connected");
    
    my_addr = deriveNodeIdFromMac();
    DEBUG_PRINTF("Node ID: %d\n", my_addr);
    
    getNTPTime();
#endif


    static bool randomSeeded = false;
    if (!randomSeeded) {
        randomSeed(micros());
        randomSeeded = true;
    }

    client.setServer(mqtt_server, mqtt_port);
    client.setCallback(mqttCallback);
    reconnectMQTT();
}

void loop() {
    if (!client.connected()) {
        reconnectMQTT();
    }
    client.loop();
    yield();

    if (commandPending) {
        commandPending = false;
        if (strncmp(pendingCommand, "set_addr=", 9) == 0) {
            int new_addr = atoi(pendingCommand + 9);
            if (new_addr != my_addr && new_addr > 0 && new_addr <= 255) {
                char oldTopic[64];
                sprintf(oldTopic, "robust_lora/control/node/%d", my_addr);
                client.unsubscribe(oldTopic);
                my_addr = new_addr;
                char newTopic[64];
                sprintf(newTopic, "robust_lora/control/node/%d", my_addr);
                client.subscribe(newTopic);
                DEBUG_PRINTF("Updated my_addr to %d and resubscribed\n", my_addr);
            }
        } else if (strncmp(pendingCommand, "set_freq=", 9) == 0) {
            float freq = atof(pendingCommand + 9);
            radio.setFrequency(freq);
            currentFreq = freq;
            DEBUG_PRINTF("Set LoRa frequency to %.1f MHz\n", freq);
        } else if (strncmp(pendingCommand, "set_sf=", 7) == 0) {
            int sf = atoi(pendingCommand + 7);
            radio.setSpreadingFactor(sf);
            currentSF = sf;
            DEBUG_PRINTF("Set LoRa spreading factor to %d\n", sf);
        } else if (strncmp(pendingCommand, "set_bw=", 7) == 0) {
            float bw = atof(pendingCommand + 7);
            radio.setBandwidth(bw);
            currentBW = bw;
            DEBUG_PRINTF("Set LoRa bandwidth to %.0f Hz\n", bw);
        } else if (strncmp(pendingCommand, "set_cr=", 7) == 0) {
            int cr = atoi(pendingCommand + 7);
            radio.setCodingRate(cr);
            currentCR = cr;
            DEBUG_PRINTF("Set LoRa coding rate to %d\n", cr);
        } else if (strncmp(pendingCommand, "set_txpower=", 12) == 0) {
            int power = atoi(pendingCommand + 12);
            radio.setOutputPower(power);
            currentPower = power;
            DEBUG_PRINTF("Set LoRa TX power to %d dBm\n", power);
        } else if (strcmp(pendingCommand, "start_tx") == 0) {
            if (txRate > 0) {
                transmitting = true;
                DEBUG_PRINTLN("Started transmission");
            } else {
                DEBUG_PRINTLN("Cannot start transmission: TX rate is 0. Set a non-zero rate first with set_tx_rate command.");
            }
        } else if (strcmp(pendingCommand, "stop_tx") == 0) {
            transmitting = false;
            DEBUG_PRINTLN("Stopped transmission");
        } else if (strncmp(pendingCommand, "set_tx_rate=", 12) == 0) {
            float newRate = atof(pendingCommand + 12);
            txRate = newRate;
            if (newRate == 0) {
                transmitting = false;
                DEBUG_PRINTF("Set TX rate to %.2f packets/second (transmission stopped)\n", txRate);
            } else {
                DEBUG_PRINTF("Set TX rate to %.2f packets/second\n", txRate);
            }
        } else if (strncmp(pendingCommand, "set_dest=", 9) == 0) {
            txDest = atoi(pendingCommand + 9);
            DEBUG_PRINTF("Set TX destination to %d\n", txDest);
        } else if (strncmp(pendingCommand, "set_payload=", 12) == 0) {
            size_t payloadLen = strlen(pendingCommand + 12);
            if (payloadLen < sizeof(txPayload)) {
                strcpy(txPayload, pendingCommand + 12);
                DEBUG_PRINTF("Set TX payload to %s\n", txPayload);
            }
        } else if (strncmp(pendingCommand, "set_preamble=", 13) == 0) {
            int preamble = atoi(pendingCommand + 13);
            radio.setPreambleLength(preamble);
            currentPreamble = preamble;
            DEBUG_PRINTF("Set LoRa preamble length to %d\n", preamble);
        } else if (strncmp(pendingCommand, "set_syncword=", 13) == 0) {
            int syncword = atoi(pendingCommand + 13);
            radio.setSyncWord(syncword);
            currentSyncWord = syncword;
            DEBUG_PRINTF("Set LoRa sync word to 0x%X\n", syncword);
        } else if (strncmp(pendingCommand, "set_ttl=", 8) == 0) {
            int ttl = atoi(pendingCommand + 8);
            if (ttl > 0 && ttl <= 255) {
                initialTTL = ttl;
                DEBUG_PRINTF("Set initial TTL to %d\n", initialTTL);
            } else {
                DEBUG_PRINTLN("Invalid TTL value (must be 1-255)");
            }
        } else if (strcmp(pendingCommand, "test_radio") == 0) {
            DEBUG_PRINTLN("Testing LoRa radio...");
            
            // Store test packet info for interrupt handling
            lastTxSrc = my_addr;
            lastTxDest = 255; // Broadcast for test
            lastTxTtl = 1;
            lastTxId = 9999;
            strcpy(lastTxPayload, "TEST");
            
            int state = radio.startTransmit("TEST", 4);
            if (state == RADIOLIB_ERR_NONE) {
                DEBUG_PRINTLN("Radio test transmission started");
            } else {
                DEBUG_PRINTF("Radio test start failed, code: %d\n", state);
                // If test failed to start, go back to receive mode
                radio.startReceive();
            }
            DEBUG_PRINTF("Node Status - ID: %d, Transmitting: %s, TX Rate: %.2f, Destination: %d, Initial TTL: %d\n", 
                         my_addr, transmitting ? "YES" : "NO", txRate, txDest, initialTTL);
        } else if (strcmp(pendingCommand, "check_config") == 0) {
            DEBUG_PRINTLN("=== Current LoRa Configuration ===");
            DEBUG_PRINTF("Frequency: %.1f MHz\n", currentFreq);
            DEBUG_PRINTF("Spreading Factor: %d\n", currentSF);
            DEBUG_PRINTF("Bandwidth: %.1f kHz\n", currentBW);
            DEBUG_PRINTF("Coding Rate: 4/%d\n", currentCR);
            DEBUG_PRINTF("Output Power: %d dBm\n", currentPower);
            DEBUG_PRINTF("Preamble Length: %d\n", currentPreamble);
            DEBUG_PRINTF("Sync Word: 0x%02X\n", currentSyncWord);
            Serial.printf("Node ID: %d\n", my_addr);
            DEBUG_PRINTF("Radio IRQ Status: 0x%04X\n", radio.getIrqStatus());
            DEBUG_PRINTLN("==================================");
        } else if (strcmp(pendingCommand, "default") == 0) {
            DEBUG_PRINTLN("=== Resetting to Default LoRa Parameters ===");
            
            // Set all parameters to defaults
            radio.setFrequency(433.0);
            currentFreq = 433.0;
            DEBUG_PRINTLN("Frequency: 433.0 MHz");
            
            radio.setSpreadingFactor(7);
            currentSF = 7;
            DEBUG_PRINTLN("Spreading Factor: 7");
            
            radio.setBandwidth(125.0);
            currentBW = 125.0;
            DEBUG_PRINTLN("Bandwidth: 125.0 kHz");
            
            radio.setCodingRate(5);
            currentCR = 5;
            DEBUG_PRINTLN("Coding Rate: 4/5");
            
            radio.setOutputPower(20);
            currentPower = 20;
            DEBUG_PRINTLN("Output Power: 20 dBm");
            
            radio.setPreambleLength(8);
            currentPreamble = 8;
            DEBUG_PRINTLN("Preamble Length: 8");
            
            radio.setSyncWord(0x12);
            currentSyncWord = 0x12;
            DEBUG_PRINTLN("Sync Word: 0x12");
            
            DEBUG_PRINTLN("=== All parameters reset to defaults ===");
        } else if (strcmp(pendingCommand, "ignore_self_on") == 0) {
            ignoreSelfOriginated = true;
            DEBUG_PRINTLN("Self-originated filtering ENABLED");
        } else if (strcmp(pendingCommand, "ignore_self_off") == 0) {
            ignoreSelfOriginated = false;
            DEBUG_PRINTLN("Self-originated filtering DISABLED");
        } else if (strcmp(pendingCommand, "ignore_self_status") == 0) {
            DEBUG_PRINTF("Self-originated packet filtering: %s\n", ignoreSelfOriginated ? "ENABLED" : "DISABLED");
        } else if (strcmp(pendingCommand, "debug_on") == 0) {
            serialDebugEnabled = true;
            DEBUG_PRINTLN("Serial debug output ENABLED");
        } else if (strcmp(pendingCommand, "debug_off") == 0) {
            DEBUG_PRINTLN("Debug output DISABLED");
            serialDebugEnabled = false;
        } else if (strcmp(pendingCommand, "debug_status") == 0) {
            DEBUG_PRINTF("Serial debug output: %s\n", serialDebugEnabled ? "ENABLED" : "DISABLED");
        } else if (strcmp(pendingCommand, "get_status") == 0) {
            float batteryVoltage = getBatteryVoltage();
            
            char topic[64];
            sprintf(topic, "robust_lora/data/node/%d/status", my_addr);
            
            char message[400];
            sprintf(message, "id=%d,transmitting=%s,tx_rate=%.2f,dest=%d,ttl=%d,freq=%.1f,sf=%d,bw=%.1f,cr=%d,power=%d,battery=%.2fV,uptime=%lu,rssi_last=%.1f,snr_last=%.1f", 
                   my_addr,
                   transmitting ? "YES" : "NO",
                   txRate,
                   txDest,
                   initialTTL,
                   currentFreq,
                   currentSF,
                   currentBW,
                   currentCR,
                   currentPower,
                   batteryVoltage,
                   millis() / 1000,  // uptime in seconds
                   radio.getRSSI(),
                   radio.getSNR());
            
            client.publish(topic, message, 1);  // QoS 1
            DEBUG_PRINTLN("Status published to MQTT");
            DEBUG_PRINTF("Battery: %.2fV, Uptime: %lus\n", batteryVoltage, millis() / 1000);
        }
        
        yield();
    }

    if (transmitting && millis() - lastTxTime >= 1000 / txRate) {
        lastTxTime = millis();
        Packet pkt;
        pkt.src = my_addr;
        pkt.dest = txDest;
        pkt.ttl = initialTTL;
        pkt.packet_id = (my_addr << 8) | seqNum;
        seqNum++;
        pkt.tx_timestamp = millis();
        strcpy(pkt.payload, txPayload);

        lastTxSrc = pkt.src;
        lastTxDest = pkt.dest;
        lastTxTtl = pkt.ttl;
        lastTxId = pkt.packet_id;
        lastTxTimestamp = pkt.tx_timestamp;
        strcpy(lastTxPayload, pkt.payload);

        int txState = radio.startTransmit((uint8_t*)&pkt, sizeof(Packet));
        
        if (txState == RADIOLIB_ERR_NONE) {
            DEBUG_PRINTF("Started transmission: SRC=%d, DEST=%d, TTL=%d, ID=%d, SEQ=%d, TX_TIME=%lu\n", 
                         pkt.src, pkt.dest, pkt.ttl, pkt.packet_id, seqNum-1, pkt.tx_timestamp);
        } else {
            DEBUG_PRINTF("Transmission start failed, code: %d\n", txState);
            // If transmission failed to start, go back to receive mode
            radio.startReceive();
        }
    }

    if (transmittedFlag) {
        transmittedFlag = false;
        lastTxIrqStatus = radio.getIrqStatus();
        DEBUG_PRINTF("TX complete, IRQ: 0x%04X\n", lastTxIrqStatus);
        
        // Detailed flag analysis
        DEBUG_PRINT("IRQ Flags: ");
        if (lastTxIrqStatus & 0x0001) DEBUG_PRINT("TX_DONE ");
        if (lastTxIrqStatus & 0x0002) DEBUG_PRINT("RX_DONE ");
        if (lastTxIrqStatus & 0x0004) DEBUG_PRINT("PREAMBLE_DETECTED ");
        if (lastTxIrqStatus & 0x0008) DEBUG_PRINT("SYNC_WORD_VALID ");
        if (lastTxIrqStatus & 0x0010) DEBUG_PRINT("HEADER_VALID ");
        if (lastTxIrqStatus & 0x0020) DEBUG_PRINT("HEADER_ERR ");
        if (lastTxIrqStatus & 0x0040) DEBUG_PRINT("CRC_ERR ");
        if (lastTxIrqStatus & 0x0080) DEBUG_PRINT("CAD_DONE ");
        if (lastTxIrqStatus & 0x0100) DEBUG_PRINT("CAD_DETECTED ");
        if (lastTxIrqStatus & 0x0200) DEBUG_PRINT("TIMEOUT ");
        DEBUG_PRINTLN();
        
        // Check for TX completion flags
        if (lastTxIrqStatus & RADIOLIB_SX126X_IRQ_TX_DONE) {
            DEBUG_PRINTLN("*** TX_DONE flag detected ***");
        }
        if (lastTxIrqStatus & RADIOLIB_SX126X_IRQ_RX_DONE) {
            DEBUG_PRINTLN("*** RX_DONE flag detected - THIS SHOULD NOT HAPPEN IN TX ISR! ***");
        }
        
        // Check transmission status
        int txStatus = radio.getIrqStatus();
        if (txStatus & RADIOLIB_SX126X_IRQ_TX_DONE) {
            DEBUG_PRINTLN("TX success");
            
            if (my_addr != 0) {
                char topic[64];
                sprintf(topic, "robust_lora/data/node/%d/sent", my_addr);
                char message[300];
                unsigned long timestamp = millis();
                sprintf(message, "time=%lu,src=%d,dest=%d,ttl=%d,id=%d,tx_time=%lu,payload=%s", 
                       timestamp, lastTxSrc, lastTxDest, lastTxTtl, lastTxId, lastTxTimestamp, lastTxPayload);
                client.publish(topic, message, 1);
            }
        } else {
            DEBUG_PRINTF("TX failed, IRQ: %d\n", lastTxIrqStatus);
        }
        
        int rxResult = radio.startReceive();
        if (rxResult == RADIOLIB_ERR_NONE) {
            DEBUG_PRINTLN("RX mode resumed");
        } else {
            DEBUG_PRINTF("RX mode failed: %d\n", rxResult);
        }
        
        radio.setPacketReceivedAction(setReceivedFlag);
        radio.setPacketSentAction(setTransmittedFlag);
    }

    if (receivedFlag) {
        receivedFlag = false;
        DEBUG_PRINTLN("RX triggered");
        
        size_t packetLength = radio.getPacketLength();
        DEBUG_PRINTF("Packet length: %d\n", packetLength);
        
        if (packetLength > 0 && packetLength <= 255) {
            uint8_t buf[255];
            
            int len = radio.readData(buf, packetLength);
            
            if (len == RADIOLIB_ERR_NONE) {
                DEBUG_PRINT("Data: ");
                for (int i = 0; i < min((int)packetLength, 10); i++) {
                    DEBUG_PRINTF("%02X ", buf[i]);
                }
                DEBUG_PRINTLN();
                

                if (packetLength == sizeof(Packet)) {
                    Packet pkt;
                    memcpy(&pkt, buf, sizeof(Packet));
                    
                    pkt.payload[sizeof(pkt.payload) - 1] = '\0';
                    int payloadLen = strlen(pkt.payload);
                    if (payloadLen < sizeof(pkt.payload) - 1) {
                        memset(pkt.payload + payloadLen + 1, 0, sizeof(pkt.payload) - payloadLen - 1);
                    }
                    
                    DEBUG_PRINTF("RX: SRC=%d DEST=%d TTL=%d ID=%d\n", 
                                 pkt.src, pkt.dest, pkt.ttl, pkt.packet_id);
                    
                    if (pkt.ttl > initialTTL) {
                        DEBUG_PRINTF("REJECTED: TTL=%d > max=%d\n", pkt.ttl, initialTTL);
                        radio.startReceive();
                    } else {
                    float rssi = radio.getRSSI();
                    float snr = radio.getSNR();
                    DEBUG_PRINTF("RSSI=%.1f SNR=%.1f\n", rssi, snr);
                    
                    if (pkt.src != my_addr && my_addr != 0) {
                        char topic[64];
                        sprintf(topic, "robust_lora/data/node/%d/packet", my_addr);
                        char message[350];
                        unsigned long timestamp = millis();
                        unsigned long latency = timestamp - pkt.tx_timestamp;
                        sprintf(message, "time=%lu,src=%d,dest=%d,ttl=%d,id=%d,tx_time=%lu,latency=%lu,payload=%s,rssi=%.1f,snr=%.1f", 
                               timestamp, pkt.src, pkt.dest, pkt.ttl, pkt.packet_id, pkt.tx_timestamp, latency, pkt.payload, rssi, snr);
                        client.publish(topic, message, 1);
                        DEBUG_PRINTF("Published (latency: %lu ms)\n", latency);
                    }
                    
                    bool shouldForward = (pkt.dest != my_addr && pkt.ttl > 0);
                    
                    if (shouldForward && ignoreSelfOriginated && pkt.src == my_addr) {
                        DEBUG_PRINTLN("Skipping self-originated");
                        shouldForward = false;
                    }
                    
                    if (pkt.dest == my_addr) {
                        DEBUG_PRINTF("Reached destination (Node %d)\n", my_addr);
                        radio.startReceive();
                    }
                    else if (pkt.dest != my_addr && pkt.ttl == 0) {
                        DEBUG_PRINTF("TTL expired at Node %d\n", my_addr);
                        
                        if (my_addr != 0) {
                            char topic[64];
                            sprintf(topic, "robust_lora/data/node/%d/drop", my_addr);
                            char message[300];
                            unsigned long timestamp = millis();
                            unsigned long latency = timestamp - pkt.tx_timestamp;
                            sprintf(message, "time=%lu,reason=ttl_expired,src=%d,dest=%d,ttl=%d,id=%d,tx_time=%lu,latency=%lu,rssi=%.1f,snr=%.1f", 
                                   timestamp, pkt.src, pkt.dest, pkt.ttl, pkt.packet_id, pkt.tx_timestamp, latency, rssi, snr);
                            client.publish(topic, message, 1);
                        }
                        radio.startReceive();
                    }
                    else if (shouldForward) {
                        pkt.ttl--;
                        DEBUG_PRINTF("Forwarding: TTL=%d\n", pkt.ttl);
                        
                        lastTxSrc = pkt.src;
                        lastTxDest = pkt.dest;
                        lastTxTtl = pkt.ttl;
                        lastTxId = pkt.packet_id;
                        lastTxTimestamp = pkt.tx_timestamp;
                        strcpy(lastTxPayload, pkt.payload);
                        
                        int fwdState = radio.startTransmit((uint8_t*)&pkt, sizeof(Packet));
                        if (fwdState == RADIOLIB_ERR_NONE) {
                            DEBUG_PRINTLN("Forward started");
                        } else {
                            DEBUG_PRINTF("Forward failed: %d\n", fwdState);
                            radio.startReceive();
                        }
                    } else {
                        radio.startReceive();
                    }
                    } 
                } else {
                    DEBUG_PRINTF("Invalid size: %d\n", packetLength);
                    radio.startReceive();
                }
            } else {
                DEBUG_PRINTF("readData error: %d\n", len);
                radio.startReceive();
            }
        } else {
            DEBUG_PRINTF("Invalid length: %d\n", packetLength);
            radio.startReceive();
        }
    }


    static unsigned long lastHeartbeat = 0;
    if (millis() - lastHeartbeat > 10000) {
        lastHeartbeat = millis();
        DEBUG_PRINTF("Heartbeat: Node %d (RX:%s TX:%s)\n", 
                     my_addr, receivedFlag ? "SET" : "clr", transmittedFlag ? "SET" : "clr");
    }

    yield();
    delay(10);
}


void reconnectMQTT() {
    while (!client.connected()) {
        DEBUG_PRINT("MQTT connecting...");
        char clientId[20];
        sprintf(clientId, "LoRaClient_%d", my_addr);
        if (client.connect(clientId)) {
            DEBUG_PRINTLN("OK");
            char controlTopic[64];
            sprintf(controlTopic, "robust_lora/control/node/%d", my_addr);
            client.subscribe(controlTopic);
            client.subscribe("robust_lora/control/node/0");
        } else {
            DEBUG_PRINTF("failed rc=%d, retry in 5s\n", client.state());
            delay(5000);
        }
    }

    if (millis() - lastHeartbeat > 30000) {
        lastHeartbeat = millis();
        DEBUG_PRINTF("Heartbeat: rate=%.2f IRQ=%d\n", txRate, radio.getIrqStatus());
        radio.startReceive();
    }
}
