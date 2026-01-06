# Robust LoRa Routing

Research project investigating the Chirp Spread Spectrum (CSS) Capture Effect as a potential routing primitive for LoRa mesh networks.

## Research Focus

LoRa modulation uses CSS, which exhibits a Capture Effect where stronger signals can be successfully decoded even in the presence of weaker interfering signals. This project explores whether this physical-layer phenomenon can be exploited for collision-tolerant routing in dense mesh networks.

## Overview

The system implements a TTL-based packet forwarding network using Heltec WiFi LoRa 32 V2 boards with SX1262 radios. Nodes communicate via LoRa and report telemetry over MQTT for data collection and analysis of RSSI, SNR, and packet reception under various collision scenarios.

## Hardware

- Heltec WiFi LoRa 32 V2 (ESP32-S3 + SX1262)
- 433 MHz ISM band
- SF7, BW 125 kHz, CR 4/5

## Project Structure

```
src/main.cpp          - ESP32 node firmware
lora_collector.py     - MQTT data collection and node control
analyze_experiment.py - Experiment data analysis
experiments/          - Collected experiment datasets
```

## Setup

### Firmware

1. Install [PlatformIO](https://platformio.org/)
2. Copy `src/secrets.h.example` to `src/secrets.h` and add WiFi/MQTT credentials
3. Build and upload:
   ```
   pio run -e heltec_wifi_lora_32 -t upload
   ```

### Data Collection

1. Install Python dependencies:
   ```
   pip install -r requirements.txt
   ```

2. Run the collector:
   ```
   python lora_collector.py
   ```

3. Basic commands:
   ```
   set_experiment <name>   # Create new experiment
   start_collection        # Begin recording
   start_tx 0              # Start all nodes transmitting
   set_rate 0 1.0          # Set packet rate (pps)
   stop_tx 0               # Stop transmission
   stop_collection         # Stop and save data
   ```
NOTE: you may wish to set the MQTT broker to something in your region.
NOTE : There is currently a clow skewing issue, follow this repo for updates.
Please message or open a issue for questions.
### Analysis

```
python analyze_experiment.py experiments/<name>/ --latest
```

## Data Format

Experiment data is saved as CSV files:
- `*_packets.csv` - All packet events with RSSI, SNR, timestamps
- `*_traceroutes.csv` - Reconstructed packet routes
- `*_log.txt` - Full session log

## Author

Phillip Weinstock  
Swinburne University of Technology

## License

This project is part of academic research. Please cite appropriately if using this work.
