# LoRa Mesh Routing Research Project

## Project Overview
This is a **PlatformIO-based ESP32 project** for researching robust LoRa mesh routing using Heltec WiFi LoRa 32 V3 boards with SX1262 radios. The system implements a TTL-based packet forwarding network with MQTT-based remote control and data collection for network analysis.

**Research Goal**: Determine whether the **Capture Effect** can be used as a routing primitive in LoRa mesh networks. The Capture Effect allows stronger signals to be decoded even when weaker signals are present, potentially enabling collision-based routing strategies.

## Architecture

### Dual-Component System
1. **Embedded Nodes** (`src/main.cpp`): ESP32 firmware running on Heltec LoRa boards
   - LoRa packet transmission/reception using RadioLib
   - WiFi connectivity (supports both WPA2-Enterprise/eduroam and standard WiFi)
   - MQTT client for remote control and telemetry publishing
   - Interrupt-driven radio I/O with deferred command processing

2. **Collection Server** (`lora_collector.py`): Python MQTT client for network monitoring
   - Subscribes to telemetry topics to collect packet traces
   - Provides interactive CLI for sending control commands to nodes
   - Generates CSV datasets for analysis (`*_lora_packets.csv`, `*_lora_traceroutes.csv`)
   - Supports multiple experiments with separate data files

### Key Data Flow
```
Node A (LoRa TX) → Node B (LoRa RX) → MQTT Publish → Collector (CSV)
                     ↓ (if TTL>0 && dest≠self)
                   Forward (TTL--)
```

## Critical Implementation Details

### RadioLib ISR Bug Workaround
**IMPORTANT**: The TX/RX interrupt handlers are **intentionally swapped** in `main.cpp` (lines 98-111):
```cpp
// SWAPPED due to RadioLib bug on ESP32
void setReceivedFlag(void) {
    transmittedFlag = true;  // TX flag set in "RX" ISR
}
void setTransmittedFlag(void) {
    receivedFlag = true;     // RX flag set in "TX" ISR
}
```
Do NOT "fix" this - it's a known RadioLib/ESP32 issue. The ISRs trigger with inverted semantics.

### Packet Structure
Fixed-size binary struct (defined in `main.cpp` lines 59-66):
```cpp
struct Packet {
    uint8_t src;          // Source node ID
    uint8_t dest;         // Destination node ID
    uint8_t ttl;          // Time-to-live (decremented on forward)
    uint16_t packet_id;   // Semi-unique ID: (src_id << 8) | seq_num
    uint32_t tx_timestamp; // Millis when created at source (for latency analysis)
    char payload[95];     // Null-terminated string payload
};
```

**Packet ID Design**: Upper 8 bits contain source node ID, lower 8 bits contain per-node sequence number. This makes packet IDs semi-unique across the network over short periods, enabling route reconstruction through MQTT logs without interfering with physical-layer routing.

**TX Timestamp**: Records `millis()` when packet is created at the source node. Preserved through all forwarding hops to enable:
- End-to-end latency measurements
- Collision window analysis (compare tx_timestamp across packets)
- Propagation delay studies

### Node Addressing
- Node IDs are **auto-generated** from MAC address hash (lines 335-339)
- ID `0` is **reserved for broadcast** - all nodes subscribe to `robust_lora/control/node/0`
- Valid range: 1-255

### LoRa Configuration Defaults
All nodes start with these parameters (set in `setup()` lines 197-215):
- Frequency: **433.0 MHz** (ISM band for EU/Asia hardware variant)
- Spreading Factor: **SF7** (fastest data rate)
- Bandwidth: **125 kHz**
- Coding Rate: **4/5**
- TX Power: **20 dBm** (max for SX1262)
- Preamble: **8 symbols**
- Sync Word: **0x12** (default private network)

### MQTT Topic Structure
```
robust_lora/data/node/<id>/packet  ← Published when node receives packet
robust_lora/data/node/<id>/sent    ← Published after successful TX
robust_lora/data/node/<id>/drop    ← Published when packet dropped (TTL=0)
robust_lora/control/node/<id>      ← Subscribe for node-specific commands
robust_lora/control/node/0         ← Broadcast control channel
```

Payload format (comma-separated key=value):
```
# Sent event (source node):
time=<rx_millis>,src=<id>,dest=<id>,ttl=<n>,id=<packet_id>,tx_time=<tx_millis>,payload=<text>

# Received event (intermediate/destination node):
time=<rx_millis>,src=<id>,dest=<id>,ttl=<n>,id=<packet_id>,tx_time=<tx_millis>,latency=<ms>,payload=<text>,rssi=<dBm>,snr=<dB>

# Drop event (TTL expired):
time=<rx_millis>,reason=ttl_expired,src=<id>,dest=<id>,ttl=0,id=<packet_id>,tx_time=<tx_millis>,latency=<ms>,rssi=<dBm>,snr=<dB>
```

**Key Fields**:
- `time`: Receiver's `millis()` when event occurred (NTP timestamp for analysis)
- `tx_time`: Source node's `millis()` when packet was created (from packet struct)
- `latency`: `time - tx_time` (end-to-end propagation delay)
- `rssi`/`snr`: Radio metrics at receiving node (for Capture Effect analysis)

## Development Workflows

### Building and Uploading Firmware
```bash
# Build for Heltec WiFi LoRa 32 V3
pio run -e heltec_wifi_lora_32

# Upload to connected board
pio run -e heltec_wifi_lora_32 -t upload

# Monitor serial output (921600 baud)
pio device monitor -b 921600
```

### Running Network Experiments
1. **Install Python dependencies** (first time only):
   ```bash
   pip install -r requirements.txt
   ```

2. **Start data collection**:
   ```bash
   python lora_collector.py
   # At lora> prompt:
   set_experiment <experiment_name>   # Creates timestamped files in experiments/<name>/
   start_collection                   # Begin recording data
   ```

3. **Configure nodes** (use node_id=0 for all nodes):
   ```
   set_dest 0 <target_node>    # Set destination for packets
   set_rate 0 5                # 5 packets/second (supports decimals: 0.5, 1.25, etc.)
   set_ttl 0 3                 # Max 3 hops
   start_tx 0                  # Begin transmission
   ```

4. **Analyze results**:
   ```
   stats                       # Show live statistics
   save                        # Force save to CSV
   stop_collection             # Stop recording and auto-save
   ```

5. **Experiment output** - Data saved to `experiments/<name>/`:
   - `<name>_<timestamp>_packets.csv` - All packet events
   - `<name>_<timestamp>_traceroutes.csv` - Routing paths
   - `<name>_<timestamp>_log.txt` - **Full detailed log for reproducibility**

6. **Analyze results**:
   ```bash
   # Analyze specific experiment
   python analyze_experiment.py experiments/<name>/<name>_<timestamp>
   
   # Or analyze latest in directory
   python analyze_experiment.py experiments/<name>/ --latest
   
   # Generates:
   #   - Terminal summary
   #   - <name>_<timestamp>_analysis_summary.txt
   #   - <name>_<timestamp>_analysis_plots.png (if matplotlib installed)
   ```

### WiFi Configuration
Edit `main.cpp` lines 24-35:
- **Enterprise WiFi** (eduroam): Define `USE_ENTERPRISE_WIFI`, set `identity` and `password`
- **Standard WiFi**: Comment out `USE_ENTERPRISE_WIFI`, set `ssid` and `password`

## Project-Specific Conventions

### Experiment Reproducibility
- **Structured logging**: All MQTT events, commands, and packet traces logged to timestamped files
- **Experiment directories**: Each experiment creates `experiments/<name>/` with CSV + log files
- **Auto-timestamping**: Files include `YYYYMMDD_HHMMSS` for chronological ordering
- **Command logging**: Every command sent to nodes is logged with timestamp
- **Packet tracing**: Each packet event includes both ISO timestamp and NTP milliseconds

### Non-Interrupting REPL
- Uses `prompt_toolkit` when available to prevent log messages from disrupting command input
- Falls back to basic `input()` if `prompt_toolkit` not installed
- All output goes to both console and log file simultaneously

### Memory Management
- **Avoid stack-heavy operations in ISRs** - use global buffers and deferred processing flags
- MQTT callbacks store commands in `pendingCommand` buffer for processing in `loop()` (not in callback)
- NTP requests are rate-limited to avoid blocking (1-hour interval)

### Self-Origination Filtering
Nodes can optionally ignore packets they originally transmitted (prevents routing loops):
```
ignore_self_on 0    # Enable filtering (default)
ignore_self_off 0   # Disable (forward all packets)
```

### Transmission Rate Control
- Supports **decimal packet rates** (e.g., 0.5 pps = one packet every 2 seconds)
- Variable type: `float txRate` in `main.cpp` line 64
- Calculation: `millis() - lastTxTime >= 1000 / txRate`
- Useful for Capture Effect experiments with precise collision timing

### Debugging Radio Issues
- Check `radio.getIrqStatus()` for IRQ flag states (bit mask)
- DIO1 pin state: `digitalRead(LoRa_dio1)` should match expected interrupt behavior
- Use `test_radio <node_id>` command to send test transmission
- Use `check_config <node_id>` to verify current LoRa parameters

### Data Analysis
Generated CSVs include:
- **Packets CSV**: All transmitted/received/dropped packets with timestamps
- **Traceroutes CSV**: Per-packet paths with SUCCESS/FAILED_TTL/UNKNOWN status

Both use NTP timestamps (`time` field in milliseconds) for precise timing analysis across nodes.

## Dependencies
- **PlatformIO Libraries** (auto-installed from `platformio.ini`):
  - `RadioLib@^6.6.0` - LoRa radio driver (SX1262 support)
  - `PubSubClient@^2.8` - MQTT client
  
- **Python Requirements** (for collector - install with `pip install -r requirements.txt`):
  - `paho-mqtt` - MQTT client library
  - `prompt_toolkit` - Non-interrupting REPL (optional but recommended)
  - `numpy` - For statistical analysis (optional)
  - `matplotlib` - For plot generation (optional)

## Common Pitfalls
1. **Don't modify ISR assignments** without understanding the RadioLib swap issue
2. **Always use `radio.startReceive()`** after any transmission or error to return to RX mode
3. **Check packet size** - only `sizeof(Packet)` is valid; other sizes indicate corruption
4. **Node ID 0 is special** - never manually set a node to ID 0 (breaks broadcast)
5. **SPI pins are fixed** for Heltec V3: SCK=9, MISO=11, MOSI=10, NSS=8 (lines 172-173)
6. **Serial blocking**: At 115200 baud, serial output is fast but still blocking. For critical timing experiments, consider disabling serial debug output (see SERIAL_OPTIMIZATION.md)

## Performance Considerations

### Serial Output Impact
- **Current baud rate**: 921600 (0.0108 ms/character) - ESP32 maximum
- **Typical packet log**: ~200-300 characters = 2.2-3.2ms blocking time
- **LoRa SF7 packet airtime**: ~41ms
- **Overhead ratio**: ~0.08x (serial is now 12.5x faster than LoRa!)
- **Recommendation**: At 921600 baud, serial overhead is negligible. Use `debug_off 0` for absolute minimal timing impact in critical experiments.
- **See**: `SERIAL_OPTIMIZATION.md` for detailed analysis and `RUNTIME_DEBUG_TOGGLE.md` for debug control

## Testing Commands
Quick reference for collector CLI:
```
set_experiment test_mesh      # New experiment dataset
start_tx 0                    # All nodes transmit
set_rate 0 10                 # 10 pps burst test
set_rate 0 0.5                # Low rate: 1 packet every 2 seconds
set_rate 0 0.1                # Very low: 1 packet every 10 seconds
stop_tx 0                     # Stop all transmission
nodes                         # List discovered nodes
stats                         # Show packet loss metrics
```

## Capture Effect Experiments
For testing capture effect as a routing primitive:
1. **Variable power levels**: Use `set_power <node> <dBm>` to create RSSI differences
2. **Controlled collisions**: Synchronize transmission rates across nodes
3. **Timing analysis**: Use NTP timestamps in CSV outputs to measure collision windows
4. **RSSI monitoring**: Check RadioLib's `radio.getRSSI()` and `radio.getSNR()` methods

## Known Data Issues & Workarounds
The analyzer (`analyze_experiment.py`) automatically detects and works around these issues in existing data. See `KNOWN_DATA_ISSUES.md` for full details.

### Issue 1: Latency Overflow (Historic Experiments)
- **Cause**: Each ESP32 uses independent `millis()` counter, no NTP sync between nodes
- **Symptom**: `latency` values ~4.29 billion (2^32 overflow) or negative
- **Workaround**: Analyzer filters values >60s; uses `receiving_node` to identify source-originated latencies (always valid)

### Issue 2: Incorrect node_id Field (Historic Bug - Fixed)
- **Cause**: `lora_collector.py` previously set `node_id` from packet `src` field instead of MQTT topic
- **Symptom**: All packets show same `node_id` (the source), not actual receiver
- **Workaround**: Analyzer uses `receiving_node` field (parsed from MQTT topic, always correct)

### Issue 3: Missing 'sent' Events
- **Cause**: Unknown - may be MQTT delivery issues or timing
- **Symptom**: No events with `event_type=sent` in packets.csv
- **Workaround**: Analyzer estimates sent count from unique `packet_id` values

### Issue 4: Broken Traceroute Paths (From Issue 2)
- **Cause**: Traceroutes built from buggy `node_id` field
- **Symptom**: Paths show "Node51 -> Node51 -> Node51" instead of multi-hop routes
- **Workaround**: Analyzer reconstructs paths using `receiving_node` + TTL grouping

### Future Prevention
- Implement proper NTP time sync on nodes (store NTP timestamp alongside `millis()`)
- Add validation in collector to ensure `receiving_node == node_id`
- Log `millis()` boot offsets per node for post-hoc correction
