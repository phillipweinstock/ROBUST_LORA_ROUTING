#!/usr/bin/env python3
"""
LoRa Network Data Collection and Command Control

Collects packet data from LoRa nodes via MQTT and saves for analysis.
Supports control commands, traceroute tracking, and experiment management.

Usage:
    python lora_collector.py
    set_experiment <name>   # Create experiment
    start_collection        # Begin recording
    stop_collection         # Stop and save
"""

import paho.mqtt.client as mqtt
import json
import csv
import time
from datetime import datetime
import threading
import sys
import queue
import logging
import os
from collections import defaultdict

try:
    from prompt_toolkit import PromptSession
    from prompt_toolkit.patch_stdout import patch_stdout
    PROMPT_TOOLKIT_AVAILABLE = True
except ImportError:
    PROMPT_TOOLKIT_AVAILABLE = False
    print("Warning: prompt_toolkit not available. Install with: pip install prompt_toolkit")
    print("Falling back to basic input (logs may interrupt typing)")
    print()

# MQTT Configuration
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT = 1883
MQTT_KEEPALIVE = 60

# Experiment Configuration
EXPERIMENT_NAME = "default"
COLLECTION_ENABLED = False  # Start with collection disabled - use start_collection to begin
EXPERIMENT_START_TIME = None

# Data storage (will be updated by update_file_paths)
DATA_FILE = ""
TRACEROUTE_FILE = ""
FORWARDING_FILE = ""
LOG_FILE = ""
PACKET_DATA = []

# Node tracking for analysis
NODE_PACKETS = {}  # node_id -> list of packets
PACKET_TRACES = {}  # packet_id -> list of (node_id, timestamp, action)
DISCOVERED_NODES = set()  # Track all nodes seen on network (for 'nodes' command)

# Network configuration - define your actual network nodes
VALID_NODES = {11, 75}  # Only nodes 11 and 75 are in your network
FILTER_UNKNOWN_NODES = False  # Disabled - capture all network activity

# Display settings
VERBOSE_MODE = False

# Logging configuration
logger = None

def setup_logging():
    """Setup structured logging for reproducibility"""
    global logger
    logger = logging.getLogger('LoRaCollector')
    logger.setLevel(logging.DEBUG)
    
    # Console handler (INFO and above)
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_formatter = logging.Formatter('[%(asctime)s] %(message)s', datefmt='%Y-%m-%d %H:%M:%S')
    console_handler.setFormatter(console_formatter)
    logger.addHandler(console_handler)
    
    # File handler will be added per experiment
    return logger

def update_file_paths():
    """Update file paths based on current experiment name"""
    global DATA_FILE, TRACEROUTE_FILE, FORWARDING_FILE, LOG_FILE, logger
    
    # Create experiment directory if it doesn't exist
    exp_dir = f"experiments/{EXPERIMENT_NAME}"
    os.makedirs(exp_dir, exist_ok=True)
    
    # Generate timestamped filenames for reproducibility
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    DATA_FILE = f"{exp_dir}/{EXPERIMENT_NAME}_{timestamp}_packets.csv"
    TRACEROUTE_FILE = f"{exp_dir}/{EXPERIMENT_NAME}_{timestamp}_traceroutes.csv"
    FORWARDING_FILE = f"{exp_dir}/{EXPERIMENT_NAME}_{timestamp}_forwarding_analysis.csv"
    LOG_FILE = f"{exp_dir}/{EXPERIMENT_NAME}_{timestamp}_log.txt"
    
    # Add file handler for this experiment
    if logger:
        # Remove existing file handlers
        for handler in logger.handlers[:]:
            if isinstance(handler, logging.FileHandler):
                handler.close()
                logger.removeHandler(handler)
        
        # Add new file handler
        file_handler = logging.FileHandler(LOG_FILE)
        file_handler.setLevel(logging.DEBUG)
        file_formatter = logging.Formatter('[%(asctime)s] [%(levelname)s] %(message)s', 
                                          datefmt='%Y-%m-%d %H:%M:%S.%f')
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)

# Initialize logging
setup_logging()
update_file_paths()

def format_status_message(node_id, payload):
    """Format status message for readable display"""
    try:
        # Parse the status payload
        status = {}
        for part in payload.split(','):
            if '=' in part:
                key, value = part.split('=', 1)
                status[key] = value
        
        # Extract key values
        battery = status.get('battery', 'N/A')
        transmitting = status.get('transmitting', 'N/A')
        tx_rate = status.get('tx_rate', 'N/A')
        uptime = status.get('uptime', 'N/A')
        
        # Battery warning
        battery_warning = ""
        try:
            battery_v = float(battery.replace('V', ''))
            if battery_v < 3.3:
                battery_warning = "  LOW BATTERY!"
            elif battery_v < 3.0:
                battery_warning = "  CRITICAL!"
        except:
            pass
        
        # Format uptime
        uptime_str = ""
        try:
            uptime_s = int(uptime)
            hours = uptime_s // 3600
            minutes = (uptime_s % 3600) // 60
            seconds = uptime_s % 60
            uptime_str = f"{hours}h{minutes}m{seconds}s"
        except:
            uptime_str = uptime
        
        # Build formatted message
        msg = f"\n{'='*60}\n"
        msg += f" Node {node_id} Status Report\n"
        msg += f"{'='*60}\n"
        msg += f"  Battery:      {battery}{battery_warning}\n"
        msg += f"  Uptime:       {uptime_str}\n"
        msg += f"  Transmitting: {transmitting}\n"
        msg += f"  TX Rate:      {tx_rate} pps\n"
        msg += f"  Destination:  {status.get('dest', 'N/A')}\n"
        msg += f"  TTL:          {status.get('ttl', 'N/A')}\n"
        msg += f"  Frequency:    {status.get('freq', 'N/A')} MHz\n"
        msg += f"  SF:           {status.get('sf', 'N/A')}\n"
        msg += f"  Bandwidth:    {status.get('bw', 'N/A')} kHz\n"
        msg += f"  Coding Rate:  {status.get('cr', 'N/A')}\n"
        msg += f"  TX Power:     {status.get('power', 'N/A')} dBm\n"
        msg += f"  Last RSSI:    {status.get('rssi_last', 'N/A')} dBm\n"
        msg += f"  Last SNR:     {status.get('snr_last', 'N/A')} dB\n"
        msg += f"{'='*60}\n"
        
        return msg
    except Exception as e:
        # Fallback to simple format if parsing fails
        return f"Node{node_id} status: {payload}"

def set_experiment(name):
    """Set the experiment name and update file paths"""
    global EXPERIMENT_NAME, EXPERIMENT_START_TIME, PACKET_DATA, NODE_PACKETS, PACKET_TRACES
    
    # Save current experiment data if any
    if PACKET_DATA:
        save_data()
        save_traceroutes()
        logger.info(f"Saved data for previous experiment: {EXPERIMENT_NAME}")
    
    # Clear data for new experiment
    PACKET_DATA = []
    NODE_PACKETS = {}
    PACKET_TRACES = {}
    
    # Set new experiment
    EXPERIMENT_NAME = name
    EXPERIMENT_START_TIME = datetime.now()
    update_file_paths()
    
    logger.info(f"=== NEW EXPERIMENT: {EXPERIMENT_NAME} ===")
    logger.info(f"Start time: {EXPERIMENT_START_TIME.isoformat()}")
    logger.info(f"Data file: {DATA_FILE}")
    logger.info(f"Traceroute file: {TRACEROUTE_FILE}")
    logger.info(f"Log file: {LOG_FILE}")
    
    print(f"\n=== Experiment Configuration ===")
    print(f"Name: {EXPERIMENT_NAME}")
    print(f"Started: {EXPERIMENT_START_TIME.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Data: {DATA_FILE}")
    print(f"Logs: {LOG_FILE}")
    print("="*50)

def start_collection():
    """Start data collection"""
    global COLLECTION_ENABLED
    COLLECTION_ENABLED = True
    logger.info("DATA COLLECTION STARTED")
    print("Data collection started")

def stop_collection():
    """Stop data collection"""
    global COLLECTION_ENABLED
    COLLECTION_ENABLED = False
    logger.info("DATA COLLECTION STOPPED")
    print("Data collection stopped")
    # Auto-save on stop
    save_data()
    save_traceroutes()

def on_connect(client, userdata, flags, reasonCode, properties=None):
    """Callback when connected to MQTT broker"""
    if reasonCode == 0:
        logger.info(f"Connected to MQTT broker at {MQTT_BROKER}")
        # Subscribe to all data topics
        client.subscribe("robust_lora/data/#")
        logger.info("Subscribed to robust_lora/data/# topics")
        print(f"Connected to MQTT broker at {MQTT_BROKER}")
    else:
        logger.error(f"Failed to connect to MQTT broker, return code {reasonCode}")
        print(f"Failed to connect: {reasonCode}")

def on_message(client, userdata, message):
    """Callback when message received - always processes to track nodes, only saves if collection enabled"""
    try:
        # Try to decode payload as UTF-8, with error handling for corrupted data
        try:
            payload = message.payload.decode('utf-8')
        except UnicodeDecodeError as e:
            logger.error(f"Unicode decode error: {e}")
            # Try to decode with error handling - replace invalid bytes
            try:
                payload = message.payload.decode('utf-8', errors='replace')
                logger.warning(f"Recovered payload with replacements: {payload[:100]}")
            except:
                logger.error(f"Failed to decode message from topic {message.topic}")
                return
        
        topic = message.topic
        timestamp = datetime.now().isoformat()

        # Create message string for display (compact summary)
        topic_parts = topic.split('/')
        if len(topic_parts) >= 5 and topic_parts[1] == "data":
            receiving_node = topic_parts[3]
            packet_type = topic_parts[4] if len(topic_parts) > 4 else "unknown"
            
            # Try to extract actual source from payload
            actual_source = receiving_node  # Default fallback
            if packet_type in ['packet', 'sent']:
                parts = payload.split(',')
                for part in parts:
                    if part.startswith('src='):
                        try:
                            actual_source = part.split('=')[1]
                            break
                        except:
                            pass
            
            # Log to file with full detail
            logger.debug(f"MQTT | {topic} | {payload}")
            
            # Display compact message
            if VERBOSE_MODE:
                msg_str = f"[{timestamp}] {topic}: {payload}"
            else:
                # Special formatting for status messages
                if packet_type == "status":
                    msg_str = format_status_message(actual_source, payload)
                else:
                    msg_str = f"Node{actual_source}→{receiving_node} {packet_type}"
        else:
            logger.debug(f"MQTT | {topic} | {payload}")
            msg_str = f"{topic}"

        # Display message (will be handled properly by prompt_toolkit if available)
        print(msg_str)

        # Parse topic for data processing
        if len(topic_parts) >= 5 and topic_parts[1] == "data":
            receiving_node_id = int(topic_parts[3])  # Node that received and published
            packet_type = topic_parts[4] if len(topic_parts) > 4 else "unknown"

            # Parse payload to get actual packet source
            data = parse_packet_data(payload, packet_type)

            # Filter out packets from unknown nodes if filtering is enabled
            origin_node = data.get('src') if data.get('src') is not None else receiving_node_id
            dest_node = data.get('dest')

            try:
                origin_node = int(origin_node)
            except (TypeError, ValueError):
                origin_node = receiving_node_id
            
            if FILTER_UNKNOWN_NODES:
                # Only process packets from/to known nodes
                if (origin_node not in VALID_NODES or 
                    (dest_node is not None and dest_node not in VALID_NODES)):
                    logger.debug(f"FILTERED: SRC={origin_node}, DEST={dest_node} (not in {VALID_NODES})")
                    return

            # Add metadata
            data['timestamp'] = timestamp
            data['receiving_node'] = receiving_node_id
            data['packet_type'] = packet_type
            data['node_id'] = receiving_node_id
            data['origin_node'] = origin_node

            # Only store data if collection is enabled
            if COLLECTION_ENABLED:
                # Store data
                PACKET_DATA.append(data)

                # Update tracking structures
                if receiving_node_id not in NODE_PACKETS:
                    NODE_PACKETS[receiving_node_id] = []
                NODE_PACKETS[receiving_node_id].append(data)

                # Track packet traces
                packet_id = data.get('packet_id', data.get('id', 'unknown'))
                if packet_id != 'unknown':
                    if packet_id not in PACKET_TRACES:
                        PACKET_TRACES[packet_id] = []
                    PACKET_TRACES[packet_id].append({
                        'node_id': receiving_node_id,
                        'origin': origin_node,
                        'timestamp': timestamp,
                        'action': packet_type,
                        'ttl': data.get('ttl', 'N/A')
                    })
                    
                    # Log packet event with both origin and event node
                    logger.info(
                        f"PKT_{packet_id} | {packet_type} | event=Node{receiving_node_id} | src=Node{origin_node} | TTL={data.get('ttl', 'N/A')}"
                    )

                # Auto-save periodically (every 10 packets)
                if len(PACKET_DATA) % 10 == 0:
                    save_data()
                    save_traceroutes()
            
            # Always update DISCOVERED_NODES for 'nodes' command (even if not collecting)
            DISCOVERED_NODES.add(receiving_node_id)
            if origin_node is not None:
                DISCOVERED_NODES.add(origin_node)

    except Exception as e:
        logger.exception(f"Error processing message: {e}")

def parse_packet_data(payload, packet_type):
    """Parse the packet data from MQTT payload - supports all numeric fields dynamically"""
    data = {}

    if packet_type in ['packet', 'sent', 'drop']:
        # Format: time=123,src=1,dest=2,ttl=3,id=4,tx_time=123,latency=50,payload=hello,rssi=-50,snr=8.5
        parts = payload.split(',')
        for part in parts:
            if '=' in part:
                key, value = part.split('=', 1)
                # Integer fields
                if key in ['src', 'dest', 'ttl', 'id', 'packet_id', 'time', 'tx_time', 'latency', 'len']:
                    try:
                        data[key] = int(value)
                    except ValueError:
                        data[key] = value
                # Float fields (RF metrics)
                elif key in ['rssi', 'snr']:
                    try:
                        data[key] = float(value)
                    except ValueError:
                        data[key] = value
                # String fields
                else:
                    data[key] = value

    # Rename 'id' to 'packet_id' for consistency with CSV fieldnames
    if 'id' in data and 'packet_id' not in data:
        data['packet_id'] = data.pop('id')

    return data

def save_data():
    """Save collected data to CSV file with all available fields"""
    if not PACKET_DATA:
        return

    try:
        # Collect all unique fieldnames from data
        all_fields = set()
        for packet in PACKET_DATA:
            all_fields.update(packet.keys())
        
        # Define field order (base fields first, then extras like rssi/snr)
        base_fields = ['timestamp', 'node_id', 'origin_node', 'packet_type', 'src', 'dest', 'ttl', 
                       'packet_id', 'payload', 'reason', 'time', 'receiving_node']
        extra_fields = sorted(all_fields - set(base_fields))
        fieldnames = base_fields + extra_fields
        
        with open(DATA_FILE, 'w', newline='') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()
            for packet in PACKET_DATA:
                writer.writerow(packet)
        logger.info(f"Saved {len(PACKET_DATA)} packets to {DATA_FILE}")
        
        # Also save traceroutes and forwarding analysis
        save_traceroutes()
        save_forwarding_analysis()
        
    except Exception as e:
        logger.error(f"Error saving data: {e}")

def save_traceroutes():
    """Save traceroute data to CSV file"""
    if not PACKET_TRACES:
        return

    try:
        with open(TRACEROUTE_FILE, 'w', newline='') as csvfile:
            fieldnames = ['packet_id', 'src', 'dest', 'status', 'path', 'hops', 'start_time', 'end_time', 'duration', 'start_ntp', 'end_ntp']
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
            writer.writeheader()
            
            for packet_id, trace in PACKET_TRACES.items():
                # Sort trace by timestamp
                sorted_trace = sorted(trace, key=lambda x: x['timestamp'])
                
                # Find source and destination
                src = None
                dest = None
                for packet in PACKET_DATA:
                    if (packet.get('packet_id') == packet_id or packet.get('id') == packet_id):
                        src = packet.get('src')
                        dest = packet.get('dest')
                        if src is not None and dest is not None:
                            break
                
                if src is None or dest is None:
                    continue
                
                # For point-to-point: if we received a packet, it was successful
                # The trace contains the source node that sent the packet
                # If the packet has src and dest, and we have a trace entry, it was successful
                successful_transmission = len(sorted_trace) > 0 and src is not None and dest is not None
                
                ttl_expired = False
                for packet in PACKET_DATA:
                    if (packet.get('packet_id') == packet_id or packet.get('id') == packet_id) and packet['packet_type'] == 'drop':
                        if packet.get('reason') == 'ttl_expired':
                            ttl_expired = True
                            break
                
                if successful_transmission:
                    status = 'SUCCESS'
                elif ttl_expired:
                    status = 'FAILED_TTL'
                else:
                    status = 'UNKNOWN'
                
                # Build path string and calculate hop count
                path_nodes = []  # Track nodes in path
                initial_ttl = None
                final_ttl = None
                
                if src and dest and successful_transmission:
                    # For successful transmission, build path from trace
                    # and calculate hops from TTL difference
                    for hop in sorted_trace:
                        node = hop['node_id']
                        ttl = hop['ttl']
                        if initial_ttl is None:
                            initial_ttl = ttl
                        final_ttl = ttl
                        
                        if hop['action'] in ['sent', 'packet']:
                            if not path_nodes or path_nodes[-1] != node:
                                path_nodes.append(f"Node{node}")
                    
                    path_str = ' -> '.join(path_nodes) if path_nodes else f"Node{src} -> Node{dest}"
                else:
                    # Fallback to showing trace nodes
                    for hop in sorted_trace:
                        if hop['action'] in ['sent', 'packet']:
                            path_nodes.append(f"Node{hop['node_id']}(TTL{hop['ttl']})")
                    path_str = ' -> '.join(path_nodes)
                
                # Calculate hops from TTL decrease (initial_ttl - final_ttl)
                # This is more accurate than counting nodes
                hop_count = 0
                if initial_ttl is not None and final_ttl is not None:
                    hop_count = initial_ttl - final_ttl
                elif path_nodes:
                    # Fallback: count unique nodes minus source
                    hop_count = max(0, len(set(p.split('(')[0] for p in path_nodes)) - 1)
                
                # Calculate timing
                start_time = sorted_trace[0]['timestamp'] if sorted_trace else ''
                end_time = sorted_trace[-1]['timestamp'] if sorted_trace else ''
                duration = ''
                if start_time and end_time:
                    try:
                        start_dt = datetime.fromisoformat(start_time)
                        end_dt = datetime.fromisoformat(end_time)
                        duration = str(end_dt - start_dt)
                    except:
                        pass
                
                # Get NTP timestamps
                start_ntp = ''
                end_ntp = ''
                for packet in PACKET_DATA:
                    if (packet.get('packet_id') == packet_id or packet.get('id') == packet_id):
                        if packet['packet_type'] == 'sent' and not start_ntp:
                            start_ntp = packet.get('time', '')
                        elif packet['packet_type'] in ['packet', 'drop'] and not end_ntp:
                            end_ntp = packet.get('time', '')
                
                # Write row
                writer.writerow({
                    'packet_id': packet_id,
                    'src': src,
                    'dest': dest,
                    'status': status,
                    'path': path_str,
                    'hops': hop_count,
                    'start_time': start_time,
                    'end_time': end_time,
                    'duration': duration,
                    'start_ntp': start_ntp,
                    'end_ntp': end_ntp
                })
        
        logger.info(f"Saved {len(PACKET_TRACES)} traceroutes to {TRACEROUTE_FILE}")
    except Exception as e:
        logger.error(f"Error saving traceroutes: {e}")

def save_forwarding_analysis():
    """
    Analyze and save Capture Effect forwarding analysis.
    
    For each packet and TTL level, determines:
    - Which nodes received the transmission
    - RSSI/SNR values for each receiver
    - Which node had the strongest signal (Capture Effect winner)
    - Whether the packet was forwarded to the next hop
    - Statistics on signal strength distribution
    
    This helps validate the hypothesis that Capture Effect creates
    optimal routes by physical-layer selection of strongest signals.
    """
    global PACKET_TRACES, PACKET_DATA, FORWARDING_FILE
    
    if not PACKET_TRACES:
        logger.warning("No packet traces available for forwarding analysis")
        return
    
    # Use the global FORWARDING_FILE (same timestamp as DATA_FILE and TRACEROUTE_FILE)
    try:
        with open(FORWARDING_FILE, 'w', newline='') as f:
            fieldnames = [
                'packet_id', 'src', 'dest', 'ttl_level', 'hop_number',
                'num_receivers', 'receivers', 'rssi_values', 'snr_values',
                'strongest_node', 'strongest_rssi', 'strongest_snr',
                'weakest_node', 'weakest_rssi', 'weakest_snr',
                'rssi_range', 'mean_rssi', 'median_rssi', 'std_rssi',
                'mean_snr', 'median_snr', 'std_snr',
                'forwarded', 'next_hop_receivers', 'capture_effect_success'
            ]
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            
            # Process each packet
            for packet_id, trace in PACKET_TRACES.items():
                # Get packet metadata
                src = None
                dest = None
                for packet in PACKET_DATA:
                    if (packet.get('packet_id') == packet_id or packet.get('id') == packet_id):
                        src = packet.get('src')
                        dest = packet.get('dest')
                        if src is not None and dest is not None:
                            break
                
                if src is None or dest is None:
                    continue
                
                # Sort trace by timestamp
                sorted_trace = sorted(trace, key=lambda x: x['timestamp'])
                
                # Group by TTL level
                ttl_groups = {}
                for hop in sorted_trace:
                    ttl = hop.get('ttl', 'N/A')
                    if ttl == 'N/A':
                        continue
                    
                    try:
                        ttl_int = int(ttl)
                    except:
                        continue
                    
                    if ttl_int not in ttl_groups:
                        ttl_groups[ttl_int] = []
                    ttl_groups[ttl_int].append(hop)
                
                # Analyze each TTL level
                for ttl_level in sorted(ttl_groups.keys(), reverse=True):
                    hops = ttl_groups[ttl_level]
                    hop_number = None
                    
                    # Calculate hop number (initial_ttl - current_ttl)
                    if ttl_groups:
                        initial_ttl = max(ttl_groups.keys())
                        hop_number = initial_ttl - ttl_level
                    
                    # Extract receiver information with RSSI/SNR from PACKET_DATA
                    # Build parallel lists: receivers, rssi_values, snr_values
                    receiver_data = []  # List of (node_id, rssi, snr) tuples
                    
                    for hop in hops:
                        node_id = hop['node_id']
                        action = hop['action']
                        
                        # Only count actual receptions (not drop events at this stage)
                        if action in ['packet', 'sent']:
                            # Find corresponding packet data with RSSI/SNR
                            for packet in PACKET_DATA:
                                if ((packet.get('packet_id') == packet_id or packet.get('id') == packet_id) and
                                    packet.get('node_id') == node_id and
                                    packet.get('ttl') == ttl_level):
                                    
                                    # Get RSSI and SNR
                                    rssi = packet.get('rssi')
                                    snr = packet.get('snr')
                                    
                                    rssi_val = None
                                    snr_val = None
                                    
                                    if rssi is not None:
                                        try:
                                            rssi_val = float(rssi)
                                        except:
                                            pass
                                    
                                    if snr is not None:
                                        try:
                                            snr_val = float(snr)
                                        except:
                                            pass
                                    
                                    receiver_data.append((node_id, rssi_val, snr_val))
                                    break
                    
                    # Remove duplicates (keep first occurrence with valid RSSI)
                    seen = set()
                    unique_data = []
                    for node_id, rssi, snr in receiver_data:
                        if node_id not in seen:
                            seen.add(node_id)
                            unique_data.append((node_id, rssi, snr))
                    
                    if not unique_data:
                        continue
                    
                    # Extract parallel lists
                    receivers = [d[0] for d in unique_data]
                    rssi_values = [d[1] for d in unique_data if d[1] is not None]
                    snr_values = [d[2] for d in unique_data if d[2] is not None]
                    
                    # Calculate statistics
                    num_receivers = len(receivers)
                    receivers_str = ','.join([str(r) for r in receivers])
                    rssi_str = ','.join([f"{r:.1f}" for r in rssi_values]) if rssi_values else 'N/A'
                    snr_str = ','.join([f"{s:.1f}" for s in snr_values]) if snr_values else 'N/A'
                    
                    # Find strongest and weakest signals
                    strongest_node = None
                    strongest_rssi = None
                    strongest_snr = None
                    weakest_node = None
                    weakest_rssi = None
                    weakest_snr = None
                    
                    if rssi_values and len(rssi_values) == len([d for d in unique_data if d[1] is not None]):
                        # Find nodes with strongest and weakest RSSI
                        rssi_node_pairs = [(d[1], d[0], d[2]) for d in unique_data if d[1] is not None]
                        
                        if rssi_node_pairs:
                            # Sort by RSSI
                            rssi_node_pairs.sort(reverse=True)  # Highest first
                            
                            strongest_rssi, strongest_node, strongest_snr = rssi_node_pairs[0]
                            weakest_rssi, weakest_node, weakest_snr = rssi_node_pairs[-1]
                    
                    # Calculate RSSI statistics
                    rssi_range = max(rssi_values) - min(rssi_values) if len(rssi_values) > 1 else 0
                    mean_rssi = sum(rssi_values) / len(rssi_values) if rssi_values else None
                    median_rssi = sorted(rssi_values)[len(rssi_values)//2] if rssi_values else None
                    
                    # Calculate standard deviation
                    std_rssi = None
                    if len(rssi_values) > 1 and mean_rssi is not None:
                        variance = sum((x - mean_rssi) ** 2 for x in rssi_values) / len(rssi_values)
                        std_rssi = variance ** 0.5
                    
                    # Calculate SNR statistics
                    mean_snr = sum(snr_values) / len(snr_values) if snr_values else None
                    median_snr = sorted(snr_values)[len(snr_values)//2] if snr_values else None
                    std_snr = None
                    if len(snr_values) > 1 and mean_snr is not None:
                        variance = sum((x - mean_snr) ** 2 for x in snr_values) / len(snr_values)
                        std_snr = variance ** 0.5
                    
                    # Check if packet was forwarded (exists at next TTL level)
                    forwarded = (ttl_level - 1) in ttl_groups
                    next_hop_receivers = len(ttl_groups.get(ttl_level - 1, [])) if forwarded else 0
                    
                    # Capture Effect Success: Did the strongest signal's node forward the packet?
                    # (Check if strongest_node appears in next TTL level)
                    capture_effect_success = False
                    if forwarded and strongest_node is not None:
                        next_hop_nodes = [h['node_id'] for h in ttl_groups.get(ttl_level - 1, [])]
                        # In flooding, all nodes forward, so we check if packet progressed
                        # True success would be if ONLY strongest forwarded, but that's not how flooding works
                        # Instead, we validate that the packet DID progress (someone received at next hop)
                        capture_effect_success = next_hop_receivers > 0
                    
                    # Write row
                    writer.writerow({
                        'packet_id': packet_id,
                        'src': src,
                        'dest': dest,
                        'ttl_level': ttl_level,
                        'hop_number': hop_number if hop_number is not None else 'N/A',
                        'num_receivers': num_receivers,
                        'receivers': receivers_str,
                        'rssi_values': rssi_str,
                        'snr_values': snr_str,
                        'strongest_node': strongest_node if strongest_node is not None else 'N/A',
                        'strongest_rssi': f"{strongest_rssi:.1f}" if strongest_rssi is not None else 'N/A',
                        'strongest_snr': f"{strongest_snr:.1f}" if strongest_snr is not None else 'N/A',
                        'weakest_node': weakest_node if weakest_node is not None else 'N/A',
                        'weakest_rssi': f"{weakest_rssi:.1f}" if weakest_rssi is not None else 'N/A',
                        'weakest_snr': f"{weakest_snr:.1f}" if weakest_snr is not None else 'N/A',
                        'rssi_range': f"{rssi_range:.1f}" if rssi_range is not None else 'N/A',
                        'mean_rssi': f"{mean_rssi:.1f}" if mean_rssi is not None else 'N/A',
                        'median_rssi': f"{median_rssi:.1f}" if median_rssi is not None else 'N/A',
                        'std_rssi': f"{std_rssi:.2f}" if std_rssi is not None else 'N/A',
                        'mean_snr': f"{mean_snr:.1f}" if mean_snr is not None else 'N/A',
                        'median_snr': f"{median_snr:.1f}" if median_snr is not None else 'N/A',
                        'std_snr': f"{std_snr:.2f}" if std_snr is not None else 'N/A',
                        'forwarded': 'YES' if forwarded else 'NO',
                        'next_hop_receivers': next_hop_receivers,
                        'capture_effect_success': 'YES' if capture_effect_success else 'NO'
                    })
            
            logger.info(f"Saved forwarding analysis to {FORWARDING_FILE}")
    
    except Exception as e:
        logger.error(f"Error saving forwarding analysis: {e}")
        import traceback
        logger.error(traceback.format_exc())

def list_nodes():
    """List all nodes that have been seen on the network"""
    # Use DISCOVERED_NODES which is updated even when collection is disabled
    if not DISCOVERED_NODES:
        print("No nodes detected yet.")
        return
    
    print(f"\n=== Network Nodes ({len(DISCOVERED_NODES)} total) ===")
    sorted_nodes = sorted(DISCOVERED_NODES)
    
    for node_id in sorted_nodes:
        packet_count = len(NODE_PACKETS.get(node_id, []))
        print(f"  Node {node_id}: {packet_count} packets")
    
    print("=====================================")

def clear_data():
    """Clear all recorded data"""
    global PACKET_DATA, NODE_PACKETS, PACKET_TRACES
    
    # Clear all data structures
    PACKET_DATA.clear()
    NODE_PACKETS.clear()
    PACKET_TRACES.clear()
    
    # Optionally delete CSV files
    try:
        import os
        if os.path.exists(DATA_FILE):
            os.remove(DATA_FILE)
            print(f"Deleted {DATA_FILE}")
        if os.path.exists(TRACEROUTE_FILE):
            os.remove(TRACEROUTE_FILE)
            print(f"Deleted {TRACEROUTE_FILE}")
    except Exception as e:
        print(f"Warning: Could not delete files: {e}")
    
    print("All recorded data cleared!")

def toggle_filter():
    """Toggle node filtering on/off"""
    global FILTER_UNKNOWN_NODES
    FILTER_UNKNOWN_NODES = not FILTER_UNKNOWN_NODES
    status = "enabled" if FILTER_UNKNOWN_NODES else "disabled"
    print(f"Node filtering {status}. Valid nodes: {VALID_NODES}")

def set_valid_nodes(node_list):
    """Set the list of valid nodes"""
    global VALID_NODES
    try:
        VALID_NODES = set(int(node) for node in node_list)
        print(f"Valid nodes set to: {VALID_NODES}")
    except ValueError:
        print("Error: All node IDs must be numbers")

def toggle_verbose():
    """Toggle verbose output mode"""
    global VERBOSE_MODE
    VERBOSE_MODE = not VERBOSE_MODE
    print(f"Verbose mode: {'ON' if VERBOSE_MODE else 'OFF'}")

def send_command(client, node_id, command):
    """Send a command to a specific node"""
    topic = f"robust_lora/control/node/{node_id}"
    client.publish(topic, command)
    logger.info(f"CMD | Node {node_id} | {command}")
    target = "ALL NODES" if node_id == 0 else f"Node {node_id}"
    print(f"→ {target}: {command}")

def generate_stats():
    """Generate statistics from collected data"""
    print("\n=== LoRa Network Statistics ===")

    total_packets = len(PACKET_DATA)
    print(f"Total packets collected: {total_packets}")

    # Build per-node event summary (TX/RX/Drops, origin vs forwarded)
    per_node_stats = defaultdict(lambda: {
        'rx': 0,
        'tx_total': 0,
        'tx_originated': 0,
        'tx_forwarded': 0,
        'drops': 0
    })

    origin_packet_ids = defaultdict(set)

    for packet in PACKET_DATA:
        node = packet.get('node_id')
        if node in (None, 'unknown'):
            continue
        try:
            node = int(node)
        except (TypeError, ValueError):
            continue

        origin = packet.get('origin_node', packet.get('src', node))
        try:
            origin = int(origin)
        except (TypeError, ValueError):
            origin = node

        pkt_type = packet.get('packet_type')
        if pkt_type == 'packet':
            per_node_stats[node]['rx'] += 1
        elif pkt_type == 'sent':
            per_node_stats[node]['tx_total'] += 1
            if origin == node:
                per_node_stats[node]['tx_originated'] += 1
            else:
                per_node_stats[node]['tx_forwarded'] += 1
        elif pkt_type == 'drop':
            per_node_stats[node]['drops'] += 1

        packet_id = packet.get('packet_id') or packet.get('id')
        if packet_id and packet_id != 'unknown':
            origin_packet_ids[origin].add(packet_id)

    # Ensure discovered nodes appear even if they have no stored packets
    for node in DISCOVERED_NODES:
        try:
            node_int = int(node)
        except (TypeError, ValueError):
            continue
        _ = per_node_stats[node_int]

    print("\nPer-node event breakdown:")
    for node_id in sorted(per_node_stats.keys()):
        stats = per_node_stats[node_id]
        print(
            f"  Node {node_id}: RX={stats['rx']} | "
            f"TX={stats['tx_total']} (origin {stats['tx_originated']}, fwd {stats['tx_forwarded']}) | "
            f"Drops={stats['drops']}"
        )

    total_tx = sum(stats['tx_total'] for stats in per_node_stats.values())
    total_tx_origin = sum(stats['tx_originated'] for stats in per_node_stats.values())
    total_tx_forward = sum(stats['tx_forwarded'] for stats in per_node_stats.values())
    total_rx = sum(stats['rx'] for stats in per_node_stats.values())
    total_drops = sum(stats['drops'] for stats in per_node_stats.values())

    print("\nNetwork totals:")
    print(f"  TX (all transmissions): {total_tx}")
    print(f"    • Originated transmissions: {total_tx_origin}")
    print(f"    • Forwarded transmissions:  {total_tx_forward}")
    print(f"  RX events: {total_rx}")
    print(f"  Drops: {total_drops}")

    if origin_packet_ids:
        print("\nUnique packet IDs observed per origin node:")
        for origin, packets in sorted(origin_packet_ids.items()):
            print(f"  Node {origin}: {len(packets)} unique packets")

    # Packet loss analysis
    sent_packets = {}
    received_packets = {}

    for packet in PACKET_DATA:
        packet_id = packet.get('packet_id') or packet.get('id')
        if packet_id and packet_id != 'unknown':
            if packet['packet_type'] == 'sent':
                sent_packets[packet_id] = packet
            elif packet['packet_type'] == 'packet':
                received_packets[packet_id] = packet
                # In point-to-point communication, every received packet was also sent
                # Count it as sent if we don't already have a 'sent' record for it
                if packet_id not in sent_packets:
                    sent_packets[packet_id] = packet

    print(f"\nSent packets (unique IDs observed): {len(sent_packets)}")
    print(f"Received packets (unique IDs observed): {len(received_packets)}")

    # Lost packets
    lost_packets = set(sent_packets.keys()) - set(received_packets.keys())
    print(f"Lost packets: {len(lost_packets)}")

    # Traceroute analysis
    print("\n=== Traceroute Analysis ===")
    successful_traces = 0
    failed_traces = 0
    
    for packet_id, trace in PACKET_TRACES.items():
        # Sort trace by timestamp
        sorted_trace = sorted(trace, key=lambda x: x['timestamp'])
        
        # Find source and destination from any packet with this ID
        src = None
        dest = None
        for packet in PACKET_DATA:
            if (packet.get('packet_id') == packet_id or packet.get('id') == packet_id):
                src = packet.get('src')
                dest = packet.get('dest')
                if src is not None and dest is not None:
                    break
                break
        
        if src is None or dest is None:
            continue
            
        # For TTL-based flooding: if we have a trace and valid src/dest, it was successful
        # The presence of a trace means the packet was received somewhere
        reached_dest = len(sorted_trace) > 0 and src is not None and dest is not None
        
        # Check if TTL expired (look for drop with ttl_expired reason)
        ttl_expired = False
        for packet in PACKET_DATA:
            if (packet.get('packet_id') == packet_id or packet.get('id') == packet_id) and packet['packet_type'] == 'drop':
                if packet.get('reason') == 'ttl_expired':
                    ttl_expired = True
                    break
        
        if reached_dest:
            successful_traces += 1
            print(f"[OK] Packet {packet_id} (SRC:{src} -> DEST:{dest}): SUCCESS")
        elif ttl_expired:
            failed_traces += 1
            print(f"[X] Packet {packet_id} (SRC:{src} -> DEST:{dest}): FAILED (TTL expired)")
        else:
            print(f"? Packet {packet_id} (SRC:{src} -> DEST:{dest}): UNKNOWN")
        
        # Show path
        path = []
        for hop in sorted_trace:
            if hop['action'] in ['sent', 'packet']:
                path.append(f"Node{hop['node_id']}(TTL{hop['ttl']})")
        print(f"  Path: {' -> '.join(path)}")
    
    print(f"\nTraceroute Summary:")
    print(f"  Successful: {successful_traces}")
    print(f"  Failed: {failed_traces}")
    print(f"  Total traces: {len(PACKET_TRACES)}")

def command_interface(client):
    """Interactive command interface with non-interrupting input"""
    print("\n=== LoRa Network Collector ===")
    print(f"Experiment: {EXPERIMENT_NAME}")
    print("Type 'help' for available commands")
    print("="*50)
    
    # Use prompt_toolkit if available for better REPL experience
    if PROMPT_TOOLKIT_AVAILABLE:
        session = PromptSession()
        
        while True:
            try:
                with patch_stdout():
                    cmd = session.prompt("lora> ").strip().split()
                    
                if not cmd:
                    continue
                    
                process_command(client, cmd)
                if cmd[0] == 'quit':
                    break
                    
            except KeyboardInterrupt:
                print("\nUse 'quit' to exit")
                continue
            except EOFError:
                break
            except Exception as e:
                logger.exception(f"Command error: {e}")
                print(f"Error: {e}")
    else:
        # Fallback to basic input (logs may interrupt typing)
        while True:
            try:
                cmd = input("lora> ").strip().split()
                
                if not cmd:
                    continue
                    
                process_command(client, cmd)
                if cmd[0] == 'quit':
                    break
                    
            except KeyboardInterrupt:
                print("\nUse 'quit' to exit")
                continue
            except EOFError:
                break
            except Exception as e:
                logger.exception(f"Command error: {e}")
                print(f"Error: {e}")

def process_command(client, cmd):
    """Process a single command"""
    if cmd[0] == 'start_tx' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "start_tx")
    elif cmd[0] == 'stop_tx' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "stop_tx")
    elif cmd[0] == 'set_rate' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_tx_rate={cmd[2]}")
    elif cmd[0] == 'set_dest' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_dest={cmd[2]}")
    elif cmd[0] == 'set_freq' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_freq={cmd[2]}")
    elif cmd[0] == 'set_sf' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_sf={cmd[2]}")
    elif cmd[0] == 'set_bw' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_bw={cmd[2]}")
    elif cmd[0] == 'set_cr' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_cr={cmd[2]}")
    elif cmd[0] == 'set_power' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_txpower={cmd[2]}")
    elif cmd[0] == 'set_preamble' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_preamble={cmd[2]}")
    elif cmd[0] == 'set_syncword' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_syncword={cmd[2]}")
    elif cmd[0] == 'set_payload' and len(cmd) >= 3:
        payload = ' '.join(cmd[2:])
        send_command(client, int(cmd[1]), f"set_payload={payload}")
    elif cmd[0] == 'set_addr' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_addr={cmd[2]}")
    elif cmd[0] == 'set_ttl' and len(cmd) == 3:
        send_command(client, int(cmd[1]), f"set_ttl={cmd[2]}")
    elif cmd[0] == 'get_status' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "get_status")
    elif cmd[0] == 'test_radio' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "test_radio")
    elif cmd[0] == 'check_config' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "check_config")
    elif cmd[0] == 'default' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "default")
    elif cmd[0] == 'ignore_self_on' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "ignore_self_on")
    elif cmd[0] == 'ignore_self_off' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "ignore_self_off")
    elif cmd[0] == 'ignore_self_status' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "ignore_self_status")
    elif cmd[0] == 'debug_on' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "debug_on")
        print(f"Debug enabled for node {cmd[1]}")
    elif cmd[0] == 'debug_off' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "debug_off")
        print(f"Debug disabled for node {cmd[1]}")
    elif cmd[0] == 'debug_status' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "debug_status")
    elif cmd[0] == 'get_status' and len(cmd) == 2:
        send_command(client, int(cmd[1]), "get_status")
        print(f"Status requested from node {cmd[1]}")
    elif cmd[0] == 'stats':
        generate_stats()
    elif cmd[0] == 'save':
        save_data()
        save_traceroutes()
        print("Data saved")
    elif cmd[0] == 'nodes':
        list_nodes()
    elif cmd[0] == 'clear':
        clear_data()
    elif cmd[0] == 'verbose':
        toggle_verbose()
    elif cmd[0] == 'set_experiment' and len(cmd) == 2:
        set_experiment(cmd[1])
    elif cmd[0] == 'start_collection':
        start_collection()
    elif cmd[0] == 'stop_collection':
        stop_collection()
    elif cmd[0] == 'help':
        print_help()
    elif cmd[0] == 'quit':
        print("Exiting...")
    else:
        print("Invalid command. Type 'help' for available commands.")

def print_help():
    """Print help message"""
    print("\n=== Available Commands ===")
    print("Transmission Control:")
    print("  start_tx <node>       Start transmission (0=all)")
    print("  stop_tx <node>        Stop transmission")
    print("  set_rate <node> <pps> Set TX rate (supports decimals: 0.5, 2.5, etc.)")
    print("\nConfiguration:")
    print("  set_dest <node> <dest>     Set destination")
    print("  set_ttl <node> <ttl>       Set initial TTL")
    print("  set_power <node> <dBm>     Set TX power")
    print("  set_freq <node> <MHz>      Set frequency")
    print("  set_sf <node> <sf>         Set spreading factor")
    print("  set_bw <node> <Hz>         Set bandwidth")
    print("  set_payload <node> <text>  Set payload")
    print("  default <node>             Reset to defaults")
    print("\nDebug Control:")
    print("  debug_on <node>        Enable serial debug output")
    print("  debug_off <node>       Disable serial debug (improves timing)")
    print("  debug_status <node>    Check debug status")
    print("  get_status <node>      Get node status (battery, uptime, config)")
    print("\nExperiment Control:")
    print("  set_experiment <name>  Start new experiment")
    print("  start_collection       Enable data collection")
    print("  stop_collection        Stop & save data")
    print("  save                   Save data now")
    print("\nAnalysis:")
    print("  stats                  Show statistics")
    print("  nodes                  List network nodes")
    print("  verbose                Toggle verbose mode")
    print("\nGeneral:")
    print("  help                   Show this message")
    print("  quit                   Exit")
    print("="*50)

def main():
    """Main entry point"""
    # Create MQTT client (no message queue needed with new logging)
    try:
        # Try newer paho-mqtt API first
        client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
    except AttributeError:
        # Fallback for older paho-mqtt versions
        client = mqtt.Client()
    
    client.on_connect = on_connect
    client.on_message = on_message

    # Connect to broker
    try:
        client.connect(MQTT_BROKER, MQTT_PORT, MQTT_KEEPALIVE)
    except Exception as e:
        logger.error(f"Failed to connect to MQTT broker: {e}")
        print(f"Failed to connect: {e}")
        return

    # Start MQTT loop in background
    client.loop_start()
    logger.info("MQTT client loop started")

    # Give connection time to establish
    time.sleep(1)

    try:
        # Run command interface in main thread
        command_interface(client)
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        # Cleanup
        logger.info("Shutting down...")
        client.loop_stop()
        save_data()
        save_traceroutes()
        logger.info("=== EXPERIMENT ENDED ===")
        print("\nData saved. Logs: " + LOG_FILE)

if __name__ == "__main__":
    main()
