#!/usr/bin/env python3
"""
LoRa Experiment Analysis Tool

Analyzes packet data collected by lora_collector.py.

Usage:
    python analyze_experiment.py experiments/<name>/<name>_<timestamp>
    python analyze_experiment.py experiments/<name>/ --latest
"""

import csv
import sys
import os
import re
import glob
from datetime import datetime
from collections import defaultdict, Counter
import argparse
import json
import re

try:
    import numpy as np
    NUMPY_AVAILABLE = True
except ImportError:
    NUMPY_AVAILABLE = False

try:
    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates
    MATPLOTLIB_AVAILABLE = True
except ImportError:
    MATPLOTLIB_AVAILABLE = False


class ExperimentAnalyzer:
    """Analyzes LoRa experiment data"""
    
    def __init__(self, experiment_path):
        """
        Initialize analyzer with experiment file path (without extension)
        e.g., experiments/capture_test/capture_test_20251007_143022
        """
        self.base_path = experiment_path
        self.experiment_name = os.path.basename(experiment_path)
        self.packets_file = f"{experiment_path}_packets.csv"
        self.traceroutes_file = f"{experiment_path}_traceroutes.csv"
        self.forwarding_file = f"{experiment_path}_forwarding_analysis.csv"
        self.log_file = f"{experiment_path}_log.txt"
        
        # Data structures
        self.packets = []
        self.traceroutes = []
        self.forwarding_analysis = []
        self.log_entries = []
        
        # Analysis results
        self.stats = {}
        self.node_stats = defaultdict(lambda: {
            'sent': 0,
            'received': 0,
            'dropped': 0,
            'forwarded': 0
        })
        self.packet_flows = defaultdict(list)
        
        # Data quality flags
        self.data_issues = []
        
        # Parameter change tracking
        self.parameter_changes = []
        self.config_periods = []
        
    def _get_node_id(self, pkt):
        """
        Get the correct receiving node ID from a packet.
        Prefers receiving_node (always correct) over node_id (may be buggy).
        """
        receiving = pkt.get('receiving_node')
        if receiving is not None and receiving != '':
            try:
                return int(receiving)
            except (ValueError, TypeError):
                pass
        node_id = pkt.get('node_id', 'unknown')
        try:
            return int(node_id)
        except (ValueError, TypeError):
            return node_id
    
    def _is_valid_latency(self, latency_val, max_reasonable_ms=60000):
        """Check if a latency value is valid (not an overflow artifact)."""
        if latency_val is None:
            return False
        try:
            val = int(latency_val)
            if val < 0:
                return False
            if val > max_reasonable_ms:
                return False
            if val > 2147483647:
                return False
            return True
        except (ValueError, TypeError):
            return False
    
    def _detect_data_issues(self):
        """Detect known data quality issues and report them."""
        issues = []
        
        # Check for node_id bug
        node_ids = set()
        receiving_nodes = set()
        for pkt in self.packets:
            if pkt.get('node_id'):
                node_ids.add(pkt.get('node_id'))
            if pkt.get('receiving_node'):
                receiving_nodes.add(pkt.get('receiving_node'))
        
        if len(node_ids) == 1 and len(receiving_nodes) > 1:
            issues.append({
                'type': 'BUGGY_NODE_ID',
                'severity': 'HIGH',
                'message': f"node_id field appears buggy (always {list(node_ids)[0]}). Using receiving_node instead.",
                'workaround': 'Using receiving_node field for node identification'
            })
        
        # Check for latency overflow
        overflow_count = 0
        valid_count = 0
        for pkt in self.packets:
            lat = pkt.get('latency')
            if lat is not None and lat != '':
                if self._is_valid_latency(lat):
                    valid_count += 1
                else:
                    overflow_count += 1
        
        if overflow_count > 0:
            issues.append({
                'type': 'LATENCY_OVERFLOW',
                'severity': 'MEDIUM' if valid_count > 0 else 'HIGH',
                'message': f"{overflow_count} latency values appear to be overflow artifacts. {valid_count} valid values found.",
                'workaround': 'Filtering to valid latency values only'
            })
        
        # Check for missing sent events
        sent_count = len([p for p in self.packets if p.get('packet_type') == 'sent'])
        if sent_count == 0:
            issues.append({
                'type': 'MISSING_SENT_EVENTS',
                'severity': 'MEDIUM',
                'message': "No 'sent' events found in data. Cannot calculate true delivery rate.",
                'workaround': 'Estimating sent count from unique packet_ids'
            })
        
        self.data_issues = issues
        return issues
    
    def _parse_parameter_changes(self):
        """Parse log file to detect parameter changes during the experiment."""
        param_patterns = [
            (r'set_txpower[=:]?\s*(-?\d+)', 'tx_power', 'dBm'),
            (r'set_tx_power[=:]?\s*(-?\d+)', 'tx_power', 'dBm'),
            (r'set_power[=:]?\s*(-?\d+)', 'tx_power', 'dBm'),
            (r'set_sf[=:]?\s*(\d+)', 'spreading_factor', ''),
            (r'set_bw[=:]?\s*(\d+\.?\d*)', 'bandwidth', 'kHz'),
            (r'set_tx_rate[=:]?\s*(\d+\.?\d*)', 'tx_rate', 'pps'),
            (r'set_rate[=:]?\s*(\d+\.?\d*)', 'tx_rate', 'pps'),
            (r'set_ttl[=:]?\s*(\d+)', 'ttl', ''),
            (r'set_dest[=:]?\s*(\d+)', 'destination', ''),
            (r'start_tx', 'transmission', 'START'),
            (r'stop_tx', 'transmission', 'STOP'),
        ]
        
        changes = []
        
        for line in self.log_entries:
            timestamp_match = re.match(r'\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})', line)
            if not timestamp_match:
                continue
            timestamp_str = timestamp_match.group(1)
            
            node_match = re.search(r'Node\s+(\d+)', line)
            node_id = node_match.group(1) if node_match else '0'
            
            for pattern, param_name, unit in param_patterns:
                match = re.search(pattern, line, re.IGNORECASE)
                if match:
                    if len(match.groups()) > 0:
                        value = match.group(1)
                    else:
                        value = unit
                    changes.append({
                        'timestamp': timestamp_str,
                        'node': node_id,
                        'parameter': param_name,
                        'value': value,
                        'unit': unit,
                        'raw_command': line.strip()
                    })
        
        self.parameter_changes = changes
        return changes
    
    def _build_config_periods(self):
        """Build configuration periods based on parameter changes."""
        if not self.parameter_changes:
            self._parse_parameter_changes()
        
        periods = []
        current_config = {}
        last_timestamp = None
        
        for change in self.parameter_changes:
            ts = change['timestamp']
            node = change['node']
            param = change['parameter']
            value = change['value']
            
            if last_timestamp is not None and ts != last_timestamp:
                periods.append({
                    'start': last_timestamp,
                    'end': ts,
                    'config': dict(current_config)
                })
            
            if node not in current_config:
                current_config[node] = {}
            current_config[node][param] = value
            last_timestamp = ts
        
        if last_timestamp is not None:
            periods.append({
                'start': last_timestamp,
                'end': 'END',
                'config': dict(current_config)
            })
        
        self.config_periods = periods
        return periods
    
    def _get_config_period_for_packet(self, pkt):
        """Determine which configuration period a packet belongs to."""
        pkt_timestamp = pkt.get('timestamp', '')
        if not pkt_timestamp:
            return -1
        try:
            pkt_time = pkt_timestamp.replace('T', ' ')[:19]
        except:
            return -1
        
        for i, period in enumerate(self.config_periods):
            if period['end'] == 'END' or pkt_time < period['end']:
                if pkt_time >= period['start']:
                    return i
        return -1
        
    def load_data(self):
        """Load all experiment data files"""
        print(f"Loading experiment data from {self.base_path}...")
        
        found_any = False
        
        if os.path.exists(self.packets_file):
            with open(self.packets_file, 'r') as f:
                reader = csv.DictReader(f)
                self.packets = list(reader)
            print(f"  [OK] Loaded {len(self.packets)} packet events")
            found_any = True
        else:
            print(f"  [X] Packets file not found: {self.packets_file}")
            
        if os.path.exists(self.traceroutes_file):
            with open(self.traceroutes_file, 'r') as f:
                reader = csv.DictReader(f)
                self.traceroutes = list(reader)
            print(f"  [OK] Loaded {len(self.traceroutes)} traceroutes")
            found_any = True
        else:
            print(f"  [X] Traceroutes file not found: {self.traceroutes_file}")
            
        if os.path.exists(self.forwarding_file):
            with open(self.forwarding_file, 'r') as f:
                reader = csv.DictReader(f)
                self.forwarding_analysis = list(reader)
            print(f"  [OK] Loaded {len(self.forwarding_analysis)} forwarding analysis entries")
            found_any = True
        else:
            print(f"  [X] Forwarding analysis file not found: {self.forwarding_file}")
            
        if os.path.exists(self.log_file):
            with open(self.log_file, 'r') as f:
                self.log_entries = f.readlines()
            print(f"  [OK] Loaded {len(self.log_entries)} log lines")
            found_any = True
        else:
            print(f"  [X] Log file not found: {self.log_file}")
        
        if not found_any:
            if os.path.isdir(self.base_path):
                print(f"\nHint: '{self.base_path}' is a directory.")
                print(f"   Try: python analyze_experiment.py {self.base_path} --latest")
                csv_files = [f for f in os.listdir(self.base_path) if f.endswith('_packets.csv')]
                if csv_files:
                    csv_files.sort(reverse=True)
                    print(f"\n   Available experiments:")
                    for f in csv_files[:5]:
                        base = f.replace('_packets.csv', '')
                        full_path = os.path.join(self.base_path, base)
                        print(f"     - python analyze_experiment.py {full_path}")
            
        return found_any
            
    def analyze_packet_metrics(self):
        """Analyze packet-level metrics including RSSI/SNR if available"""
        print("\n=== Analyzing Packet Metrics ===")
        
        # Organize packets by ID for flow analysis
        for pkt in self.packets:
            pkt_id = pkt.get('packet_id', 'unknown')
            if pkt_id != 'unknown' and pkt_id != '':
                self.packet_flows[pkt_id].append(pkt)
                
        # Per-node statistics
        rssi_values = []
        snr_values = []
        
        for pkt in self.packets:
            node_id = self._get_node_id(pkt)
            pkt_type = pkt.get('packet_type', 'unknown')
            
            if pkt_type == 'sent':
                self.node_stats[node_id]['sent'] += 1
            elif pkt_type == 'packet':
                self.node_stats[node_id]['received'] += 1
                if 'rssi' in pkt and pkt['rssi']:
                    try:
                        rssi_values.append(float(pkt['rssi']))
                    except (ValueError, TypeError):
                        pass
                if 'snr' in pkt and pkt['snr']:
                    try:
                        snr_values.append(float(pkt['snr']))
                    except (ValueError, TypeError):
                        pass
            elif pkt_type == 'drop':
                self.node_stats[node_id]['dropped'] += 1
                if 'rssi' in pkt and pkt['rssi']:
                    try:
                        rssi_values.append(float(pkt['rssi']))
                    except (ValueError, TypeError):
                        pass
                if 'snr' in pkt and pkt['snr']:
                    try:
                        snr_values.append(float(pkt['snr']))
                    except (ValueError, TypeError):
                        pass
        
        # Calculate overall stats
        total_sent = sum(s['sent'] for s in self.node_stats.values())
        total_received = sum(s['received'] for s in self.node_stats.values())
        total_dropped = sum(s['dropped'] for s in self.node_stats.values())
        
        unique_packets = len(self.packet_flows)
        if total_sent == 0:
            print(f"  Note: No 'sent' events found. Estimating from {unique_packets} unique packet IDs")
            total_sent = unique_packets
        
        self.stats['total_sent'] = total_sent
        self.stats['total_received'] = total_received
        self.stats['total_dropped'] = total_dropped
        self.stats['total_packets'] = len(self.packets)
        self.stats['unique_packets'] = unique_packets
        
        print(f"  Total unique packets sent: {total_sent}")
        print(f"  Total packet receptions: {total_received}")
        
        if total_sent > 0:
            replication = total_received / total_sent if total_sent > 0 else 0
            print(f"  Average replication factor: {replication:.2f}x (packets forwarded/rebroadcast)")
            
            # Actual delivery rate
            unique_packets_set = set(self.packet_flows.keys())
            delivered = 0
            for pkt_id, events in self.packet_flows.items():
                for evt in events:
                    if evt.get('packet_type') == 'packet':
                        dest = evt.get('dest')
                        receiving = self._get_node_id(evt)
                        if dest and str(receiving) == str(dest):
                            delivered += 1
                            break
            
            delivery_rate = delivered / len(unique_packets_set) * 100 if unique_packets_set else 0
            print(f"  Actual delivery rate: {delivery_rate:.2f}% ({delivered}/{len(unique_packets_set)} reached destination)")
            self.stats['delivery_rate'] = delivery_rate
            self.stats['packet_delivery_ratio'] = delivery_rate
            self.stats['packets_delivered'] = delivered
        
        if rssi_values:
            self.stats['rssi_values'] = rssi_values
            self.stats['rssi_mean'] = sum(rssi_values) / len(rssi_values)
            print(f"\n  Average RSSI: {self.stats['rssi_mean']:.2f} dBm")
            
        if snr_values:
            self.stats['snr_values'] = snr_values
            self.stats['snr_mean'] = sum(snr_values) / len(snr_values)
            print(f"\n  Average SNR: {self.stats['snr_mean']:.2f} dB")
        
        # Calculate experiment duration from packet timestamps
        timestamps = []
        for pkt in self.packets:
            time_val = pkt.get('time') or pkt.get('ntp_time')
            if time_val:
                try:
                    timestamps.append(int(time_val))
                except (ValueError, TypeError):
                    pass
        
        if timestamps:
            duration_ms = max(timestamps) - min(timestamps)
            duration_seconds = duration_ms / 1000.0
            self.stats['duration_seconds'] = duration_seconds
            self.stats['duration_ms'] = duration_ms
            if duration_seconds > 0:
                self.stats['packets_per_second'] = len(self.packets) / duration_seconds

    def analyze_timing(self):
        """Analyze timing characteristics"""
        print("\n=== Analyzing Timing Characteristics ===")
        
        latencies = []
        overflow_count = 0
        source_only_latencies = []
        
        for pkt_id, events in self.packet_flows.items():
            for event in events:
                if event['packet_type'] in ['packet', 'drop'] and 'latency' in event:
                    try:
                        latency_val = int(event['latency'])
                        if self._is_valid_latency(latency_val):
                            latencies.append(latency_val)
                            src = event.get('src')
                            receiving_node = self._get_node_id(event)
                            if event['packet_type'] == 'drop' and src is not None:
                                try:
                                    if int(src) == int(receiving_node):
                                        source_only_latencies.append(latency_val)
                                except (ValueError, TypeError):
                                    pass
                        else:
                            overflow_count += 1
                    except (ValueError, KeyError):
                        pass
            
            sent_time = None
            recv_times = []
            for event in events:
                ntp_time = event.get('time', '')
                if ntp_time and ntp_time != '':
                    try:
                        ntp_ms = int(ntp_time)
                        if event['packet_type'] == 'sent':
                            sent_time = ntp_ms
                        elif event['packet_type'] == 'packet':
                            recv_times.append(ntp_ms)
                    except ValueError:
                        pass
                        
            if sent_time and recv_times:
                for recv_time in recv_times:
                    latency = recv_time - sent_time
                    if self._is_valid_latency(latency):
                        latencies.append(latency)
        
        if overflow_count > 0:
            print(f"  [!] Filtered {overflow_count} latency values (integer overflow from clock skew)")
                        
        if latencies:
            if NUMPY_AVAILABLE:
                self.stats['latency_mean'] = np.mean(latencies)
                self.stats['latency_std'] = np.std(latencies)
                self.stats['latency_min'] = np.min(latencies)
                self.stats['latency_max'] = np.max(latencies)
                self.stats['latency_median'] = np.median(latencies)
                
                print(f"  Latency stats (ms) - from {len(latencies)} valid samples:")
                print(f"    Mean: {self.stats['latency_mean']:.2f}")
                print(f"    Std Dev: {self.stats['latency_std']:.2f}")
                print(f"    Min: {self.stats['latency_min']:.2f}")
                print(f"    Max: {self.stats['latency_max']:.2f}")
                print(f"    Median: {self.stats['latency_median']:.2f}")
            else:
                avg_latency = sum(latencies) / len(latencies)
                self.stats['latency_mean'] = avg_latency
                print(f"  Average latency: {avg_latency:.2f} ms (from {len(latencies)} samples)")
                
            if source_only_latencies:
                avg_source = sum(source_only_latencies) / len(source_only_latencies)
                self.stats['source_node_latency_mean'] = avg_source
                print(f"  Source-node latency (most reliable): {avg_source:.2f} ms ({len(source_only_latencies)} samples)")
        else:
            print("  No valid timing data available (all values filtered or missing)")
            
    def detect_collisions(self):
        """Detect potential packet collisions (concurrent transmissions)"""
        print("\n=== Detecting Collisions ===")
        
        sent_events = [p for p in self.packets if p['packet_type'] == 'sent']
        
        timed_events = []
        for event in sent_events:
            ntp_time = event.get('time', '')
            if ntp_time and ntp_time != '':
                try:
                    timed_events.append((int(ntp_time), event))
                except ValueError:
                    pass
                    
        timed_events.sort(key=lambda x: x[0])
        
        collision_window = 100
        collisions = []
        
        for i in range(len(timed_events) - 1):
            t1, evt1 = timed_events[i]
            for j in range(i + 1, len(timed_events)):
                t2, evt2 = timed_events[j]
                if t2 - t1 > collision_window:
                    break
                collisions.append({
                    'time': t1,
                    'delta_ms': t2 - t1,
                    'node1': evt1.get('node_id'),
                    'node2': evt2.get('node_id'),
                    'packet_id1': evt1.get('packet_id'),
                    'packet_id2': evt2.get('packet_id')
                })
                
        self.stats['collision_count'] = len(collisions)
        self.stats['collisions'] = collisions
        
        print(f"  Detected {len(collisions)} potential collisions (within {collision_window}ms)")
        
        if collisions and len(collisions) <= 10:
            print("  Collision details:")
            for col in collisions[:10]:
                print(f"    Node{col['node1']} & Node{col['node2']}: Delta={col['delta_ms']}ms")
                
    def analyze_traceroutes(self):
        """Analyze routing paths"""
        print("\n=== Analyzing Routing Paths ===")
        
        if not self.traceroutes:
            print("  No traceroute file data available")
            self._reconstruct_paths_from_packets()
            return
        
        paths_valid = True
        sample_paths = [tr.get('path', '') for tr in self.traceroutes[:5] if tr.get('path')]
        if sample_paths:
            nodes_in_paths = set()
            for path in sample_paths:
                matches = re.findall(r'Node(\d+)', path)
                nodes_in_paths.update(matches)
            
            if len(nodes_in_paths) <= 1:
                paths_valid = False
                print("  [!] Traceroute paths appear buggy (single node repeated)")
                print("     Reconstructing paths from packet data...")
                self._reconstruct_paths_from_packets()
            
        status_counts = Counter(tr['status'] for tr in self.traceroutes)
        
        print(f"  Total routes: {len(self.traceroutes)}")
        for status, count in status_counts.items():
            print(f"    {status}: {count}")
            
        hop_counts = []
        for tr in self.traceroutes:
            hops = tr.get('hops', '')
            if hops and hops != '':
                try:
                    hop_counts.append(int(hops))
                except ValueError:
                    pass
                    
        if hop_counts:
            if NUMPY_AVAILABLE:
                print(f"  Hop count stats:")
                print(f"    Mean: {np.mean(hop_counts):.2f}")
                print(f"    Min: {np.min(hop_counts)}")
                print(f"    Max: {np.max(hop_counts)}")
            else:
                avg_hops = sum(hop_counts) / len(hop_counts)
                print(f"  Average hops: {avg_hops:.2f}")
    
    def _reconstruct_paths_from_packets(self):
        """Reconstruct packet paths from raw packet data using receiving_node field."""
        print("\n  Reconstructing paths from packet data...")
        
        packet_journeys = defaultdict(list)
        
        for pkt in self.packets:
            pkt_id = pkt.get('packet_id')
            if not pkt_id:
                continue
                
            receiving_node = self._get_node_id(pkt)
            ttl = pkt.get('ttl')
            src = pkt.get('src')
            dest = pkt.get('dest')
            pkt_type = pkt.get('packet_type')
            timestamp = pkt.get('timestamp', '')
            
            try:
                ttl = int(ttl) if ttl else None
            except (ValueError, TypeError):
                ttl = None
            
            packet_journeys[pkt_id].append({
                'receiving_node': receiving_node,
                'ttl': ttl,
                'src': src,
                'dest': dest,
                'type': pkt_type,
                'timestamp': timestamp
            })
        
        reconstructed_paths = []
        successful = 0
        failed_ttl = 0
        
        for pkt_id, events in packet_journeys.items():
            if not events:
                continue
            
            src = events[0].get('src')
            dest = events[0].get('dest')
            
            hop_map = {}
            for evt in events:
                key = (evt['receiving_node'], evt['ttl'])
                if key not in hop_map:
                    hop_map[key] = evt
            
            sorted_hops = sorted(hop_map.items(), key=lambda x: (x[0][1] or 0), reverse=True)
            
            path_nodes = []
            for (node, ttl), evt in sorted_hops:
                if node not in path_nodes:
                    path_nodes.append(node)
            
            reached_dest = any(
                int(evt['receiving_node']) == int(dest) 
                for evt in events 
                if evt.get('type') == 'packet'
            ) if dest else False
            
            ttl_expired = any(evt.get('type') == 'drop' for evt in events)
            
            if reached_dest:
                status = 'SUCCESS'
                successful += 1
            elif ttl_expired:
                status = 'FAILED_TTL'
                failed_ttl += 1
            else:
                status = 'UNKNOWN'
            
            path_str = ' -> '.join(f"Node{n}" for n in path_nodes)
            
            reconstructed_paths.append({
                'packet_id': pkt_id,
                'src': src,
                'dest': dest,
                'status': status,
                'path': path_str,
                'hops': len(path_nodes) - 1,
                'nodes_visited': len(set(path_nodes))
            })
        
        total = len(reconstructed_paths)
        print(f"  Reconstructed {total} packet journeys:")
        print(f"    Unique nodes visited: {len(set(n for p in reconstructed_paths for n in str(p['path']).split(' -> ')))}")
        
        self.stats['reconstructed_paths'] = reconstructed_paths
        
        if reconstructed_paths:
            print(f"\n  Sample reconstructed paths:")
            for path in reconstructed_paths[:5]:
                print(f"    PKT {path['packet_id']}: {path['path']} [{path['status']}]")
                
    def analyze_per_node_performance(self):
        """Analyze performance metrics per node"""
        print("\n=== Per-Node Performance ===")
        
        for node_id, stats in sorted(self.node_stats.items()):
            print(f"\nNode {node_id}:")
            print(f"  Sent: {stats['sent']}")
            print(f"  Received: {stats['received']}")
            print(f"  Dropped: {stats['dropped']}")
            
            if stats['sent'] > 0:
                node_packets = [p for p in self.packets 
                              if p.get('src') == node_id and p['packet_type'] == 'packet']
                delivery_rate = len(node_packets) / stats['sent'] * 100
                print(f"  Delivery rate: {delivery_rate:.2f}%")
    
    def analyze_parameter_changes(self):
        """Analyze and report parameter changes during the experiment."""
        print("\n=== Parameter Changes During Experiment ===")
        
        changes = self._parse_parameter_changes()
        
        if not changes:
            print("  [OK] No parameter changes detected - experiment used constant configuration")
            self.stats['parameter_changes'] = 0
            return
        
        print(f"  [!] {len(changes)} parameter changes detected!")
        print(f"     This may affect experiment validity if not intended.\n")
        
        by_param = {}
        for change in changes:
            param = change['parameter']
            if param not in by_param:
                by_param[param] = []
            by_param[param].append(change)
        
        print("  Changes by parameter:")
        for param, param_changes in sorted(by_param.items()):
            print(f"\n    {param}:")
            for c in param_changes:
                node_str = f"Node {c['node']}" if c['node'] != '0' else "All nodes"
                unit_str = f" {c['unit']}" if c['unit'] and c['unit'] not in ['START', 'STOP'] else ''
                print(f"      [{c['timestamp']}] {node_str}: {c['value']}{unit_str}")
        
        periods = self._build_config_periods()
        
        if len(periods) > 1:
            print(f"\n  Configuration periods detected: {len(periods)}")
            print("  Consider analyzing each period separately for valid results.")
            
            period_counts = [0] * len(periods)
            for pkt in self.packets:
                period_idx = self._get_config_period_for_packet(pkt)
                if 0 <= period_idx < len(periods):
                    period_counts[period_idx] += 1
            
            print("\n  Packets per configuration period:")
            for i, (period, count) in enumerate(zip(periods, period_counts)):
                print(f"    Period {i+1} ({period['start']} to {period['end']}): {count} packets")
        
        self.stats['parameter_changes'] = len(changes)
        self.stats['config_periods'] = len(periods)
    
    def analyze_capture_effect_evidence(self):
        """Comprehensive Capture Effect analysis."""
        print("\n" + "="*70)
        print("CAPTURE EFFECT EVIDENCE ANALYSIS")
        print("="*70)
        print("\nResearch Question: Can the Capture Effect be used as a routing primitive?")
        print("-"*70)
        
        evidence = {
            'supports_capture_effect': [],
            'against_capture_effect': [],
            'inconclusive': []
        }
        
        # Analysis 1: RSSI Distribution by Success/Failure
        print("\n[1] RSSI vs Delivery Outcome Analysis")
        print("-"*50)
        
        successful_rssi = []
        dropped_rssi = []
        
        for pkt in self.packets:
            rssi = pkt.get('rssi')
            pkt_type = pkt.get('packet_type')
            if rssi and rssi != '':
                try:
                    rssi_val = float(rssi)
                    if pkt_type == 'packet':
                        successful_rssi.append(rssi_val)
                    elif pkt_type == 'drop':
                        dropped_rssi.append(rssi_val)
                except (ValueError, TypeError):
                    pass
        
        if successful_rssi and dropped_rssi:
            avg_success_rssi = sum(successful_rssi) / len(successful_rssi)
            avg_drop_rssi = sum(dropped_rssi) / len(dropped_rssi)
            rssi_diff = avg_success_rssi - avg_drop_rssi
            
            print(f"  Successfully delivered packets:")
            print(f"    Count: {len(successful_rssi)}")
            print(f"    Mean RSSI: {avg_success_rssi:.1f} dBm")
            print(f"    Range: {min(successful_rssi):.1f} to {max(successful_rssi):.1f} dBm")
            
            print(f"\n  Dropped packets (TTL expired):")
            print(f"    Count: {len(dropped_rssi)}")
            print(f"    Mean RSSI: {avg_drop_rssi:.1f} dBm")
            print(f"    Range: {min(dropped_rssi):.1f} to {max(dropped_rssi):.1f} dBm")
            
            print(f"\n  RSSI Difference: {rssi_diff:+.1f} dB (delivered - dropped)")
            
            if rssi_diff > 3:
                evidence['supports_capture_effect'].append(
                    f"Delivered packets have {rssi_diff:.1f}dB stronger signal than dropped packets"
                )
                print(f"  --> SUPPORTS Capture Effect: Stronger signals correlate with delivery")
            elif rssi_diff < -3:
                evidence['against_capture_effect'].append(
                    f"Dropped packets have {-rssi_diff:.1f}dB stronger signal - unexpected"
                )
                print(f"  --> CONTRADICTS Capture Effect theory (unexpected result)")
            else:
                evidence['inconclusive'].append(
                    f"RSSI difference is minimal ({rssi_diff:.1f}dB)"
                )
                print(f"  --> INCONCLUSIVE: RSSI difference too small to draw conclusions")
        else:
            print("  [!] Insufficient data for RSSI comparison")
            evidence['inconclusive'].append("Insufficient RSSI data for comparison")
        
        # Analysis 2: Multi-Receiver Scenarios
        print("\n[2] Multi-Receiver Competition Analysis")
        print("-"*50)
        
        packets_by_id = {}
        for pkt in self.packets:
            pkt_id = pkt.get('packet_id')
            if pkt_id and pkt.get('packet_type') == 'packet':
                if pkt_id not in packets_by_id:
                    packets_by_id[pkt_id] = []
                receiving_node = self._get_node_id(pkt)
                rssi = pkt.get('rssi')
                snr = pkt.get('snr')
                ttl = pkt.get('ttl')
                
                # Safe parsing with error handling for corrupted data
                try:
                    rssi_val = float(rssi) if rssi and rssi != '' else None
                except (ValueError, TypeError):
                    rssi_val = None
                try:
                    snr_val = float(snr) if snr and snr != '' else None
                except (ValueError, TypeError):
                    snr_val = None
                try:
                    ttl_val = int(ttl) if ttl and str(ttl).isdigit() else None
                except (ValueError, TypeError):
                    ttl_val = None
                    
                packets_by_id[pkt_id].append({
                    'node': receiving_node,
                    'rssi': rssi_val,
                    'snr': snr_val,
                    'ttl': ttl_val
                })
        
        multi_receiver_packets = {k: v for k, v in packets_by_id.items() if len(v) > 1}
        
        print(f"  Total unique packets: {len(packets_by_id)}")
        print(f"  Packets received by multiple nodes: {len(multi_receiver_packets)}")
        
        if multi_receiver_packets:
            rssi_spreads = []
            
            for pkt_id, receivers in multi_receiver_packets.items():
                ttl_groups = {}
                for rx in receivers:
                    ttl = rx['ttl']
                    if ttl not in ttl_groups:
                        ttl_groups[ttl] = []
                    if rx['rssi'] is not None:
                        ttl_groups[ttl].append(rx)
                
                for ttl, group in ttl_groups.items():
                    if len(group) >= 2:
                        sorted_group = sorted(group, key=lambda x: x['rssi'] or -200, reverse=True)
                        rssi_vals = [r['rssi'] for r in sorted_group if r['rssi'] is not None]
                        if len(rssi_vals) >= 2:
                            spread = max(rssi_vals) - min(rssi_vals)
                            rssi_spreads.append(spread)
            
            if rssi_spreads:
                avg_spread = sum(rssi_spreads) / len(rssi_spreads)
                print(f"\n  RSSI spread when multiple nodes receive same packet:")
                print(f"    Average spread: {avg_spread:.1f} dB")
                print(f"    Max spread: {max(rssi_spreads):.1f} dB")
                print(f"    Min spread: {min(rssi_spreads):.1f} dB")
                
                if avg_spread > 6:
                    evidence['supports_capture_effect'].append(
                        f"Average RSSI spread of {avg_spread:.1f}dB between competing receivers provides opportunity for Capture Effect"
                    )
                    print(f"  --> SUPPORTS: Significant RSSI variation ({avg_spread:.1f}dB) enables Capture Effect")
                elif avg_spread > 3:
                    evidence['inconclusive'].append(
                        f"Moderate RSSI spread ({avg_spread:.1f}dB) may or may not enable Capture Effect"
                    )
                    print(f"  --> MODERATE: {avg_spread:.1f}dB spread may enable Capture Effect in some cases")
                else:
                    evidence['against_capture_effect'].append(
                        f"Low RSSI spread ({avg_spread:.1f}dB) - signals too similar for reliable Capture Effect"
                    )
                    print(f"  --> WEAK EVIDENCE: {avg_spread:.1f}dB spread may be insufficient")
                    
                self.stats['multi_receiver_rssi_spread_avg'] = avg_spread
                self.stats['multi_receiver_packets'] = len(multi_receiver_packets)
        
        # Analysis 3: Per-Node RSSI Ranking
        print("\n[3] Node Signal Strength Ranking")
        print("-"*50)
        
        node_rssi = {}
        for pkt in self.packets:
            node = self._get_node_id(pkt)
            rssi = pkt.get('rssi')
            if rssi and rssi != '':
                try:
                    if node not in node_rssi:
                        node_rssi[node] = []
                    node_rssi[node].append(float(rssi))
                except (ValueError, TypeError):
                    pass
        
        if node_rssi:
            print("  Average RSSI per receiving node:")
            node_rankings = []
            for node, rssi_list in sorted(node_rssi.items()):
                avg = sum(rssi_list) / len(rssi_list)
                node_rankings.append((node, avg, len(rssi_list)))
                print(f"    Node {node}: {avg:.1f} dBm (n={len(rssi_list)})")
            
            if len(node_rankings) >= 2:
                node_rankings.sort(key=lambda x: x[1], reverse=True)
                best = node_rankings[0]
                worst = node_rankings[-1]
                ranking_spread = best[1] - worst[1]
                
                print(f"\n  Node ranking spread: {ranking_spread:.1f} dB")
                print(f"    Strongest: Node {best[0]} ({best[1]:.1f} dBm)")
                print(f"    Weakest: Node {worst[0]} ({worst[1]:.1f} dBm)")
                
                if ranking_spread > 10:
                    evidence['supports_capture_effect'].append(
                        f"Clear node hierarchy with {ranking_spread:.1f}dB spread enables predictable Capture Effect routing"
                    )
                    print(f"  --> SUPPORTS: Clear signal hierarchy for Capture Effect routing")
        
        # Analysis 4: SNR Distribution
        print("\n[4] SNR Analysis (Signal Quality & Interference)")
        print("-"*50)
        
        snr_values = []
        snr_delivered = []
        snr_dropped = []
        for pkt in self.packets:
            snr = pkt.get('snr')
            pkt_type = pkt.get('packet_type')
            if snr and snr != '':
                try:
                    snr_val = float(snr)
                    snr_values.append(snr_val)
                    if pkt_type == 'packet':
                        snr_delivered.append(snr_val)
                    elif pkt_type == 'drop':
                        snr_dropped.append(snr_val)
                except (ValueError, TypeError):
                    pass
        
        if snr_values:
            avg_snr = sum(snr_values) / len(snr_values)
            positive_snr = sum(1 for s in snr_values if s > 0)
            negative_snr = len(snr_values) - positive_snr
            
            print(f"  Average SNR: {avg_snr:.1f} dB")
            print(f"  Range: {min(snr_values):.1f} to {max(snr_values):.1f} dB")
            print(f"  Positive SNR: {positive_snr} ({positive_snr/len(snr_values)*100:.1f}%)")
            print(f"  Negative SNR: {negative_snr} ({negative_snr/len(snr_values)*100:.1f}%)")
            
            # Key insight: Negative SNR with successful decode = Capture Effect!
            # LoRa can decode down to -20dB SNR. Negative SNR means the "noise floor"
            # (which includes interfering signals) is higher than the target signal,
            # yet LoRa still decoded it - this IS the Capture Effect in action.
            
            if negative_snr > 0 and snr_delivered:
                neg_snr_delivered = sum(1 for s in snr_delivered if s < 0)
                neg_snr_pct = neg_snr_delivered / len(snr_delivered) * 100 if snr_delivered else 0
                
                print(f"\n  Packets decoded with negative SNR: {neg_snr_delivered} ({neg_snr_pct:.1f}%)")
                print(f"  --> This indicates successful decoding despite interference!")
                
                if neg_snr_pct > 30:
                    evidence['supports_capture_effect'].append(
                        f"{neg_snr_pct:.0f}% of delivered packets decoded at negative SNR - "
                        f"demonstrates Capture Effect overcoming interference"
                    )
                    print(f"  --> SUPPORTS: High rate of negative-SNR decodes shows Capture Effect working")
                elif neg_snr_pct > 10:
                    evidence['supports_capture_effect'].append(
                        f"{neg_snr_pct:.0f}% of packets decoded at negative SNR shows some Capture Effect activity"
                    )
                    print(f"  --> SUPPORTS: Moderate negative-SNR decoding indicates Capture Effect")
            
            # Compare SNR between delivered and dropped
            if snr_delivered and snr_dropped:
                avg_snr_delivered = sum(snr_delivered) / len(snr_delivered)
                avg_snr_dropped = sum(snr_dropped) / len(snr_dropped)
                snr_diff = avg_snr_delivered - avg_snr_dropped
                
                print(f"\n  Delivered avg SNR: {avg_snr_delivered:.1f} dB")
                print(f"  Dropped avg SNR: {avg_snr_dropped:.1f} dB")
                print(f"  SNR advantage of delivered: {snr_diff:+.1f} dB")
        
        # Summary
        print("\n" + "="*70)
        print("CAPTURE EFFECT EVIDENCE SUMMARY")
        print("="*70)
        
        print(f"\n[OK] Evidence SUPPORTING Capture Effect as routing primitive:")
        if evidence['supports_capture_effect']:
            for item in evidence['supports_capture_effect']:
                print(f"    * {item}")
        else:
            print("    (No supporting evidence found)")
        
        print(f"\n[X] Evidence AGAINST Capture Effect as routing primitive:")
        if evidence['against_capture_effect']:
            for item in evidence['against_capture_effect']:
                print(f"    * {item}")
        else:
            print("    (No contradicting evidence found)")
        
        print(f"\n[?] INCONCLUSIVE findings:")
        if evidence['inconclusive']:
            for item in evidence['inconclusive']:
                print(f"    * {item}")
        else:
            print("    (None)")
        
        print("\n" + "-"*70)
        supports = len(evidence['supports_capture_effect'])
        against = len(evidence['against_capture_effect'])
        
        if supports > against and supports >= 2:
            print("OVERALL: Data SUPPORTS using Capture Effect for routing")
            print("         Multiple indicators suggest signal strength differences are")
            print("         sufficient for predictable Capture Effect behavior.")
            self.stats['capture_effect_verdict'] = 'SUPPORTS'
        elif against > supports:
            print("OVERALL: Data suggests Capture Effect may NOT be reliable for routing")
            print("         Signal conditions may not provide sufficient differentiation.")
            self.stats['capture_effect_verdict'] = 'DOES_NOT_SUPPORT'
        else:
            print("OVERALL: INCONCLUSIVE - More data or controlled experiments needed")
            print("         Consider experiments with:")
            print("         - Variable TX power levels")
            print("         - Different node placements")
            print("         - Higher traffic rates to induce more collisions")
            self.stats['capture_effect_verdict'] = 'INCONCLUSIVE'
        
        print("-"*70)
        self.stats['capture_effect_evidence'] = evidence
    
    def analyze_forwarding_winners(self):
        """Analyze which nodes 'won' forwarding competitions."""
        print("\n" + "="*60)
        print("FORWARDING COMPETITION ANALYSIS")
        print("="*60)
        
        packets_by_id = {}
        for pkt in self.packets:
            pkt_id = pkt.get('packet_id')
            pkt_type = pkt.get('packet_type')
            if pkt_id and pkt_type == 'packet':
                if pkt_id not in packets_by_id:
                    packets_by_id[pkt_id] = []
                packets_by_id[pkt_id].append(pkt)
        
        forwarding_wins = {}
        rssi_at_forward = []
        
        for pkt_id, pkts in packets_by_id.items():
            ttl_groups = {}
            for pkt in pkts:
                ttl = pkt.get('ttl')
                if ttl is not None:
                    if ttl not in ttl_groups:
                        ttl_groups[ttl] = []
                    ttl_groups[ttl].append(pkt)
            
            for ttl, group in ttl_groups.items():
                if len(group) > 1:
                    valid = [p for p in group if p.get('rssi')]
                    if len(valid) >= 2:
                        sorted_by_rssi = sorted(valid, 
                            key=lambda x: float(x.get('rssi', -200)), 
                            reverse=True)
                        
                        winner = sorted_by_rssi[0]
                        winner_node = self._get_node_id(winner)
                        winner_rssi = float(winner.get('rssi'))
                        
                        if winner_node not in forwarding_wins:
                            forwarding_wins[winner_node] = 0
                        forwarding_wins[winner_node] += 1
                        rssi_at_forward.append(winner_rssi)
        
        if forwarding_wins:
            print(f"\nForwarding 'wins' by node (highest RSSI in competition):")
            for node, wins in sorted(forwarding_wins.items(), key=lambda x: x[1], reverse=True):
                print(f"  Node {node}: {wins} wins")
            
            if rssi_at_forward:
                avg_winning_rssi = sum(rssi_at_forward) / len(rssi_at_forward)
                print(f"\nAverage RSSI of winning node: {avg_winning_rssi:.1f} dBm")
                
            self.stats['forwarding_competitions'] = sum(forwarding_wins.values())
            self.stats['forwarding_winners'] = forwarding_wins
        else:
            print("\nNo multi-receiver competitions detected.")
            print("(This may indicate single-path topology or insufficient traffic)")
    
    def extract_experiment_config(self):
        """Extract experiment configuration from log file."""
        config = {
            'experiment_name': self.experiment_name,
            'log_file': None,
            'commands_sent': [],
            'nodes_discovered': set(),
            'start_time': None,
            'end_time': None
        }
        
        log_pattern = os.path.join(self.base_path, '*_log.txt')
        log_files = glob.glob(log_pattern)
        
        if not log_files:
            parent_dir = os.path.dirname(self.base_path)
            log_pattern = os.path.join(parent_dir, '*_log.txt')
            log_files = glob.glob(log_pattern)
        
        if log_files:
            log_file = log_files[0]
            config['log_file'] = log_file
            
            try:
                with open(log_file, 'r', encoding='utf-8', errors='replace') as f:
                    for line in f:
                        if 'Command sent' in line or '[CMD]' in line:
                            config['commands_sent'].append(line.strip())
                        
                        if 'Discovered node' in line or 'Node ' in line:
                            match = re.search(r'[Nn]ode\s*(\d+)', line)
                            if match:
                                config['nodes_discovered'].add(int(match.group(1)))
                        
                        if config['start_time'] is None:
                            ts_match = re.match(r'\[?(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})', line)
                            if ts_match:
                                config['start_time'] = ts_match.group(1)
                        
                        ts_match = re.match(r'\[?(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})', line)
                        if ts_match:
                            config['end_time'] = ts_match.group(1)
                            
            except Exception as e:
                print(f"[!] Error reading log file: {e}")
        
        config['nodes_discovered'] = sorted(config['nodes_discovered'])
        return config
    
    def generate_report(self, output_path=None):
        """Generate a summary report."""
        if output_path is None:
            output_path = f"{self.base_path}_analysis_summary.txt"
        
        lines = []
        lines.append("="*70)
        lines.append("LORA MESH EXPERIMENT ANALYSIS REPORT")
        lines.append("="*70)
        lines.append(f"\nExperiment: {self.experiment_name}")
        lines.append(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        lines.append("")
        
        lines.append("-"*50)
        lines.append("DATA QUALITY")
        lines.append("-"*50)
        issues = self.stats.get('data_issues', {})
        if issues.get('has_latency_overflow'):
            lines.append("[!] Latency overflow detected - cross-node latencies filtered")
        if issues.get('has_node_id_mismatch'):
            lines.append("[!] node_id field unreliable - using receiving_node instead")
        if issues.get('missing_sent_events'):
            lines.append("[!] Missing 'sent' events - using unique packet_ids for estimates")
        if not any(issues.values()):
            lines.append("[OK] No data quality issues detected")
        lines.append("")
        
        lines.append("-"*50)
        lines.append("PACKET METRICS")
        lines.append("-"*50)
        lines.append(f"Total packet events: {self.stats.get('total_packets', 0)}")
        lines.append(f"Unique packets: {self.stats.get('unique_packets', 0)}")
        lines.append(f"Received events: {self.stats.get('received_count', 0)}")
        lines.append(f"Dropped (TTL expired): {self.stats.get('dropped_count', 0)}")
        lines.append(f"Estimated sent: {self.stats.get('sent_count', 0)}")
        
        pdr = self.stats.get('packet_delivery_ratio')
        if pdr is not None:
            lines.append(f"Packet Delivery Ratio: {pdr:.1f}%")
        lines.append("")
        
        lines.append("-"*50)
        lines.append("TIMING")
        lines.append("-"*50)
        lines.append(f"Duration: {self.stats.get('duration_seconds', 0):.1f} seconds")
        lines.append(f"Packet rate: {self.stats.get('packets_per_second', 0):.2f} pps")
        avg_lat = self.stats.get('avg_latency')
        if avg_lat:
            lines.append(f"Average valid latency: {avg_lat:.1f} ms")
        lines.append("")
        
        lines.append("-"*50)
        lines.append("COLLISIONS")
        lines.append("-"*50)
        lines.append(f"Potential collision events: {self.stats.get('collision_events', 0)}")
        lines.append(f"Packets in collisions: {self.stats.get('packets_in_collisions', 0)}")
        lines.append("")
        
        lines.append("-"*50)
        lines.append("ROUTING")
        lines.append("-"*50)
        lines.append(f"Traceroutes analyzed: {self.stats.get('total_traceroutes', 0)}")
        lines.append(f"Successful routes: {self.stats.get('successful_routes', 0)}")
        lines.append(f"Failed routes: {self.stats.get('failed_routes', 0)}")
        lines.append("")
        
        if self.stats.get('parameter_changes', 0) > 0:
            lines.append("-"*50)
            lines.append("PARAMETER CHANGES")
            lines.append("-"*50)
            lines.append(f"Configuration changes detected: {self.stats.get('parameter_changes', 0)}")
            lines.append(f"Configuration periods: {self.stats.get('config_periods', 0)}")
            lines.append("")
        
        lines.append("-"*50)
        lines.append("CAPTURE EFFECT VERDICT")
        lines.append("-"*50)
        verdict = self.stats.get('capture_effect_verdict', 'NOT_ANALYZED')
        lines.append(f"Conclusion: {verdict}")
        
        evidence = self.stats.get('capture_effect_evidence', {})
        if evidence:
            if evidence.get('supports_capture_effect'):
                lines.append("\nSupporting evidence:")
                for item in evidence['supports_capture_effect']:
                    lines.append(f"  * {item}")
            if evidence.get('against_capture_effect'):
                lines.append("\nContrasting evidence:")
                for item in evidence['against_capture_effect']:
                    lines.append(f"  * {item}")
        lines.append("")
        lines.append("="*70)
        
        report = '\n'.join(lines)
        
        try:
            with open(output_path, 'w', encoding='utf-8') as f:
                f.write(report)
            print(f"\n[OK] Report saved to: {output_path}")
        except Exception as e:
            print(f"[!] Failed to save report: {e}")
        
        return report
    
    def export_annotated_csv(self):
        """Export packets CSV with config_period annotations."""
        if not self.packets:
            print("[!] No packets to export")
            return
        
        output_path = f"{self.base_path}_annotated_packets.csv"
        
        fieldnames = list(self.packets[0].keys())
        if 'config_period' not in fieldnames:
            fieldnames.append('config_period')
        if 'config_description' not in fieldnames:
            fieldnames.append('config_description')
        
        annotated = []
        for pkt in self.packets:
            row = dict(pkt)
            period_idx = self._get_config_period_for_packet(pkt)
            if period_idx >= 0 and period_idx < len(self.config_periods):
                period = self.config_periods[period_idx]
                row['config_period'] = period.get('period_id', period_idx)
                row['config_description'] = period.get('description', '')
            else:
                row['config_period'] = 'unknown'
                row['config_description'] = ''
            annotated.append(row)
        
        try:
            with open(output_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction='ignore')
                writer.writeheader()
                writer.writerows(annotated)
            print(f"[OK] Annotated CSV saved to: {output_path}")
        except Exception as e:
            print(f"[!] Failed to save annotated CSV: {e}")
    
    def plot_results(self, output_path=None):
        """Generate Capture Effect focused analysis plots."""
        if not MATPLOTLIB_AVAILABLE:
            print("[!] matplotlib not available - skipping plots")
            print("    Install with: pip install matplotlib")
            return
        
        if output_path is None:
            output_path = f"{self.base_path}_analysis_plots.png"
        
        fig, axes = plt.subplots(2, 4, figsize=(20, 10))
        fig.suptitle(f'Capture Effect Analysis: {self.experiment_name}', fontsize=14, fontweight='bold')
        
        # Plot 1: RSSI Box Plot by Outcome
        ax1 = axes[0, 0]
        delivered_rssi = []
        dropped_rssi = []
        for pkt in self.packets:
            rssi = pkt.get('rssi')
            pkt_type = pkt.get('packet_type')
            if rssi and rssi != '':
                try:
                    rssi_val = float(rssi)
                    if pkt_type == 'packet':
                        delivered_rssi.append(rssi_val)
                    elif pkt_type == 'drop':
                        dropped_rssi.append(rssi_val)
                except (ValueError, TypeError):
                    pass
        
        if delivered_rssi or dropped_rssi:
            data = []
            labels = []
            colors = []
            if delivered_rssi:
                data.append(delivered_rssi)
                labels.append(f'Delivered\n(n={len(delivered_rssi)})')
                colors.append('green')
            if dropped_rssi:
                data.append(dropped_rssi)
                labels.append(f'Dropped\n(n={len(dropped_rssi)})')
                colors.append('red')
            
            bp = ax1.boxplot(data, labels=labels, patch_artist=True)
            for patch, color in zip(bp['boxes'], colors):
                patch.set_facecolor(color)
                patch.set_alpha(0.6)
            ax1.set_ylabel('RSSI (dBm)')
            ax1.set_title('RSSI by Delivery Outcome')
            ax1.grid(True, alpha=0.3)
        else:
            ax1.text(0.5, 0.5, 'No RSSI data', ha='center', va='center', transform=ax1.transAxes)
            ax1.set_title('RSSI by Delivery Outcome')
        
        # Plot 2: RSSI Histogram - Delivered vs Dropped
        ax2 = axes[0, 1]
        if delivered_rssi or dropped_rssi:
            all_rssi = delivered_rssi + dropped_rssi
            bins = np.linspace(min(all_rssi), max(all_rssi), 20)
            if delivered_rssi:
                ax2.hist(delivered_rssi, bins=bins, alpha=0.6, label=f'Delivered ({len(delivered_rssi)})', color='green')
            if dropped_rssi:
                ax2.hist(dropped_rssi, bins=bins, alpha=0.6, label=f'Dropped ({len(dropped_rssi)})', color='red')
            ax2.set_xlabel('RSSI (dBm)')
            ax2.set_ylabel('Count')
            ax2.set_title('RSSI Distribution by Outcome')
            ax2.legend()
            ax2.grid(True, alpha=0.3)
        else:
            ax2.text(0.5, 0.5, 'No RSSI data', ha='center', va='center', transform=ax2.transAxes)
            ax2.set_title('RSSI Distribution by Outcome')
        
        # Plot 3: Per-Node RSSI Box Plot
        ax3 = axes[0, 2]
        node_rssi = {}
        for pkt in self.packets:
            node = self._get_node_id(pkt)
            rssi = pkt.get('rssi')
            if rssi and rssi != '':
                try:
                    if node not in node_rssi:
                        node_rssi[node] = []
                    node_rssi[node].append(float(rssi))
                except (ValueError, TypeError):
                    pass
        
        if node_rssi:
            sorted_nodes = sorted(node_rssi.keys())
            data = [node_rssi[n] for n in sorted_nodes]
            labels = [f'N{n}\n({len(node_rssi[n])})' for n in sorted_nodes]
            bp = ax3.boxplot(data, labels=labels, patch_artist=True)
            for patch in bp['boxes']:
                patch.set_facecolor('steelblue')
                patch.set_alpha(0.6)
            ax3.set_ylabel('RSSI (dBm)')
            ax3.set_title('RSSI by Receiving Node')
            ax3.tick_params(axis='x', rotation=45)
            ax3.grid(True, alpha=0.3)
        else:
            ax3.text(0.5, 0.5, 'No per-node RSSI data', ha='center', va='center', transform=ax3.transAxes)
            ax3.set_title('RSSI by Receiving Node')
        
        # Plot 4: RSSI Spread in Multi-Receiver Events
        ax4 = axes[0, 3]
        rssi_spreads = []
        packets_by_id = {}
        for pkt in self.packets:
            pkt_id = pkt.get('packet_id')
            if pkt_id and pkt.get('packet_type') == 'packet':
                if pkt_id not in packets_by_id:
                    packets_by_id[pkt_id] = []
                packets_by_id[pkt_id].append(pkt)
        
        for pkt_id, pkts in packets_by_id.items():
            rssi_vals = []
            for p in pkts:
                rssi = p.get('rssi')
                if rssi:
                    try:
                        rssi_vals.append(float(rssi))
                    except (ValueError, TypeError):
                        pass
            if len(rssi_vals) >= 2:
                rssi_spreads.append(max(rssi_vals) - min(rssi_vals))
        
        if rssi_spreads:
            ax4.hist(rssi_spreads, bins=20, color='purple', alpha=0.7, edgecolor='black')
            ax4.axvline(np.mean(rssi_spreads), color='red', linestyle='--', 
                       label=f'Mean: {np.mean(rssi_spreads):.1f} dB')
            ax4.set_xlabel('RSSI Spread (dB)')
            ax4.set_ylabel('Count')
            ax4.set_title('RSSI Spread (Multi-Receiver)')
            ax4.legend()
            ax4.grid(True, alpha=0.3)
        else:
            ax4.text(0.5, 0.5, 'No multi-receiver events', ha='center', va='center', transform=ax4.transAxes)
            ax4.set_title('RSSI Spread (Multi-Receiver)')
        
        # Plot 5: SNR vs RSSI Scatter
        ax5 = axes[1, 0]
        rssi_vals = []
        snr_vals = []
        pkt_types = []
        for pkt in self.packets:
            rssi = pkt.get('rssi')
            snr = pkt.get('snr')
            pkt_type = pkt.get('packet_type')
            if rssi and snr:
                try:
                    rssi_vals.append(float(rssi))
                    snr_vals.append(float(snr))
                    pkt_types.append(pkt_type)
                except (ValueError, TypeError):
                    pass
        
        if rssi_vals and snr_vals:
            colors = ['green' if t == 'packet' else 'red' for t in pkt_types]
            ax5.scatter(rssi_vals, snr_vals, c=colors, alpha=0.5, s=20)
            ax5.set_xlabel('RSSI (dBm)')
            ax5.set_ylabel('SNR (dB)')
            ax5.set_title('SNR vs RSSI')
            ax5.grid(True, alpha=0.3)
            
            from matplotlib.patches import Patch
            legend_elements = [Patch(facecolor='green', alpha=0.5, label='Delivered'),
                             Patch(facecolor='red', alpha=0.5, label='Dropped')]
            ax5.legend(handles=legend_elements)
        else:
            ax5.text(0.5, 0.5, 'No SNR/RSSI data', ha='center', va='center', transform=ax5.transAxes)
            ax5.set_title('SNR vs RSSI')
        
        # Plot 6: Packets Over Time (with outcomes)
        ax6 = axes[1, 1]
        times_delivered = []
        times_dropped = []
        for pkt in self.packets:
            time_val = pkt.get('ntp_time') or pkt.get('time')
            pkt_type = pkt.get('packet_type')
            if time_val:
                try:
                    t = float(time_val) / 1000.0
                    if pkt_type == 'packet':
                        times_delivered.append(t)
                    elif pkt_type == 'drop':
                        times_dropped.append(t)
                except (ValueError, TypeError):
                    pass
        
        if times_delivered or times_dropped:
            all_times = times_delivered + times_dropped
            t_min = min(all_times)
            times_delivered = [t - t_min for t in times_delivered]
            times_dropped = [t - t_min for t in times_dropped]
            
            bin_width = 5
            t_max = max(times_delivered + times_dropped) if (times_delivered or times_dropped) else 1
            bins = np.arange(0, t_max + bin_width, bin_width)
            
            if times_delivered:
                ax6.hist(times_delivered, bins=bins, alpha=0.6, label='Delivered', color='green')
            if times_dropped:
                ax6.hist(times_dropped, bins=bins, alpha=0.6, label='Dropped', color='red')
            ax6.set_xlabel('Time (seconds)')
            ax6.set_ylabel('Packets per 5s bin')
            ax6.set_title('Packet Timeline')
            ax6.legend()
            ax6.grid(True, alpha=0.3)
        else:
            ax6.text(0.5, 0.5, 'No timing data', ha='center', va='center', transform=ax6.transAxes)
            ax6.set_title('Packet Timeline')
        
        # Plot 7: TTL Distribution
        ax7 = axes[1, 2]
        ttl_delivered = []
        ttl_dropped = []
        for pkt in self.packets:
            ttl = pkt.get('ttl')
            pkt_type = pkt.get('packet_type')
            if ttl is not None:
                try:
                    ttl_val = int(ttl)
                    if pkt_type == 'packet':
                        ttl_delivered.append(ttl_val)
                    elif pkt_type == 'drop':
                        ttl_dropped.append(ttl_val)
                except (ValueError, TypeError):
                    pass
        
        if ttl_delivered or ttl_dropped:
            all_ttl = ttl_delivered + ttl_dropped
            ttl_range = range(min(all_ttl), max(all_ttl) + 2)
            
            width = 0.35
            delivered_counts = [ttl_delivered.count(t) for t in ttl_range]
            dropped_counts = [ttl_dropped.count(t) for t in ttl_range]
            
            x = np.array(list(ttl_range))
            ax7.bar(x - width/2, delivered_counts, width, label='Delivered', color='green', alpha=0.7)
            ax7.bar(x + width/2, dropped_counts, width, label='Dropped', color='red', alpha=0.7)
            ax7.set_xlabel('TTL')
            ax7.set_ylabel('Count')
            ax7.set_title('TTL Distribution')
            ax7.set_xticks(x)
            ax7.legend()
            ax7.grid(True, alpha=0.3)
        else:
            ax7.text(0.5, 0.5, 'No TTL data', ha='center', va='center', transform=ax7.transAxes)
            ax7.set_title('TTL Distribution')
        
        # Plot 8: Summary Stats
        ax8 = axes[1, 3]
        ax8.axis('off')
        
        stats_text = []
        stats_text.append(f"EXPERIMENT SUMMARY")
        stats_text.append(f"-"*30)
        stats_text.append(f"Total packets: {self.stats.get('total_packets', 0)}")
        stats_text.append(f"Unique packets: {self.stats.get('unique_packets', 0)}")
        
        pdr = self.stats.get('packet_delivery_ratio')
        if pdr is not None:
            stats_text.append(f"Delivery ratio: {pdr:.1f}%")
        
        stats_text.append(f"Duration: {self.stats.get('duration_seconds', 0):.1f}s")
        stats_text.append(f"")
        stats_text.append(f"CAPTURE EFFECT")
        stats_text.append(f"-"*30)
        
        verdict = self.stats.get('capture_effect_verdict', 'N/A')
        stats_text.append(f"Verdict: {verdict}")
        
        if delivered_rssi and dropped_rssi:
            rssi_diff = np.mean(delivered_rssi) - np.mean(dropped_rssi)
            stats_text.append(f"RSSI diff: {rssi_diff:+.1f} dB")
        
        if rssi_spreads:
            stats_text.append(f"Avg spread: {np.mean(rssi_spreads):.1f} dB")
        
        ax8.text(0.1, 0.9, '\n'.join(stats_text), transform=ax8.transAxes,
                fontsize=10, verticalalignment='top', fontfamily='monospace',
                bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.5))
        
        plt.tight_layout()
        plt.savefig(output_path, dpi=150, bbox_inches='tight')
        plt.close()
        
        print(f"[OK] Plots saved to: {output_path}")
    
    def run_full_analysis(self, generate_plots=True, save_report=True):
        """Run complete analysis pipeline."""
        print("\n" + "="*70)
        print("LORA MESH EXPERIMENT ANALYZER")
        print("="*70)
        print(f"Experiment: {self.experiment_name}")
        print(f"Base path: {self.base_path}")
        print("="*70)
        
        if not self.load_data():
            print("\n[X] Failed to load data. Aborting analysis.")
            return False
        
        self.analyze_packet_metrics()
        self.analyze_timing()
        self.detect_collisions()
        self.analyze_traceroutes()
        self.analyze_per_node_performance()
        self.analyze_parameter_changes()
        self.analyze_capture_effect_evidence()
        self.analyze_forwarding_winners()
        
        config = self.extract_experiment_config()
        if config.get('commands_sent'):
            print(f"\n[INFO] Found {len(config['commands_sent'])} commands in log")
        
        if save_report:
            self.generate_report()
            self.export_annotated_csv()
        
        if generate_plots:
            self.plot_results()
        
        print("\n" + "="*70)
        print("ANALYSIS COMPLETE")
        print("="*70)
        
        return True


def find_latest_experiment(experiment_dir):
    """Find the latest experiment files in a directory."""
    patterns = ['*_packets.csv', '*_log.txt']
    
    # Exclude output files generated by this analyzer
    exclude_patterns = ['_annotated', '_analysis_', '_forwarding_']
    
    latest_time = None
    latest_base = None
    
    for pattern in patterns:
        files = glob.glob(os.path.join(experiment_dir, pattern))
        for f in files:
            # Skip files that are outputs from previous analysis runs
            if any(excl in f for excl in exclude_patterns):
                continue
                
            match = re.search(r'(\d{8}_\d{6})', f)
            if match:
                timestamp = match.group(1)
                if latest_time is None or timestamp > latest_time:
                    latest_time = timestamp
                    base = f.rsplit('_', 1)[0]
                    if '_packets' in base:
                        base = base.replace('_packets', '')
                    if '_log' in base:
                        base = base.replace('_log', '')
                    latest_base = base
    
    return latest_base


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description='Analyze LoRa mesh experiment data for Capture Effect evidence',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog='''
Examples:
  python analyze_experiment.py experiments/test
  python analyze_experiment.py experiments/test --latest
  python analyze_experiment.py experiments/test/test_20251007_120000
  python analyze_experiment.py experiments/test --no-plots
        '''
    )
    
    parser.add_argument('path', 
        help='Path to experiment directory or base path (without _packets.csv suffix)')
    parser.add_argument('--latest', action='store_true',
        help='Automatically find the latest experiment in the directory')
    parser.add_argument('--no-plots', action='store_true',
        help='Skip plot generation')
    parser.add_argument('--no-report', action='store_true',
        help='Skip report generation')
    
    args = parser.parse_args()
    
    path = args.path.rstrip('/').rstrip('\\')
    
    if args.latest or os.path.isdir(path):
        if os.path.isdir(path):
            latest = find_latest_experiment(path)
            if latest:
                path = latest
                print(f"[INFO] Using latest experiment: {path}")
            else:
                print(f"[X] No experiment files found in: {path}")
                sys.exit(1)
    
    if path.endswith('_packets.csv'):
        path = path.replace('_packets.csv', '')
    if path.endswith('_packets'):
        path = path.replace('_packets', '')
    
    analyzer = ExperimentAnalyzer(path)
    success = analyzer.run_full_analysis(
        generate_plots=not args.no_plots,
        save_report=not args.no_report
    )
    
    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()
