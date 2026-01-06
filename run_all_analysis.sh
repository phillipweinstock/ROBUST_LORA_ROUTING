#!/bin/bash
cd /mnt/c/Users/pip43/OneDrive/Documents/PlatformIO/Projects/ROBUST_LORA_ROUTING
source venv/bin/activate

for dir in experiments/*/; do
    name=$(basename "$dir")
    echo ""
    echo "========================================"
    echo "ANALYZING: $name"
    echo "========================================"
    python analyze_experiment.py "$dir" --latest
    echo ""
done
