#!/usr/bin/env python3
"""Trim all JSONL files under data/live/ to keep only entries >= 2026-06-01."""
import json
import os
import shutil
from datetime import datetime, timezone

DATA_DIR = os.path.expanduser("~/btc-tools/PJs/btc-receiver/data/live")
CUTOFF = datetime(2026, 6, 1, tzinfo=timezone.utc)

def parse_ts(ts_val):
    """Parse various timestamp formats to datetime."""
    if ts_val is None:
        return None
    if isinstance(ts_val, (int, float)):
        # Unix timestamp in seconds or ms
        if ts_val > 1e11:  # ms
            return datetime.fromtimestamp(ts_val / 1000, tz=timezone.utc)
        return datetime.fromtimestamp(ts_val, tz=timezone.utc)
    if isinstance(ts_val, str):
        # ISO format
        try:
            return datetime.fromisoformat(ts_val.replace("Z", "+00:00"))
        except:
            return None
    return None

def trim_file(filepath):
    filename = os.path.basename(filepath)
    size = os.path.getsize(filepath)
    
    # Check first line to see if trimming is needed
    with open(filepath, 'r') as f:
        first_line = f.readline()
    if not first_line.strip():
        print(f"  SKIP {filename}: empty")
        return
    
    try:
        first = json.loads(first_line)
    except:
        print(f"  SKIP {filename}: can't parse first line")
        return
    
    ts = parse_ts(first.get('ts'))
    if ts is None:
        print(f"  SKIP {filename}: can't parse timestamp in first line")
        return
    
    if ts >= CUTOFF:
        print(f"  SKIP {filename}: already starts at {ts.isoformat()}")
        return
    
    print(f"  TRIM {filename}: {ts.isoformat()} -> trimming... ({size/1e6:.0f}MB)")
    
    # Process line by line
    tmp_path = filepath + ".trim_tmp"
    kept = 0
    removed = 0
    
    with open(filepath, 'r') as fin, open(tmp_path, 'w') as fout:
        for line in fin:
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
                row_ts = parse_ts(row.get('ts'))
                if row_ts is not None and row_ts < CUTOFF:
                    removed += 1
                    continue
                fout.write(line + '\n')
                kept += 1
            except:
                # If we can't parse, keep the line (safe)
                fout.write(line + '\n')
                kept += 1
    
    # Replace original
    shutil.move(tmp_path, filepath)
    new_size = os.path.getsize(filepath)
    print(f"    DONE: kept={kept}, removed={removed}, size={new_size/1e6:.0f}MB (was {size/1e6:.0f}MB)")

def main():
    files = sorted(os.listdir(DATA_DIR))
    jsonl_files = [f for f in files if f.endswith('.jsonl')]
    
    print(f"Found {len(jsonl_files)} JSONL files in {DATA_DIR}")
    print(f"Cutoff: {CUTOFF.isoformat()}")
    print()
    
    for fname in jsonl_files:
        fpath = os.path.join(DATA_DIR, fname)
        trim_file(fpath)
    
    print("\nDone!")

if __name__ == '__main__':
    main()
