#!/usr/bin/env python3
"""Usage: kubernetes-job.py NAMESPACE JOB (requires configured kubectl)."""
import json
import subprocess
import sys

try:
    p = subprocess.run(['kubectl', 'get', 'job', sys.argv[2], '-n', sys.argv[1],
                        '--ignore-not-found', '-o', 'json'], check=True,
                       stdout=subprocess.PIPE, text=True, timeout=25)
    if not p.stdout.strip():
        print('gone job not found')
    else:
        job = json.loads(p.stdout)
        conditions = {c['type'] for c in job.get('status', {}).get('conditions', []) if c['status'] == 'True'}
        word = 'done' if 'Complete' in conditions else 'failed' if 'Failed' in conditions else (
            'suspended' if job.get('spec', {}).get('suspend') else
            'running' if job.get('status', {}).get('active', 0) else 'pending')
        print(word, sys.argv[2])
except (OSError, ValueError, KeyError, IndexError, subprocess.SubprocessError) as error:
    print(error, file=sys.stderr)
    sys.exit(1)
