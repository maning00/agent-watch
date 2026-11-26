#!/usr/bin/env python3
"""Usage: github-actions.py OWNER/REPO RUN_ID (requires authenticated gh)."""
import json
import subprocess
import sys

try:
    p = subprocess.run(['gh', 'run', 'view', sys.argv[2], '--repo', sys.argv[1],
                        '--json', 'status,conclusion'], check=True,
                       stdout=subprocess.PIPE, text=True, timeout=25)
    run = json.loads(p.stdout)
    state = run['status']
    word = ('done' if run['conclusion'] == 'success' else 'failed') if state == 'completed' else (
        'running' if state == 'in_progress' else 'pending')
    print(word, run.get('conclusion') or state)
except (OSError, ValueError, KeyError, IndexError, subprocess.SubprocessError) as error:
    print(error, file=sys.stderr)
    sys.exit(1)  # Query failure freezes the target; it is not a failed run.
