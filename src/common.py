import hashlib
from pathlib import Path

OUTPUT = Path('/opt/project/output')

def run_key(run_id):
    return hashlib.sha256(run_id.encode('utf-8')).hexdigest()[:20]

def run_dir(run_id):
    return OUTPUT / run_key(run_id)
