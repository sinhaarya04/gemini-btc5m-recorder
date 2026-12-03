"""Read-only production health and archive verification using existing Fly auth."""
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import sys

APP = "gemini-btc5m-recorder-aryan"
HERE = Path(__file__).resolve().parent

# Storage credentials stay on the deployed worker and are never returned.
REMOTE = r'''
import gzip, hashlib, json, os
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote
import httpx

report = {
    "checked_at_utc": datetime.now(timezone.utc).isoformat(),
    "code_sha256": hashlib.sha256(Path('/app/recorder.py').read_bytes()).hexdigest(),
    "series": {},
}
url = os.environ['SUPABASE_URL'].rstrip('/')
key = os.environ['SUPABASE_SERVICE_ROLE_KEY']
bucket = os.environ.get('SUPABASE_BUCKET', 'gemini-btc5m-raw')
with httpx.Client(timeout=30, headers={'apikey': key, 'Authorization': 'Bearer ' + key}) as client:
    for series, root, prefix in [('BTC05M', '/data', 'btc5m'), ('BTC15M', '/data/btc15m', 'btc15m')]:
        status = json.loads(Path(root + '/status.json').read_text())
        date = datetime.now(timezone.utc).strftime('%Y-%m-%d')
        listing = client.post(url + '/storage/v1/object/list/' + quote(bucket), json={
            'prefix': prefix + '/' + date, 'limit': 20,
            'sortBy': {'column': 'name', 'order': 'desc'},
        })
        listing.raise_for_status()
        files, counts, snapshots, wrong = [], Counter(), 0, 0
        for obj in listing.json():
            name = obj['name']
            if not name.endswith('.jsonl.gz'):
                continue
            object_key = prefix + '/' + date + '/' + name
            response = client.get(url + '/storage/v1/object/' + quote(bucket) + '/' + object_key)
            response.raise_for_status()
            rows = [json.loads(line) for line in gzip.decompress(response.content).splitlines()]
            fresh = [row for row in rows if row.get('session_id') == status['session_id']]
            if not fresh:
                continue
            for row in fresh:
                counts[row['kind']] += 1
                snapshots += row.get('book_update_type') == 'snapshot'
                if row['kind'] == 'event_metadata' and not row['event_ticker'].startswith(series):
                    wrong += 1
            files.append({'object_key': object_key, 'rows_current_session': len(fresh),
                          'sha256': hashlib.sha256(response.content).hexdigest()})
        report['series'][series] = {
            'status': status, 'objects_read_back': files,
            'readback_counts': dict(counts), 'snapshots_read_back': snapshots,
            'wrong_horizon_metadata': wrong,
        }
print(json.dumps(report))
'''


def main():
    result = subprocess.run(
        [sys.executable, str(HERE / 'fly_with_saved_auth.py'), 'ssh', 'console',
         '--app', APP, '--command', 'python -c ' + shlex.quote(REMOTE)],
        capture_output=True, text=True,
    )
    if result.returncode:
        print(result.stderr[-2000:], file=sys.stderr)
        return result.returncode
    lines = [line for line in result.stdout.splitlines() if line.startswith('{')]
    report = json.loads(lines[-1])
    report['app'] = APP
    report['expected_code_sha256'] = hashlib.sha256((HERE / 'recorder.py').read_bytes()).hexdigest()
    report['code_matches'] = report['expected_code_sha256'] == report['code_sha256']
    report['verification_passed'] = report['code_matches'] and all(
        v['objects_read_back'] and not v['wrong_horizon_metadata']
        and v['readback_counts'].get('depthUpdate', 0) > 0
        and v['readback_counts'].get('thirdPartyPrice', 0) > 0
        and v['status']['storage_enabled'] and v['status']['storage_error'] is None
        for v in report['series'].values()
    )
    # Repo root reports/ (git-ignored); HERE is <repo>/gemini-recorder.
    path = HERE.parent / 'reports' / 'gemini-dual-horizon-deployment.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({
        'report': str(path), 'checked_at_utc': report['checked_at_utc'],
        'verification_passed': report['verification_passed'],
        'series': {s: {
            'started_at': v['status']['started_at'], 'records': v['status']['records'],
            'uploaded_files': v['status']['uploaded_files'],
            'errors': v['status']['error_count'], 'last_error': v['status']['last_error'],
            'objects_read_back': len(v['objects_read_back']),
            'snapshots_read_back': v['snapshots_read_back'],
            'readback_counts': v['readback_counts'],
        } for s, v in report['series'].items()},
    }, indent=2))
    return 0 if report['verification_passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
