"""Summarize JSONL from task10-load-15min.py without dumping message IDs.
Usage: python3 scripts/task-10/task10-load-report.py docs/task-10-evidence/load-15min-*.txt
"""
import json
from pathlib import Path
import sys

path = Path(sys.argv[1])
rows = []
with path.open() as source:
    for line in source:
        rows.append(json.loads(line))
flow = [r for r in rows if r['kind'] == 'flow-sample']
resources = [r for r in rows if r['kind'] == 'resources']
http = next((r for r in rows if r['kind'] == 'http-result'), {})
stage = next((r for r in rows if r['kind'] == 'stage-result'), {})
summary = next((r for r in rows if r['kind'] == 'summary'), {})
lag = {}
unknown = 0
for r in flow:
    for group in r['groups']:
        value = 0
        valid = True
        partitions = {p['partition']: p['offset'] for topic in group['offsets'] for p in topic['partitions']}
        for h in r['high']:
            committed = int(partitions.get(h['partition'], '-1'))
            if committed < int(h['low']) or committed > int(h['high']):
                valid = False
            value += int(h['high']) - committed
        if valid:
            lag[group['groupId']] = max(lag.get(group['groupId'], 0), value)
        else:
            unknown += 1
peak_jobs = max((sum(j['count'] for j in r['jobCounts'] if j['_id'] == 'pending') for r in flow), default=0)
errors = http.get("errors", [])
error_count = errors["count"] if isinstance(errors, dict) else len(errors)
error_examples = errors["first10"] if isinstance(errors, dict) else errors[:10]
report = dict(evidence=str(path),
              http={k:v for k,v in http.items() if k not in ['acceptedIds','errors']},
              error_count=error_count, error_examples=error_examples,
              peak_outbox_pending=max((r['pending'] for r in flow), default=0),
              peak_kafka_lag=lag, unknown_lag_samples=unknown, peak_pending_jobs=peak_jobs,
              peak_memory_bytes=max((r['test_memory_bytes'] for r in resources), default=0),
              peak_volume_bytes=max((r['volume_total_bytes'] for r in resources), default=0),
              min_host_free_bytes=min((r['host_free_bytes'] for r in resources), default=0),
              resource_first=resources[0] if resources else None,
              resource_last=resources[-1] if resources else None,
              drain_seconds=stage.get('drain_observed_seconds'), caught_up=stage.get('caught_up'),
              keys_ok=stage.get('keys_ok'),
              final={k:v for k,v in stage.get('final', {}).items() if k not in ['pgIds','notificationKeys']},
              guard_stops=[r for r in rows if r['kind'] == 'guard-stop'],
              summary=summary,
              limitations='Sampled maxima; HTTP latency percentiles cover successful responses. CPUs shared with ordinary stack. Inspect skips/errors before claiming 500 accepted/s. Not a target VPS benchmark.')
print(json.dumps(report, ensure_ascii=False, indent=2))
