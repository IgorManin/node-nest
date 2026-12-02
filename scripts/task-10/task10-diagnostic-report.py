"""Stream load and service JSONL; no message-id arrays in the report.
Usage: python3 scripts/task-10/task10-diagnostic-report.py PATH.txt > REPORT.json
"""
from collections import Counter, defaultdict
from array import array
from datetime import datetime
from pathlib import Path
import gzip
import json
import math
import re
import sys

path = Path(sys.argv[1])
def rows(p):
    if not p.exists() and p.with_name(p.name + '.gz').exists():
        p = p.with_name(p.name + '.gz')
    with (gzip.open(p, 'rt') if p.suffix == '.gz' else p.open()) as source:
        for line in source:
            try:
                yield json.loads(line)
            except (ValueError, TypeError):
                continue

def stats(values):
    if not values:
        return dict(n=0)
    values = sorted(values)
    def pct(q): return values[max(0, math.ceil(len(values)*q)-1)]
    return dict(n=len(values), mean=sum(values)/len(values), p95=pct(.95), p99=pct(.99), max=values[-1])

def date(value): return datetime.fromisoformat(value.replace('Z','+00:00'))

WRITE_PHASES = ("postgres.write.before-callback", "postgres.write.query", "postgres.write.after-query")

def write_duration(timings):
    present = [name in timings for name in WRITE_PHASES]
    if any(present):
        if not all(present):
            raise ValueError("Incomplete postgres.write breakdown on a successful trace")
        return sum(timings[name] for name in WRITE_PHASES)
    return timings.get("postgres.write")

def write_statement_kind(query):
    if query.lstrip().startswith('WITH inserted AS') and 'INSERT INTO "Message"' in query:
        return "cte_write"
    if re.match(r'\s*SELECT\s+\*\s+FROM\s+(?:"?public"?\.)?"?send_message_with_outbox"?\s*\(', query, re.I):
        return "outer_function_select"
    return None


def slot_duration(timings):
    # The synthesized postgres.write aggregate must never be added to its children.
    skip = {"http.read", "api.admission"}
    if all(name in timings for name in WRITE_PHASES):
        skip.add("postgres.write")
    return sum(value for name, value in timings.items() if name not in skip)

http = stage = summary = None
resource = []
flows = []
for r in rows(path):
    if r.get('kind') == 'http-result': http = r
    if r.get('kind') == 'stage-result': stage = r
    if r.get('kind') == 'summary': summary = r
    if r.get('kind') == 'resources': resource.append(r)
    if r.get('kind') == 'flow-sample': flows.append(r)
assert http is not None, 'HTTP result not yet saved'
start = date(http['wallBegan'])
end = start.timestamp()+http['seconds']
def during(r): return start.timestamp() <= date(r['at']).timestamp() < end
feed = [r for r in flows if during(r)]
api_counts = Counter()
phases = defaultdict(lambda: array('d'))
pools = []
errors = {}
cleanup = 0
cohort_bounds = {"minutes_2_to_6": (60, 360), "minute_15": (840, 900)}
cohort_values = {name: defaultdict(lambda: array('d')) for name in cohort_bounds}
cohort_counts = Counter()
for r in rows(path.with_name(path.stem+'-api.txt')):
    k = r.get('kind')
    if k == 'pg-discarded-start-cleanup': cleanup += 1
    if k == 'api-pool' and during(r): pools.append(r)
    if k != 'http-trace': continue
    if not r.get('requestId','').startswith('task10-'): continue
    api_counts['status_'+str(r['status'])] += 1
    if r.get('error'):
        error = r['error']
        api_counts['error_'+str(error.get('code'))+'@'+r['phase']] += 1
        api_counts['error_commit_'+str(r['commitConfirmed'])] += 1
        errors[r['requestId']] = {key:r.get(key) for key in ['phase','messageId','commitConfirmed','commitConfirmedAt','status','responseDestroyed','error']}
    if r['status'] == 201 and during(r):
        timings = r['timings']
        for name, value in timings.items():
            if name != 'postgres.write' or not all(part in timings for part in WRITE_PHASES): phases[name].append(value)
        write = write_duration(timings)
        if all(name in timings for name in WRITE_PHASES):
            phases['postgres.write'].append(write)
        elapsed = date(r['at']).timestamp() - start.timestamp()
        for name, (left, right) in cohort_bounds.items():
            if left <= elapsed < right:
                cohort_counts[name] += 1
                values = cohort_values[name]
                for part in WRITE_PHASES:
                    if part in timings: values[part].append(timings[part])
                if write is not None: values['postgres.write'].append(write)
                for part, value in timings.items():
                    if part not in (*WRITE_PHASES, 'postgres.write'): values[part].append(value)
                values['slot_ms'].append(slot_duration(timings))
                values['elapsed_minus_admission_ms'].append(r['elapsedMs'] - timings.get('http.read',0) - timings.get('api.admission',0))
client_path = path.with_name(path.stem+'-client-records.json.gz')
with gzip.open(client_path, 'rt') as source: client=json.load(source)
correlation = Counter()
for e in client['errors']:
    trace = errors.get('task10-'+str(e['index']))
    correlation['matched_error_trace' if trace else 'no_error_trace'] += 1
    if trace: correlation[str(e.get('status',e['error']))+'@'+trace['phase']+'@commit='+str(trace['commitConfirmed'])] += 1

services = {}
for role in ['publisher','analytics','notifications']:
    counts = Counter()
    timings = defaultdict(lambda: array('d'))
    totals = Counter()
    for r in rows(path.with_name(path.stem+'-'+role+'.txt')):
        if not r.get('at') or not during(r): continue
        k = r.get('kind')
        if k == 'publisher-trace':
            counts['batches'] += 1
            counts['messages'] += r.get('count',0)
            if r.get('error'): counts['errors'] += 1
            if r.get('count',0):
                for key in ['selectMs','kafkaAckMs','markMs','totalMs']:
                    if key in r: timings[key].append(r[key])
        elif k in ['consumer-metrics','job-metrics','job-loop-metrics']:
            counts[k+'_windows'] += 1
            for key, value in r.items():
                if isinstance(value,(int,float)):
                    if 'Max' in key or 'P95' in key or 'P99' in key:
                        counts[k+'_max_window_'+key] = max(counts[k+'_max_window_'+key],value)
                    else: totals[k+'_'+key] += value
    services[role] = dict(counts=counts, totals=totals,timings={k:stats(v) for k,v in timings.items()})

lag = Counter()
for r in flows:
    highs = {h['partition']:h for h in r['high']}
    for g in r['groups']:
        offsets = {p['partition']:int(p['offset']) for topic in g['offsets'] for p in topic['partitions']}
        if all(int(h['low']) <= offsets.get(part,-1) <= int(h['high']) for part,h in highs.items()):
            lag[g['groupId']] = max(lag[g['groupId']],sum(int(h['high'])-offsets[part] for part,h in highs.items()))
cpus=defaultdict(list)
for r in resource:
    if during(r):
        for d in r['stats']:
            name = 'flowprobe' if d['Name'].endswith('-flowprobe') else d['Name'].split('-')[-2]
            cpus[name].append(float(d['CPUPerc'].rstrip('%')))
def pending(r):
    return None if r.get('jobCounts') is None else sum(j['count'] for j in r['jobCounts'] if j['_id']=='pending')

def known_max(values):
    return max((value for value in values if value is not None), default=None)

def sql_write_delta(left, right):
    def boundary(seconds):
        candidates = []
        for r in flows:
            if date(r['at']).timestamp() > start.timestamp()+seconds: continue
            matches = [s for s in r.get('statements',[]) if write_statement_kind(s['query']) is not None]
            if len(matches) == 1: candidates.append((r, matches[0]))
        return max(candidates, key=lambda x: date(x[0]['at']).timestamp()) if candidates else None
    a, b = boundary(left), boundary(right)
    if not a or not b: return None
    calls = int(b[1]['calls']) - int(a[1]['calls'])
    total = b[1]['total_exec_time'] - a[1]['total_exec_time']
    if calls <= 0 or total < 0: return None
    return dict(calls=calls, total_execution_ms=total, mean_execution_ms=total/calls,
                from_sample=a[0]['at'], to_sample=b[0]['at'], query=b[1]['query'],
                statement_kind=write_statement_kind(b[1]['query']),
                measurement_boundary='Server execution of CTE or outer SELECT calling the function (PL/pgSQL and inner CTE); excludes pool checkout and client round trips; commit not measured separately')

cohorts = {}
for name, (left,right) in cohort_bounds.items():
    pool = [r for r in pools if left <= date(r['at']).timestamp()-start.timestamp() < right]
    accepted = [r for r in client['accepted'] if left*1000 <= r['atMs'] < right*1000]
    errors_window = [r for r in client['errors'] if left*1000 <= r['atMs'] < right*1000]
    cohorts[name] = dict(server_success_traces=cohort_counts[name],
        phases_ms={key:stats(value) for key,value in cohort_values[name].items()},
        client_201=len(accepted), client_201_rps=len(accepted)/(right-left),
        client_503=sum(r.get('status')==503 for r in errors_window),
        client_timeouts=sum(r.get('error')=='TimeoutError' for r in errors_window),
        pool_samples=len(pool), pool_waiting_max=known_max(r.get('waiting') for r in pool),
        pool_waiting_positive_samples=sum(r.get('waiting',0)>0 for r in pool),
        sql_message_outbox=sql_write_delta(left,right))

report = dict(evidence=path.name,
    http={k:v for k,v in http.items() if k not in ['acceptedIds','errors','kind']},
    client_error_counts=Counter(str(e.get('status',e['error'])) for e in client['errors']),
    trace_counts=api_counts,error_correlation=correlation,discarded_start_cleanups=cleanup,
    success_phase_ms={k:stats(v) for k,v in phases.items()}, write_cohorts=cohorts,
    feed_pool_max={k:max((r.get(k,0) for r in pools),default=0) for k in ['total','idle','waiting','pendingHttp']},
    feed_admission_max={k:max((r.get('admission',{}).get(k,0) for r in pools),default=0) for k in ['active','queued']},
    services_feed=services,feed_cpu_percent_one_core={k:stats(v) for k,v in cpus.items()},
    flow=dict(samples=len(flows),peak_outbox_pending=known_max(r.get('pending') for r in flows),peak_jobs_pending=known_max(map(pending,flows)),peak_kafka_lag=lag,feed_last=feed[-1] if feed else None,final=flows[-1] if flows else None),
    resources=dict(samples=len(resource),peak_memory_bytes=max((r['test_memory_bytes'] for r in resource),default=0),peak_volume_bytes=max((r['volume_total_bytes'] for r in resource),default=0),min_host_free_bytes=min((r['host_free_bytes'] for r in resource),default=0)),
    drain_seconds=stage.get('drain_observed_seconds') if stage else None,
    caught_up=stage.get('caught_up') if stage else None,keys_ok=stage.get('keys_ok') if stage else None,
    reconciliation=stage.get('final') if stage else None,summary=summary,
    limitations=['CPU/resource maxima sampled, not continuous. 100% CPU means one core. Ordinary project shares Docker VM.', 'Consumer and job counters are sums of reported windows inside feed; edge partial windows omitted. Effect-lag p95/p99 are maximum window percentiles, not global percentiles.', 'Success phase timings and cohorts use successful server traces completed inside the feed window. postgres.write is the sum of its three children when present; slot_ms excludes the aggregate. SQL deltas are adjacent flow snapshots, not per-request server timings.', 'A measured configured-profile rate is not an independent hardware ceiling. HTTP errors and skipped slots remain failures.'])
print(json.dumps(report,ensure_ascii=False,indent=2))
