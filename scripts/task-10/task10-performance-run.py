"""Reproduce the 132605Z profile; macOS/Linux, Docker VM exactly 10 CPUs.
Run without options for ONE 500/s x 900s test. --preflight is read-only.
Requires the eight running node-nest containers on explicit0-9 and stopped
migrate with empty cpuset, as in132605Z. Unexpected layouts stop before mutation.
The independent watchdog is armed before the first CPU update. Originals,
control events and verified restoration are retained in task-10-evidence.
No external helper or existing /tmp file is required; temporary state is created
per invocation and its path is printed for recovery/inspection.
"""
import os,sys,json,time,signal,subprocess,pathlib,tempfile,datetime,fcntl,hashlib,traceback
ROOT=pathlib.Path(__file__).resolve().parents[2]
def now():return datetime.datetime.now(datetime.timezone.utc).isoformat()
def cmd(args,check=True,timeout=30):
 r=subprocess.run(args,cwd=ROOT,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=timeout)
 if check and r.returncode:raise RuntimeError(str(args)+': '+r.stdout)
 return r

def save(p,data):
 p=pathlib.Path(p);tmp=p.with_suffix(p.suffix+'.tmp');tmp.write_text(json.dumps(data,indent=2)+'\n');os.replace(tmp,p)
def emit(d,kind,**data):
 with open(d['log'],'a') as f:f.write(json.dumps({'at':now(),'kind':kind,**data})+'\n')
def inspect(ids):return json.loads(cmd(['docker','inspect',*ids]).stdout)
def brief(d):return {'id':d['Id'],'name':d['Name'],'cpuset':d['HostConfig']['CpusetCpus'],'pid':d['State']['Pid'],'started':d['State']['StartedAt'],'restarts':d['RestartCount'],'running':d['State']['Running']}
def allowed(cid):
 text=cmd(['docker','exec',cid,'cat','/proc/1/status']).stdout
 return next(l.split(':',1)[1].strip() for l in text.splitlines() if l.startswith('Cpus_allowed_list:'))
def project_from_console(d):
 p=pathlib.Path(d['console'])
 if p.exists():
  for l in p.open():
   if '"kind": "setup"' in l:
    try:return json.loads(l)['project']
    except ValueError:pass
 return None

def stop_child(d):
 pid=d.get('child_pid');project=project_from_console(d)
 if pid:
  try:os.kill(pid,signal.SIGINT)
  except ProcessLookupError:pass
 if project:
  ids=cmd(['docker','ps','-q','--filter','label=com.docker.compose.project='+project],check=False).stdout.split()
  if ids:cmd(['docker','stop','--time','8',*ids],check=False,timeout=30)
 if pid:
  deadline=time.monotonic()+15
  while time.monotonic()<deadline:
   try:os.kill(pid,0)
   except ProcessLookupError:break
   time.sleep(.2)
  else:
   try:os.killpg(pid,signal.SIGTERM)
   except ProcessLookupError:pass
 if project:
  ids=cmd(['docker','ps','-q','--filter','label=com.docker.compose.project='+project],check=False).stdout.split()
  if ids:cmd(['docker','stop','--time','8',*ids],check=False,timeout=30)
 emit(d,'interrupted-test-stopped',project=project)

def restore(d,who):
 # attempted is persisted BEFORE each update, covering a crash during Docker update.
 current={x['Id']:x for x in inspect([x['id'] for x in d['original']])}
 changed=[]
 for x in d['original']:
  if x['id'] not in d['attempted']:continue
  actual=current[x['id']]['HostConfig']['CpusetCpus']
  if actual==x['cpuset'] and x['id'] not in d.get('updated',[]):continue
  for attempt in range(3):
   r=cmd(['docker','update','--cpuset-cpus','0-9',x['id']],check=False)
   got=inspect([x['id']])[0]['HostConfig']['CpusetCpus']
   emit(d,'restore-attempt',who=who,name=x['name'],attempt=attempt+1,code=r.returncode,cpuset=got)
   if got=='0-9':break
  else:raise RuntimeError('Cannot restore '+x['name'])
  changed.append(x['id'])
 final=inspect([x['id'] for x in d['original']]);out=[]
 for f in final:
  x=next(x for x in d['original'] if x['id']==f['Id']);b=brief(f);expected='0-9' if x['id'] in changed or x['id'] in d.get('updated',[]) else x['cpuset']
  assert b['cpuset']==expected,(b,expected)
  for key in ['pid','started','restarts','running']:assert b[key]==x[key],(key,x,b)
  if b['running']:b['effectiveCpuAllowed']=allowed(x['id']);assert b['effectiveCpuAllowed']==expected
  out.append(b)
 cpus=int(cmd(['docker','info','--format','{{.NCPU}}']).stdout);assert cpus==10
 audit={'at':now(),'who':who,'restored':True,'dockerCpus':cpus,'load_started':d.get('load_started',False),'child_returncode':d.get('child_returncode'),'final':out,'migrateUnchanged':True,'identitiesPidsRestartsUnchanged':True}
 save(d['audit'],audit);pathlib.Path(d['done']).write_text('restored\n');emit(d,'restore-verified',**audit)
 return audit

if len(sys.argv)>1 and sys.argv[1]=='--child':
 state=pathlib.Path(sys.argv[2]);child_state=json.loads(state.read_text())
 gate=pathlib.Path(child_state['work'])/'child-ready'
 deadline=time.monotonic()+30
 while not gate.exists():
  if pathlib.Path(child_state['done']).exists() or time.monotonic()>deadline:sys.exit(1)
  time.sleep(.05)
 if pathlib.Path(child_state['done']).exists():sys.exit(1)
 os.execv(sys.executable,[sys.executable,str(ROOT/'scripts/task-10/task10-load-15min.py')])

if len(sys.argv)>1 and sys.argv[1]=='--watchdog':
 state=pathlib.Path(sys.argv[2]);d=json.loads(state.read_text())
 with open(d['lock'],'a+') as lock:
  pathlib.Path(d['ready']).write_text('armed\n');fcntl.flock(lock,fcntl.LOCK_EX)
  if not pathlib.Path(d['done']).exists():
   d=json.loads(state.read_text());emit(d,'watchdog-recovery');stop_child(d);restore(d,'watchdog')
 sys.exit(0)

assert sys.argv[1:] in ([], ['--preflight']), 'Usage: task10-performance-run.py [--preflight]'
stamp=datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
ids=cmd(['docker','ps','-aq','--filter','label=com.docker.compose.project=node-nest']).stdout.split();orig=[brief(x) for x in inspect(ids)];running=[x for x in orig if x['running']];stopped=[x for x in orig if not x['running']]
assert len(running)==8 and len(stopped)==1 and stopped[0]['name']=='/node-nest-migrate-1';assert all(x['cpuset']==('0-9' if x['running'] else '') for x in orig)
assert int(cmd(['docker','info','--format','{{.NCPU}}']).stdout)==10
allrunning=json.loads(cmd(['docker','inspect',*cmd(['docker','ps','-q']).stdout.split()]).stdout);assert {x['Id'] for x in allrunning}=={x['id'] for x in running},'Unexpected other running containers'
for x in running:x['effectiveCpuAllowedBefore']=allowed(x['id']);assert x['effectiveCpuAllowedBefore']=='0-9'
if '--preflight' in sys.argv:
 print(json.dumps({'preflight':'PASS','dockerCpus':10,'primary':orig,'fixture':'scripts/task-10/fixtures/performance.json'}));sys.exit(0)
work=pathlib.Path(tempfile.mkdtemp(prefix='task10-performance-'))
print(json.dumps({'work':str(work),'profile':'132605Z'}),flush=True)
initial=ROOT/'docs/task-10-evidence'/('apicpu900control-'+stamp+'-original-bindings.json');save(initial,{'at':now(),'original':orig,'approvedRestoration':'0-9 for modified running containers only; migrate stays empty'})
d={'work':str(work),'state':str(work/'state.json'),'lock':str(work/'restore.lock'),'ready':str(work/'watchdog.ready'),'done':str(work/'restored.done'),'audit':str(work/'restoration.json'),'log':str(work/'events.jsonl'),'console':str(work/'load-console.txt'),'original':orig,'attempted':[],'updated':[],'load_started':False,'stamp':stamp};save(d['state'],d)
lock=open(d['lock'],'a+');fcntl.flock(lock,fcntl.LOCK_EX)
watchlog=open(work/'watchdog-console.txt','w');watch=subprocess.Popen([sys.executable,__file__,'--watchdog',d['state']],stdout=watchlog,stderr=subprocess.STDOUT,start_new_session=True)
class Interrupted(BaseException):pass
def interrupt(sig,frame):raise Interrupted('Signal '+str(sig))
signal.signal(signal.SIGINT,interrupt);signal.signal(signal.SIGTERM,interrupt)
child=None;exitcode=1
try:
 deadline=time.monotonic()+5
 while not pathlib.Path(d['ready']).exists():
  assert watch.poll() is None,'Watchdog failed before arming'
  if time.monotonic()>deadline:raise RuntimeError('Watchdog not armed')
  time.sleep(.05)
 emit(d,'restoration-armed',watchdogPid=watch.pid,originalBindings=str(initial))
 for x in running:
  d['attempted'].append(x['id']);save(d['state'],d)
  cmd(['docker','update','--cpuset-cpus','6-9',x['id']]);f=brief(inspect([x['id']])[0]);assert f['cpuset']=='6-9'
  for k in ['pid','started','restarts','running']:assert f[k]==x[k],(k,x,f)
  d['updated'].append(x['id']);save(d['state'],d);emit(d,'pin-applied',**f)
 pinned=inspect(ids)
 for f in pinned:
  x=next(x for x in orig if x['id']==f['Id']);assert f['HostConfig']['CpusetCpus']==('6-9' if x['running'] else '')
  if x['running']:assert allowed(x['id'])=='6-9'
 save(ROOT/'docs/task-10-evidence'/('apicpu900control-'+stamp+'-pinned.json'),{'at':now(),'containers':[brief(x) for x in pinned],'allEightEffectiveAllowed':'6-9','migrateCpuset':''})
 emit(d,'all-pins-verified')
 env=dict(os.environ,TASK10_LOAD_RATE='500',TASK10_LOAD_SECONDS='900',TASK10_LOAD_FIXTURE=str(ROOT/'scripts/task-10/fixtures/performance.json'),TASK10_LOAD_ADMISSION_LIMIT='10',TASK10_LOAD_SPLIT_CPU='1',TASK10_LOAD_DEDICATED_API_CPU='1',TASK10_DIAG_WORK=str(work))
 env.pop('TASK10_LOAD_BASELINE',None)
 env.pop('TASK10_PUBLISHER_CHECK',None)
 output=open(d['console'],'w');child=subprocess.Popen([sys.executable,__file__,'--child',d['state']],cwd=ROOT,env=env,stdout=output,stderr=subprocess.STDOUT,start_new_session=True)
 d['child_pid']=child.pid;d['load_started']=True;save(d['state'],d);(work/'child-ready').write_text('ready\n');emit(d,'one-load-started',childPid=child.pid)
 while child.poll() is None:time.sleep(.5)
 d['child_returncode']=child.returncode;save(d['state'],d);exitcode=child.returncode;emit(d,'load-process-ended',returncode=child.returncode)
except BaseException as e:
 emit(d,'controller-failure',error=repr(e));traceback.print_exc()
 if child is not None and child.poll() is None:stop_child(d);child.wait(timeout=30)
finally:
 signal.signal(signal.SIGINT,signal.SIG_IGN);signal.signal(signal.SIGTERM,signal.SIG_IGN)
 try:
  restore(d,'controller');dest=ROOT/'docs/task-10-evidence'
  for src,suffix in [(d['audit'],'restoration.json'),(d['log'],'control.jsonl')]:
   (dest/('apicpu900control-'+stamp+'-'+suffix)).write_bytes(pathlib.Path(src).read_bytes())
 finally:fcntl.flock(lock,fcntl.LOCK_UN);lock.close()
 watch.wait(timeout=60);watchlog.close()
print(json.dumps({'work':str(work),'restored':pathlib.Path(d['done']).exists(),'returncode':exitcode,'load_runs':int(d['load_started'])}),flush=True)
sys.exit(exitcode)
