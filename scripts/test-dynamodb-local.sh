#!/usr/bin/env bash
# Fresh, loopback-only namespace; no public internal-entry option.
set -euo pipefail
[[ $# == 0 ]] || { echo 'No arguments accepted' >&2; exit 2; }
root=$(cd "$(dirname "$0")/.." && pwd)
: "${JAVA_HOME:?Set JAVA_HOME}" "${MAVEN_HOME:?Set MAVEN_HOME}" "${DDB_LOCAL_ARCHIVE:?Set DDB_LOCAL_ARCHIVE}"
archive=$(realpath "$DDB_LOCAL_ARCHIVE")
printf '%s  %s\n' 7a94eb65f81aee270738751a4e5e3e6a7ad02a5d25194f55b83e08ec2ba6342b "$archive" | sha256sum -c -
original_ns=$(readlink /proc/self/ns/net)
exec env -i HOME="$HOME" PATH="$JAVA_HOME/bin:$MAVEN_HOME/bin:/usr/bin:/bin:/usr/sbin" JAVA_HOME="$JAVA_HOME" MAVEN_HOME="$MAVEN_HOME" DDB_LOCAL_ARCHIVE="$archive" ROOT="$root" ORIGINAL_NS="$original_ns" python3 - <<'PY'
import os, signal, subprocess, sys, tempfile, shutil, time
inner = r'''
import os, subprocess, sys, tarfile, socket, time, xml.etree.ElementTree as ET
from pathlib import Path
E=os.environ
if os.readlink('/proc/self/ns/net') == E['ORIGINAL_NS']:
 raise SystemExit('Not in a fresh network namespace')
subprocess.run(['ip','link','set','lo','up'],check=True)
links=subprocess.check_output(['ip','-o','link','show'],text=True).splitlines()
if len(links)!=1 or links[0].split(':')[1].strip()!='lo': raise SystemExit('Unexpected interface')
for family in ('-4','-6'):
 if subprocess.check_output(['ip',family,'route','show'],text=True).strip(): raise SystemExit('Unexpected route')
work=E['WORK']
with tarfile.open(E['DDB_LOCAL_ARCHIVE'],'r:gz') as t:
 for m in t:
  if m.name.startswith('/') or '..' in m.name.split('/') or not (m.isfile() or m.isdir()): raise SystemExit('Unsafe archive member: '+m.name)
subprocess.run(['tar','-xzf',E['DDB_LOCAL_ARCHIVE'],'-C',work,'--no-same-owner','--no-same-permissions'],check=True)
with socket.socket() as s:
 s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
# Namespace starts with no services; random port is never shared with host.
log=open(work+'/server.log','w')
server=subprocess.Popen([E['JAVA_HOME']+'/bin/java','-Djava.library.path='+work+'/DynamoDBLocal_lib','-Djava.net.preferIPv4Stack=true','-jar',work+'/DynamoDBLocal.jar','-port',str(port),'-inMemory','-sharedDb','-disableTelemetry'],stdout=log,stderr=subprocess.STDOUT)
try:
 for _ in range(90):
  if server.poll() is not None: raise RuntimeError('Emulator exited')
  try:
   with socket.create_connection(('127.0.0.1',port),timeout=.2): break
  except OSError: time.sleep(.2)
 else: raise RuntimeError('Emulator startup timeout')
 E.update(DDB_ISOLATED_TEST='yes',DDB_ORIGINAL_NS=E['ORIGINAL_NS'],DDB_TEST_PORT=str(port),AWS_EC2_METADATA_DISABLED='true',AWS_ACCESS_KEY_ID='fake',AWS_SECRET_ACCESS_KEY='fake',AWS_REGION='us-east-1')
 report=Path(E['ROOT'])/'ddbkfcon-connector/target/surefire-reports/TEST-io.github.himgang.ddbkfcon.DynamoLocalStreamIT.xml'
 report.unlink(missing_ok=True)
 subprocess.run([E['MAVEN_HOME']+'/bin/mvn','-o','-Duser.home='+E['HOME'],'-Dmaven.repo.local='+E['HOME']+'/.m2/repository','-Dtest=DynamoLocalStreamIT','-Dsurefire.failIfNoSpecifiedTests=false','test'],cwd=E['ROOT'],check=True)
 r=ET.parse(report).getroot()
 cases=r.findall('testcase')
 if (r.get('tests') != '1' or any(r.get(k) != '0' for k in ('failures','errors','skipped'))
     or len(cases) != 1 or cases[0].get('classname') != 'io.github.himgang.ddbkfcon.DynamoLocalStreamIT'
     or cases[0].get('name') != 'localStreamToConnectJson'
     or any(cases[0].find(k) is not None for k in ('failure','error','skipped'))):
  raise RuntimeError('Integration report does not contain exactly the expected passing test')
 print('Verified integration report:',r.attrib,flush=True)
except BaseException:
 log.flush()
 print(Path(work+'/server.log').read_text(errors='replace'),file=sys.stderr)
 raise
finally:
 server.terminate()
 try: server.wait(timeout=5)
 except subprocess.TimeoutExpired: server.kill(); server.wait()
'''
work=tempfile.mkdtemp(prefix='ddblocal-isolated.',dir=os.path.join(os.environ['HOME'],'.hermes/cache/scratch'))
env=dict(os.environ, WORK=work)
proc=None
interrupted=None
def stop(sig, frame):
 global interrupted
 interrupted=sig
 raise KeyboardInterrupt
signal.signal(signal.SIGTERM,stop); signal.signal(signal.SIGINT,stop)
def exited():
 # WNOWAIT keeps the leader's PID reserved until all group signaling is done.
 return os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None
def live_members(pgid):
 # /proc is a snapshot, but a reserved leader prevents reuse of this group ID.
 for name in os.listdir('/proc'):
  if not name.isdigit(): continue
  try:
   stat=open('/proc/'+name+'/stat').read()
  except FileNotFoundError: continue
  fields=stat[stat.rfind(')')+2:].split()
  if int(fields[2]) == pgid and fields[0] not in ('Z','X'): return True
 return False
def wait_group(seconds):
 deadline=time.monotonic()+seconds
 while True:
  try:
   if not live_members(proc.pid): return True
  except (OSError, ValueError, IndexError): return False
  if time.monotonic() >= deadline: return False
  time.sleep(.1)
rc=1
try:
 signal.pthread_sigmask(signal.SIG_BLOCK,{signal.SIGTERM,signal.SIGINT})
 try: proc=subprocess.Popen(['unshare','--user','--map-root-user','--net','--fork','python3','-c',inner],env=env,start_new_session=True,
                            preexec_fn=lambda: signal.pthread_sigmask(signal.SIG_UNBLOCK,{signal.SIGTERM,signal.SIGINT}))
 finally: signal.pthread_sigmask(signal.SIG_UNBLOCK,{signal.SIGTERM,signal.SIGINT})
 deadline=time.monotonic()+240
 while not exited():
  if time.monotonic() >= deadline:
   print('Runner timed out',file=sys.stderr); rc=124; break
  time.sleep(.1)
 else:
  # Read exit status without reaping the group leader.
  status=os.waitid(os.P_PID,proc.pid,os.WEXITED | os.WNOWAIT)
  rc=status.si_status if status.si_code == os.CLD_EXITED else 128+status.si_status
except KeyboardInterrupt:
 rc=128+(interrupted or signal.SIGINT)
finally:
 signal.signal(signal.SIGTERM,signal.SIG_IGN); signal.signal(signal.SIGINT,signal.SIG_IGN)
 safe=True
 if proc:
  try: os.killpg(proc.pid,signal.SIGTERM)
  except ProcessLookupError: pass
  if not wait_group(5):
   try: os.killpg(proc.pid,signal.SIGKILL)
   except ProcessLookupError: pass
   safe=wait_group(5)
  if safe:
   try: proc.wait(timeout=1)
   except subprocess.TimeoutExpired: safe=False
 if safe:
  shutil.rmtree(work)
 else:
  print('Could not confirm process group exited; retaining temporary directory: '+work,file=sys.stderr)
  if rc == 0: rc=1
sys.exit(rc)
PY
