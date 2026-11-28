"""X7 process supervision, liveness reporting and local research-only backups."""
import json, os, sqlite3, threading, time, shutil, tempfile, zipfile
from pathlib import Path
from contextlib import closing

DB_FILES=('x7_research.sqlite3','x7_pricing.sqlite3','x7_weather.sqlite3','x7_weather_chi.sqlite3','x7_weather_mia.sqlite3','x7_multi.sqlite3','x7_challenge.sqlite3','x7_precision_v25.sqlite3')
JOURNALS=('observations.csv','pending_observations.json','ema_atr_10.jsonl','ema_atr_30.jsonl','ema_atr_60.jsonl','flow30_v14.jsonl','confluence30_v14.jsonl','prepare30_v15.jsonl','exit30_v17.jsonl','paper_v7.jsonl','probability_v9.jsonl')

def atomic_json(path,data):
    tmp=path.with_name(path.name+'.tmp')
    with tmp.open('w') as f:
        json.dump(data,f,allow_nan=False);f.flush();os.fsync(f.fileno())
    os.replace(tmp,path)

class Supervisor:
    def __init__(self):self.lock=threading.Lock();self.jobs={}
    def start(self,name,target,args=()):
        with self.lock:
            if name in self.jobs:return
            self.jobs[name]={'running':False,'restarts':0,'error':'','started':0}
            threading.Thread(target=self._loop,args=(name,target,args),name='x7-'+name,daemon=True).start()
    def _loop(self,name,target,args):
        delay=2
        while True:
            with self.lock:self.jobs[name].update(running=True,started=time.time())
            began=time.monotonic()
            try:
                target(*args);reason='Worker returned unexpectedly'
            except Exception as exc:reason=type(exc).__name__
            with self.lock:
                j=self.jobs[name];j.update(running=False,error=reason,restarts=j['restarts']+1)
            if time.monotonic()-began>60:delay=2
            time.sleep(delay);delay=min(60,delay*2)
    def snapshot(self):
        with self.lock:return {k:dict(v) for k,v in self.jobs.items()}

def mounted(path):
    # A separate mounted filesystem is evidence, not a guarantee, of durable storage.
    p=Path(path).resolve()
    return any(x!=Path(x.anchor) and os.path.ismount(x) for x in (p,*p.parents))

def feed_status(name,at,now,limit,detail='',bad=False):
    try:age=round(now-float(at),1) if at else None
    except (ValueError,TypeError,OverflowError):age=None
    return dict(name=name,age=age,status='STALE' if age is None or not 0<=age<=limit else 'DEGRADED' if bad else 'FRESH',detail=str(detail)[:140])

class Reliability:
    def __init__(self):
        self.lock=threading.Lock();self.started=time.time();self.heartbeat={};self.backup={};self.path=None;self.backup_path=None
    def configure(self,path):
        self.path=Path(path).resolve();self.path.mkdir(parents=True,exist_ok=True)
        self.backup_path=self.path/'x7_backups';self.backup_path.mkdir(exist_ok=True)
        try:
            old=json.loads((self.path/'x7_heartbeat.json').read_text());self.heartbeat=dict(last=old.get('last',0),gaps=int(old.get('gaps',0)),last_gap=old.get('last_gap'),boots=int(old.get('boots',0))+1)
        except (OSError,ValueError,TypeError):self.heartbeat=dict(last=0,gaps=0,last_gap=None,boots=1)
        try:self.backup=json.loads((self.backup_path/'status.json').read_text())
        except (OSError,ValueError):self.backup={}
    def beat(self,now):
        with self.lock:
            h=dict(self.heartbeat);last=h.get('last',0)
            if last and now-last>90:h.update(gaps=h.get('gaps',0)+1,last_gap=round(now-last))
            h['last']=now
            try:atomic_json(self.path/'x7_heartbeat.json',h);h['error']=''
            except OSError:h['error']='Heartbeat storage unavailable'
            self.heartbeat=h
    def heartbeat_loop(self):
        while True:self.beat(time.time());time.sleep(30)
    def backup_once(self,data_lock,now=None):
        now=time.time() if now is None else now
        # Online SQLite backup uses a separate connection, includes committed WAL data.
        # Copy only enumerated research files, never env files, keys, source, or arbitrary paths.
        tmp=None;files=[]
        try:
            if shutil.disk_usage(self.path).free<32*1024*1024:raise OSError('Insufficient free space')
            with tempfile.TemporaryDirectory(dir=self.backup_path,prefix='.work-') as directory:
                stage=Path(directory)
                for name in DB_FILES:
                    src=self.path/name
                    if not src.is_file() or src.is_symlink():continue
                    with closing(sqlite3.connect(src.as_uri()+'?mode=ro',uri=True,timeout=5)) as source, closing(sqlite3.connect(stage/name)) as dest:
                        deadline=time.monotonic()+30
                        def progress(status,remaining,total):
                            if time.monotonic()>deadline:raise TimeoutError('SQLite backup timeout')
                        source.backup(dest,pages=128,progress=progress,sleep=.05)
                        if dest.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise sqlite3.DatabaseError('Backup integrity check failed')
                    files.append(name)
                # Journals are append-only under dashboard lock. Copy their committed prefixes
                # while holding the lock, so no line is cut in half. Skip symlinks.
                with data_lock:
                    for name in JOURNALS:
                        src=self.path/name
                        if src.is_file() and not src.is_symlink():shutil.copyfile(src,stage/name);files.append(name)
                if not files:raise ValueError('No research files yet')
                manifest={'created_at':now,'files':files,'note':'Per-file consistent research snapshots; not an atomic cross-database snapshot. No credentials.'}
                tmp=self.backup_path/'.latest.tmp'
                with zipfile.ZipFile(tmp,'w',compression=zipfile.ZIP_DEFLATED) as z:
                    for name in files:z.write(stage/name,name)
                    z.writestr('manifest.json',json.dumps(manifest))
                with zipfile.ZipFile(tmp) as z:
                    if z.testzip() is not None:raise OSError('Archive integrity check failed')
                # Keep latest and previous successful archives. Publish via atomic rename.
                latest=self.backup_path/'latest.zip'
                if latest.exists():
                    prev=self.backup_path/'.previous.tmp';shutil.copyfile(latest,prev);os.replace(prev,self.backup_path/'previous.zip')
                os.replace(tmp,latest)
                result={'at':now,'files':len(files),'bytes':latest.stat().st_size,'error':''}
                atomic_json(self.backup_path/'status.json',result)
                with self.lock:self.backup=result
        except (OSError,ValueError,sqlite3.Error,TimeoutError,zipfile.BadZipFile) as exc:
            with self.lock:self.backup=dict(self.backup,error=type(exc).__name__+': backup not completed',attempt=now)
        finally:
            if tmp is not None:tmp.unlink(missing_ok=True)
    def backup_loop(self,data_lock):
        time.sleep(45)
        while True:
            self.backup_once(data_lock)
            with self.lock:err=self.backup.get('error')
            time.sleep(120 if err else 3600)
    def snapshot(self,now):
        with self.lock:hb=dict(self.heartbeat);backup=dict(self.backup)
        path=self.path
        try:free=shutil.disk_usage(path).free if path else None
        except OSError:free=None
        return dict(uptime=max(0,round(now-self.started)),heartbeat=hb,backup=backup,backup_available=bool(self.backup_path and (self.backup_path/'latest.zip').is_file()),storage='Separate mount detected' if path and mounted(path) else 'No separate disk detected',free_bytes=free)
