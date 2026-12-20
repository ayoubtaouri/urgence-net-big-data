"""Reprendre après un échec sans republier de messages ni refaire la pause."""
import argparse
import json
import subprocess
import sys
import time
import shutil
from pathlib import Path
from datetime import datetime,timezone

root=Path('/workspace');proof=root/'preuves'
stages=[
    ('05_audit',[sys.executable,'-u','scripts/verify.py','--label','reprise']),
    ('05_tumbling',[sys.executable,'-u','scripts/streaming.py','tumbling','--available-now']),
    ('05_sliding',[sys.executable,'-u','scripts/streaming.py','sliding','--available-now']),
    ('05_sessions',[sys.executable,'-u','scripts/streaming.py','sessions','--available-now']),
    ('05_inspection',[sys.executable,'-u','scripts/streaming.py','inspect']),
    ('05_gold_validation',[sys.executable,'-u','scripts/validate_gold.py']),
    ('06_graphframes',[sys.executable,'-u','scripts/graphs.py']),
    ('06_graphx',['bash','scripts/graphx.sh']),
    ('06_validation',[sys.executable,'-u','scripts/final_metrics.py']),
]
p=argparse.ArgumentParser();p.add_argument('--from-step',choices=[s[0] for s in stages],default='05_audit');args=p.parse_args()
status=json.loads((proof/'execution_status.json').read_text())
status.update(state='running',resumed_from=args.from_step)
status.pop('error',None);status.pop('finished_at',None)
def save():
    (proof/'execution_status.json').write_text(json.dumps(status,ensure_ascii=False,indent=2),encoding='utf-8')
save()
try:
    start_index=[s[0] for s in stages].index(args.from_step)
    for name,command in stages[start_index:]:
        path=proof/(name+'.log')
        if path.exists():
            archive=proof/'attempts';archive.mkdir(exist_ok=True)
            shutil.copy2(path,archive/(name+'_'+datetime.now(timezone.utc).strftime('%H%M%S')+'.log'))
        entry=dict(name=name,command=command,started_at=datetime.now(timezone.utc).isoformat(),resumed=True)
        status['steps'].append(entry);save();start=time.monotonic()
        print('START',name,flush=True)
        with path.open('w',encoding='utf-8') as output:
            result=subprocess.run(command,cwd=root,stdout=output,stderr=subprocess.STDOUT)
        entry.update(exit_code=result.returncode,seconds=round(time.monotonic()-start,2));save()
        if result.returncode:
            print(path.read_text(encoding='utf-8')[-10000:],flush=True)
            raise RuntimeError('Échec '+name)
        print('OK',name,entry['seconds'],flush=True)
    status['state']='passed'
except Exception as error:
    status.update(state='failed',error=str(error));raise
finally:
    status['finished_at']=datetime.now(timezone.utc).isoformat();save()
