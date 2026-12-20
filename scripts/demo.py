"""Démonstration réelle, journalisée, avec arrêt de 120 s des consommateurs.

Lancer dans Docker : python -u scripts/demo.py
Ne supprime ni les volumes ni les checkpoints. Une nouvelle exécution reprend
les offsets existants ; elle ajoute un run-id producteur distinct.
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT=Path('/workspace')
LOGS=ROOT/'preuves'
LOGS.mkdir(exist_ok=True)
status={'started_at':datetime.now(timezone.utc).isoformat(),'steps':[],'state':'running'}


def save():
    (LOGS/'execution_status.json').write_text(json.dumps(status,ensure_ascii=False,indent=2),encoding='utf-8')


def step(name,*command):
    print('START',name,flush=True)
    start=time.monotonic()
    entry=dict(name=name,command=list(command),started_at=datetime.now(timezone.utc).isoformat())
    status['steps'].append(entry);save()
    with (LOGS/(name+'.log')).open('w',encoding='utf-8') as log:
        result=subprocess.run(command,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT,env={**os.environ,'PYTHONUNBUFFERED':'1'})
    entry.update(exit_code=result.returncode,seconds=round(time.monotonic()-start,2))
    save()
    if result.returncode:
        print((LOGS/(name+'.log')).read_text(encoding='utf-8')[-12000:],flush=True)
        raise RuntimeError(f'Échec {name}, voir preuves/{name}.log')
    print('OK',name,entry['seconds'],flush=True)


def snapshot_checkpoint(name):
    import boto3
    s3=boto3.client('s3',endpoint_url='http://minio:9000',aws_access_key_id='minioadmin',aws_secret_access_key='minioadmin123')
    contents={}
    for stage in ['bronze_raw','silver_clean']:
        keys=[]
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket='lake',Prefix=f'checkpoints/{stage}/commits/'):
            keys.extend(o['Key'] for o in page.get('Contents',[]) if o['Key'].rsplit('/',1)[-1].isdigit())
        if keys:
            key=max(keys,key=lambda k:int(k.rsplit('/',1)[-1])).replace('/commits/','/offsets/')
            contents[stage]=dict(key=key,contents=s3.get_object(Bucket='lake',Key=key)['Body'].read().decode())
    (LOGS/(name+'.json')).write_text(json.dumps(contents,indent=2),encoding='utf-8')


producer=None
try:
    save()
    step('00_initialisation',sys.executable,'-u','scripts/bootstrap.py')
    step('00_reference',sys.executable,'-u','scripts/history_reference.py')
    step('01_batch',sys.executable,'-u','scripts/batch.py')
    step('04_watermark',sys.executable,'-u','scripts/watermark.py')
    producer_log=(LOGS/'04_producteur.log').open('w',encoding='utf-8')
    producer=subprocess.Popen([sys.executable,'-u','data/producer.py','--mode','kafka','--bootstrap-servers','kafka:29092',
                               '--rate','20','--speed','120','--clock-file','/workspace/preuves/producer_clock.json'],cwd=ROOT,stdout=producer_log,stderr=subprocess.STDOUT)
    status['producer_pid']=producer.pid;save()
    step('04_bronze_avant',sys.executable,'-u','scripts/streaming.py','bronze','--seconds','65')
    step('05_silver_avant',sys.executable,'-u','scripts/streaming.py','silver','--seconds','65')
    snapshot_checkpoint('05_checkpoints_avant_pause')
    print('PAUSE CONSOMMATEURS 120 SECONDES ; producteur toujours actif',flush=True)
    pause=time.monotonic()
    # La pause fait partie de l'expérience demandée, elle est journalisée.
    for i in range(12):
        if producer.poll() is not None:
            raise RuntimeError('Le producteur est arrêté pendant la pause')
        time.sleep(10)
        print('Pause',i*10+10,'/120s',flush=True)
    status['recovery_pause_seconds']=time.monotonic()-pause;save()
    step('04_bronze_reprise',sys.executable,'-u','scripts/streaming.py','bronze','--seconds','65')
    step('05_silver_reprise',sys.executable,'-u','scripts/streaming.py','silver','--seconds','65')
    producer.terminate();producer.wait(timeout=30);producer_log.close();producer=None
    step('04_bronze_drain',sys.executable,'-u','scripts/streaming.py','bronze','--available-now')
    step('05_silver_drain',sys.executable,'-u','scripts/streaming.py','silver','--available-now')
    snapshot_checkpoint('05_checkpoints_apres_reprise')
    step('05_audit',sys.executable,'-u','scripts/verify.py','--label','reprise')
    for stage in ['tumbling','sliding','sessions']:
        step('05_'+stage,sys.executable,'-u','scripts/streaming.py',stage,'--available-now')
    step('05_inspection',sys.executable,'-u','scripts/streaming.py','inspect')
    step('05_gold_validation',sys.executable,'-u','scripts/validate_gold.py')
    step('06_graphframes',sys.executable,'-u','scripts/graphs.py')
    step('06_graphx','bash','scripts/graphx.sh')
    step('06_validation',sys.executable,'-u','scripts/final_metrics.py')
    status['state']='passed'
except Exception as error:
    status.update(state='failed',error=str(error))
    raise
finally:
    if producer is not None and producer.poll() is None:
        producer.terminate();producer.wait(timeout=30)
    status['finished_at']=datetime.now(timezone.utc).isoformat();save()
