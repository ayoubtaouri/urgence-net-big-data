"""Audit réel après arrêt du producteur et drainage Bronze/Silver."""
import argparse
import json
import boto3
from datetime import timezone
from kafka import KafkaConsumer, TopicPartition
from common import session, ROOT, F, save_json, save_table, parsed

p=argparse.ArgumentParser()
p.add_argument('--label',default='final')
args=p.parse_args()
spark=session('UrgenceNet-Audit-'+args.label)
raw=spark.read.json(f'{ROOT}/bronze/urgences_raw/').cache()
latest=raw.select(F.max(F.to_timestamp(F.get_json_object('value','$.event_time'))).alias('latest')).first().latest
if latest:
    save_json('producer_clock.json',dict(max_event_time=latest.replace(tzinfo=timezone.utc).isoformat()))
consumer=KafkaConsumer(bootstrap_servers='kafka:29092',enable_auto_commit=False)
partitions=[TopicPartition('urgences',p) for p in sorted(consumer.partitions_for_topic('urgences'))]
starts=consumer.beginning_offsets(partitions)
ends=consumer.end_offsets(partitions)
actual={r.partition:r.asDict() for r in raw.groupBy('partition').agg(F.min('offset').alias('first'),
           F.max('offset').alias('last'),F.count('*').alias('count'),F.countDistinct('offset').alias('unique')).collect()}
audit=[]
for tp in partitions:
    row=actual.get(tp.partition,dict(first=None,last=None,count=0,unique=0))
    row={k:v for k,v in row.items() if k!='partition'}
    expected=ends[tp]-starts[tp]
    ok=row['count']==row['unique']==expected and (expected==0 or (row['first']==starts[tp] and row['last']==ends[tp]-1))
    audit.append(dict(partition=tp.partition,kafka_start=starts[tp],kafka_end=ends[tp],expected=expected,**row,valid=ok))
consumer.close()
silver=spark.read.parquet(f'{ROOT}/silver/urgences_clean/').cache()
duplicates=silver.groupBy('visit_id','status').count().filter('count>1').count()
raw_unique=parsed(raw).select('visit_id','status').distinct().count()
save_table('audit_silver_status_'+args.label,silver.groupBy('status').count().orderBy('status'))
s3=boto3.client('s3',endpoint_url='http://minio:9000',aws_access_key_id='minioadmin',aws_secret_access_key='minioadmin123')
offsets=[]
for page in s3.get_paginator('list_objects_v2').paginate(Bucket='lake',Prefix='checkpoints/bronze_raw/offsets/'):
    for obj in page.get('Contents',[]):
        if obj['Key'].rsplit('/',1)[-1].isdigit():
            offsets.append(obj['Key'])
last=sorted(offsets,key=lambda x:int(x.rsplit('/',1)[-1]))[-3:]
offset_contents={key:s3.get_object(Bucket='lake',Key=key)['Body'].read().decode() for key in last}
result=dict(label=args.label,bronze_rows=raw.count(),silver_rows=silver.count(),silver_duplicate_keys=duplicates,
            raw_unique_event_keys=raw_unique,raw_duplicate_event_keys=raw.count()-raw_unique,
            unique_keys_not_in_silver=raw_unique-silver.count(),
            kafka_partitions=audit,checkpoint_offset_files=offset_contents,
            bronze_exact_offset_coverage=all(r['valid'] for r in audit),
            note='Bronze doit conserver tous les messages. Silver peut rejeter les événements hors watermark ; ce rejet est distinct de la reprise des offsets.')
print(json.dumps(result,ensure_ascii=False,indent=2),flush=True)
save_json('audit_'+args.label+'.json',result)
assert result['bronze_exact_offset_coverage'],'Offsets Kafka incomplets ou dupliqués dans Bronze'
assert duplicates==0,'Doublons dans Silver'
spark.stop()
