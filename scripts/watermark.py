"""Expérience isolée : retard de 15 min après avancement effectif du watermark."""
import json
import uuid
from datetime import datetime, timezone, timedelta
from kafka import KafkaProducer
from common import session, parsed, kafka_source, ROOT, F, save_json

spark = session('UrgenceNet-Watermark-Experiment')
run = uuid.uuid4().hex[:8]
base = datetime.now(timezone.utc).replace(microsecond=0)
topic = 'urgences-watermark-demo'
producer = KafkaProducer(bootstrap_servers='kafka:29092', acks='all',
                          value_serializer=lambda x: json.dumps(x).encode())
data = (parsed(kafka_source(spark, topic)).filter(F.col('visit_id').startswith('WM-'+run))
        .withWatermark('event_time','10 minutes').groupBy(F.window('event_time','1 minute')).count())
q = (data.writeStream.format('memory').queryName('watermark_experiment').outputMode('append')
     .option('checkpointLocation',f'{ROOT}/checkpoints/watermark-{run}').start())
steps = []


def send(label, minutes):
    event = dict(visit_id=f'WM-{run}-{label}', patient_id='P-WM', facility_id='F-001',
                 city='Casablanca',status='ARRIVED',priority=None,wait_minutes=None,
                 department='Cardiologie',desk_id=None,transfer_to=None,
                 event_time=(base+timedelta(minutes=minutes)).isoformat())
    metadata=producer.send(topic,value=event,partition=0).get(timeout=30)
    q.processAllAvailable()
    record=dict(label=label,event=event,kafka_offset=metadata.offset,progress=list(q.recentProgress))
    steps.append(record)
    print(json.dumps(record,default=str),flush=True)


try:
    send('initial',0)
    send('advance',30)
    send('advance_again',31)
    # À ce stade le watermark est autour de base+21min. L'événement base+16
    # a 15 min de retard par rapport au maximum base+31 et doit être rejeté.
    previous=list(q.recentProgress)
    before=sum(s.get('numRowsDroppedByWatermark',0) for p in previous for s in p.get('stateOperators',[]))
    send('late_15min',16)
    recent=list(q.recentProgress)
    dropped=sum(s.get('numRowsDroppedByWatermark',0) for p in recent for s in p.get('stateOperators',[]))
    result=dict(run_id=run,steps=steps,dropped_total_recent=dropped,
                assertion_late_dropped=dropped>before,
                note='Expérience accélérée isolée ; le rejet dépend du watermark effectivement atteint.')
    save_json('watermark_experiment.json',result)
    spark.sql('SELECT * FROM watermark_experiment ORDER BY window').show(truncate=False)
    assert result['assertion_late_dropped'], 'Le rejet tardif doit être observé dans les métriques Spark.'
finally:
    q.stop()
    producer.close()
    spark.stop()
