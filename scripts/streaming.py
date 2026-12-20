"""Parties 4-5. Une étape par processus : évite d'empiler des états streaming.

Les fenêtres consomment la Silver persistée ; un checkpoint distinct par sink.
"""
import argparse
import json
import time
from pathlib import Path
from common import session, facilities, ROOT, F, kafka_source, parsed, enrich, save_json, save_table


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('stage', choices=['bronze', 'silver', 'tumbling', 'sliding', 'sessions', 'inspect'])
    p.add_argument('--seconds', type=int, default=0, help='0 = reste actif')
    p.add_argument('--available-now', action='store_true')
    args = p.parse_args()
    spark = session('UrgenceNet-' + args.stage)
    queries = []
    progress = []

    def launch(df, name, fmt, path=None, mode='append', partitions=(), console=False):
        writer = (df.writeStream.queryName(name).format(fmt).outputMode(mode)
                  .option('checkpointLocation', f'{ROOT}/checkpoints/{name}'))
        if path:
            writer = writer.option('path', path)
        if partitions:
            writer = writer.partitionBy(*partitions)
        if console:
            writer = writer.option('truncate', False).option('numRows', 8)
        writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime='10 seconds')
        q = writer.start()
        queries.append(q)
        return q

    if args.stage == 'bronze':
        src = kafka_source(spark)
        raw = src.select(F.col('key').cast('string').alias('key'), F.col('value').cast('string').alias('value'),
                         'topic', 'partition', 'offset', F.col('timestamp').alias('kafka_timestamp'))
        launch(raw, 'bronze_raw', 'json', f'{ROOT}/bronze/urgences_raw/')
        launch(raw, 'console_raw', 'console', console=True)
        counts = parsed(src).filter("status = 'TRIAGED'").groupBy('city','priority').count()
        launch(counts, 'console_triage', 'console', mode='complete', console=True)
    elif args.stage == 'silver':
        # Les clés ne contiennent pas event_time : dropDuplicates conserve les clés
        # au-delà du watermark. Conforme à la consigne, mais état non borné.
        # Pour une exploitation longue : dropDuplicatesWithinWatermark (Spark 3.5).
        clean = (parsed(kafka_source(spark)).filter('event_time IS NOT NULL AND visit_id IS NOT NULL AND status IS NOT NULL')
                 .withWatermark('event_time','10 minutes').dropDuplicates(['visit_id','status']))
        launch(enrich(clean, facilities(spark)), 'silver_clean', 'parquet',
               f'{ROOT}/silver/urgences_clean/', partitions=('city','date'))
    elif args.stage in ('tumbling','sliding','sessions'):
        # Schéma du résultat enrichi, lu une fois en batch, puis source fichier.
        path = f'{ROOT}/silver/urgences_clean/'
        schema = spark.read.parquet(path).schema
        data = spark.readStream.schema(schema).parquet(path).withWatermark('event_time','10 minutes')
        keys = ['facility_id','city','hospital_group']
        if args.stage == 'tumbling':
            kpi = (data.groupBy(F.window('event_time','10 minutes'), *keys)
                   .agg(F.sum(F.when(F.col('status')=='ARRIVED',1).otherwise(0)).alias('passages'),
                        F.avg(F.when(F.col('status')=='CARE_STARTED',F.col('wait_minutes'))).alias('attente_moyenne'),
                        F.sum(F.when(F.col('status')=='CARE_STARTED',1).otherwise(0)).alias('prises_en_charge')))
            launch(kpi, 'gold_tumbling', 'delta', f'{ROOT}/gold/kpi_facility_10min/')
        elif args.stage == 'sliding':
            kpi = (data.filter("status='TRIAGED'")
                   .groupBy(F.window('event_time','10 minutes','5 minutes'), *keys)
                   .agg(F.count('*').alias('triages'), F.sum(F.when(F.col('priority')<=2,1).otherwise(0)).alias('prioritaires'))
                   .withColumn('taux_prioritaires',F.col('prioritaires')/F.col('triages')))
            launch(kpi, 'gold_sliding', 'parquet', f'{ROOT}/gold/priority_sliding/')
        else:
            kpi = (data.filter("status='TRIAGED' AND desk_id IS NOT NULL")
                   .groupBy(F.session_window('event_time','5 minutes').alias('session'), 'desk_id')
                   .agg(F.count('*').alias('triages'))
                   .withColumn('duree_minutes',(F.col('session.end').cast('long')-F.col('session.start').cast('long'))/60.0))
            launch(kpi, 'gold_sessions', 'parquet', f'{ROOT}/gold/desk_sessions/')
    else:
        save_table('delta_kpi',spark.read.format('delta').load(f'{ROOT}/gold/kpi_facility_10min/').orderBy('window','facility_id'))
        save_table('delta_history',spark.sql(f"DESCRIBE HISTORY delta.`{ROOT}/gold/kpi_facility_10min/`"))
        save_table('sliding_kpi',spark.read.parquet(f'{ROOT}/gold/priority_sliding/').orderBy('window','facility_id'))
        save_table('sessions_kpi',spark.read.parquet(f'{ROOT}/gold/desk_sessions/').orderBy('session','desk_id'))
        spark.stop()
        return

    started = time.monotonic()
    observed = set()
    try:
        while any(q.isActive for q in queries):
            for q in queries:
                if q.exception():
                    raise q.exception()
                for item in q.recentProgress:
                    key = (str(q.id), item['batchId'])
                    if key not in observed:
                        observed.add(key)
                        progress.append(dict(query=q.name, **item))
                        print('PROGRESS ' + json.dumps(dict(query=q.name, **item),default=str), flush=True)
                # Sauvegarde incrémentale : les preuves survivent à un arrêt.
                save_json(f'progress_{args.stage}.json', progress)
            if args.seconds and time.monotonic()-started >= args.seconds:
                break
            time.sleep(1)
        for q in queries:
            if q.exception():
                raise q.exception()
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
            for item in q.recentProgress:
                key=(str(q.id),item['batchId'])
                if key not in observed:
                    observed.add(key)
                    progress.append(dict(query=q.name,**item))
        save_json(f'progress_{args.stage}.json', progress)
        spark.stop()


if __name__ == '__main__':
    main()
