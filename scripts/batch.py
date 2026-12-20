"""Reproduction batch des parties 1-3, sans modifier le notebook d'origine."""
import json
from time import perf_counter
from common import session, facilities, EVENT_SCHEMA, ROOT, F, enrich, save_table, save_json

spark = session('UrgenceNet-Batch-Validation')
sc = spark.sparkContext
lines = sc.textFile(f'{ROOT}/bronze/history/urgences_history.jsonl')
events = lines.map(json.loads)
care = events.filter(lambda e: e['status'] == 'CARE_STARTED')
start = perf_counter()
means = (care.map(lambda e: (e['city'], (e['wait_minutes'], 1)))
         .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
         .mapValues(lambda a: a[0] / a[1]).collect())
rdd_seconds = perf_counter() - start
print('RDD moyennes :', sorted(means))
print('Lineage :', care.map(lambda e: (e['city'], 1)).reduceByKey(lambda a,b:a+b).toDebugString().decode())
print('Priorités :', sorted(events.filter(lambda e:e['status']=='TRIAGED').map(lambda e:(e['priority'],1)).reduceByKey(lambda a,b:a+b).collect()))
print('Top 5 :', care.map(lambda e:(e['facility_id'],1)).reduceByKey(lambda a,b:a+b).takeOrdered(5,key=lambda x:(-x[1],x[0])))
df = spark.read.schema(EVENT_SCHEMA).json(f'{ROOT}/bronze/history/urgences_history.jsonl')
df.printSchema()
start = perf_counter()
result = df.filter("status = 'CARE_STARTED'").groupBy('city').agg(F.avg('wait_minutes').alias('mean')).collect()
df_seconds = perf_counter() - start
assert dict(means) == {r.city:r['mean'] for r in result}
df.createOrReplaceTempView('urgences')
save_table('batch_moyennes_sql', spark.sql("SELECT city, count(*) AS n, avg(wait_minutes) AS moyenne FROM urgences WHERE status='CARE_STARTED' GROUP BY city ORDER BY city"))
joined = enrich(df, facilities(spark))
joined.explain(True)
save_table('batch_type_ville', joined.filter("status='CARE_STARTED'").groupBy('city','facility_type').agg(F.count('*').alias('n'),F.avg('wait_minutes').alias('attente')).orderBy('city','facility_type'))
clean = df.dropDuplicates(['visit_id', 'status'])
before, after = df.count(), clean.count()
clean.write.mode('overwrite').partitionBy('city').parquet(f'{ROOT}/silver/urgences_history/')
save_table('batch_silver_par_ville', spark.read.parquet(f'{ROOT}/silver/urgences_history/').groupBy('city').count().orderBy('city'))
save_json('batch_validation.json', dict(before=before,after=after,duplicates=before-after,rdd_seconds=rdd_seconds,df_seconds=df_seconds))
print('BATCH TERMINE', before, after, flush=True)
spark.stop()
