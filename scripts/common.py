"""Configuration partagée. Toutes les commandes sont lancées dans jupyter."""
import json
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types as T

ROOT = 's3a://lake'
PACKAGES = ','.join([
    'org.apache.hadoop:hadoop-aws:3.3.4',
    'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3',
    'io.delta:delta-spark_2.12:3.2.0',
    'io.graphframes:graphframes-spark3_2.12:0.9.3',
])

EVENT_SCHEMA = T.StructType([
    T.StructField(k, typ, True) for k, typ in [
        ('visit_id', T.StringType()), ('patient_id', T.StringType()),
        ('facility_id', T.StringType()), ('city', T.StringType()),
        ('status', T.StringType()), ('priority', T.IntegerType()),
        ('wait_minutes', T.IntegerType()), ('department', T.StringType()),
        ('desk_id', T.StringType()), ('transfer_to', T.StringType()),
        ('event_time', T.TimestampType()),
    ]
])
FACILITY_SCHEMA = T.StructType([
    T.StructField(k, typ, True) for k, typ in [
        ('facility_id', T.StringType()), ('name', T.StringType()),
        ('city', T.StringType()), ('hospital_group', T.StringType()),
        ('type', T.StringType()), ('beds', T.IntegerType()),
        ('latitude', T.DoubleType()), ('longitude', T.DoubleType()),
    ]
])


def session(name):
    # Doit être défini AVANT le premier SparkContext.
    os.environ.setdefault('PYSPARK_SUBMIT_ARGS', f'--repositories https://repo.maven.apache.org/maven2 --packages {PACKAGES} pyspark-shell')
    Path('/workspace/preuves/spark-events').mkdir(parents=True,exist_ok=True)
    spark = (SparkSession.builder.appName(name).master('spark://spark-master:7077')
             .config('spark.driver.host', 'jupyter').config('spark.driver.bindAddress', '0.0.0.0')
             .config('spark.executor.memory', '512m').config('spark.executor.cores', 1)
             .config('spark.cores.max', 2).config('spark.sql.shuffle.partitions', 4)
             .config('spark.sql.session.timeZone', 'UTC')
             .config('spark.databricks.delta.snapshotPartitions', 4)
             .config('spark.eventLog.enabled', 'true')
             .config('spark.eventLog.dir', 'file:/workspace/preuves/spark-events')
             .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
             .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
             .config('spark.hadoop.fs.s3a.endpoint', 'http://minio:9000')
             .config('spark.hadoop.fs.s3a.access.key', 'minioadmin')
             .config('spark.hadoop.fs.s3a.secret.key', 'minioadmin123')
             .config('spark.hadoop.fs.s3a.path.style.access', 'true')
             .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
             .config('spark.hadoop.fs.s3a.aws.credentials.provider',
                     'org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    spark.sparkContext.setCheckpointDir(f'{ROOT}/checkpoints/graphframes')
    print(json.dumps(dict(spark=spark.version, scala=spark.sparkContext._jvm.scala.util.Properties.versionNumberString(),
                          master=spark.sparkContext.master, app=spark.sparkContext.appName,
                          parallelism=spark.sparkContext.defaultParallelism)), flush=True)
    return spark


def facilities(spark):
    return spark.read.schema(FACILITY_SCHEMA).json('/workspace/data/facilities.json')


def enrich(events, refs):
    return (events.alias('e').join(F.broadcast(refs).alias('f'), 'facility_id', 'inner')
            .select('e.*', F.col('f.name').alias('facility_name'),
                    F.col('f.type').alias('facility_type'), F.col('f.hospital_group'))
            .withColumn('date', F.to_date('event_time'))
            .withColumn('wait_band', F.when(F.col('wait_minutes').isNull(), F.lit(None).cast('string'))
                        .when(F.col('wait_minutes') < 15, 'court')
                        .when(F.col('wait_minutes') <= 45, 'moyen').otherwise('long')))


def kafka_source(spark, topic='urgences'):
    return (spark.readStream.format('kafka').option('kafka.bootstrap.servers', 'kafka:29092')
            .option('subscribe', topic).option('startingOffsets', 'earliest')
            .option('maxOffsetsPerTrigger', 2000).load())


def parsed(source):
    return source.select(F.from_json(F.col('value').cast('string'), EVENT_SCHEMA).alias('e')).select('e.*')


def save_json(name, obj):
    dest = Path('/workspace/preuves') / name
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding='utf-8')


def save_table(name, df, limit=200):
    rows = [r.asDict(recursive=True) for r in df.limit(limit).collect()]
    save_json(name + '.json', rows)
    print('\n=== ' + name + ' ===', flush=True)
    df.show(30, truncate=False)
    return rows
