"""Règles testables de cohérence des transferts."""
from pyspark.sql import functions as F


def annotate_transfers(transfers, refs):
    target=refs.select(F.col('facility_id').alias('dst'),F.col('type').alias('destination_type'),
                       F.col('hospital_group').alias('destination_group'))
    return (transfers.join(target,'dst','left')
            .withColumn('unknown_destination',F.col('destination_type').isNull())
            .withColumn('self_transfer',F.col('src')==F.col('dst'))
            .withColumn('intergroup',F.coalesce(F.col('hospital_group')!=F.col('destination_group'),F.lit(False)))
            .withColumn('forbidden',F.col('intergroup') & (F.col('destination_type')!='CHU')))


def validate_rules(spark, refs):
    fixture=spark.createDataFrame([
        ('same_group','F-001','F-002','GHT-Atlantique'),
        ('cross_chu','F-001','F-021','GHT-Atlantique'),
        ('cross_forbidden','F-001','F-022','GHT-Atlantique'),
        ('self','F-001','F-001','GHT-Atlantique'),
        ('unknown','F-001','F-999','GHT-Atlantique'),
    ],'case string, src string, dst string, hospital_group string')
    rows={r['case']:r.asDict() for r in annotate_transfers(fixture,refs).collect()}
    assert rows['cross_forbidden']['forbidden']
    assert not rows['cross_chu']['forbidden']
    assert not rows['same_group']['intergroup']
    assert rows['self']['self_transfer']
    assert rows['unknown']['unknown_destination']
    return dict(fixture='Cinq transferts artificiels distincts du jeu analysé',passed=True,cases=rows)
