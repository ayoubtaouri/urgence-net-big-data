"""Comparer la Gold aux fenêtres batch fermées du même jeu Silver."""
from datetime import datetime
from common import session,ROOT,F,save_json,save_table
import json
from pathlib import Path

spark=session('UrgenceNet-Gold-Validation')
silver=spark.read.parquet(f'{ROOT}/silver/urgences_clean/')
gold=spark.read.format('delta').load(f'{ROOT}/gold/kpi_facility_10min/')
progress=json.loads(Path('/workspace/preuves/progress_tumbling.json').read_text())
marks=[p.get('eventTime',{}).get('watermark') for p in progress if p.get('eventTime',{}).get('watermark')]
assert marks,'Aucun watermark observé pour la Gold'
watermark=max(marks)
expected=(silver.groupBy(F.window('event_time','10 minutes'),'facility_id','city','hospital_group')
          .agg(F.sum(F.when(F.col('status')=='ARRIVED',1).otherwise(0)).alias('passages'),
               F.avg(F.when(F.col('status')=='CARE_STARTED',F.col('wait_minutes'))).alias('attente_moyenne'),
               F.sum(F.when(F.col('status')=='CARE_STARTED',1).otherwise(0)).alias('prises_en_charge'))
          .filter(F.col('window.end')<=F.to_timestamp(F.lit(watermark))))
columns=['window','facility_id','city','hospital_group','passages','attente_moyenne','prises_en_charge']
missing=expected.select(columns).exceptAll(gold.select(columns)).count()
extra=gold.select(columns).exceptAll(expected.select(columns)).count()
duplicate_keys=gold.groupBy('window','facility_id','city','hospital_group').count().filter('count>1').count()
result=dict(watermark=watermark,expected_closed_windows=expected.count(),actual_windows=gold.count(),
            missing=missing,extra=extra,duplicate_keys=duplicate_keys,
            note='Comparaison des fenêtres fermées uniquement ; fenêtres récentes encore dans l’état Spark.')
save_json('gold_validation.json',result)
print(json.dumps(result,ensure_ascii=False,indent=2))
assert missing==extra==duplicate_keys==0,'Gold différente du calcul batch de référence'
assert result['actual_windows']>0,'Aucune fenêtre Delta fermée'
spark.stop()
