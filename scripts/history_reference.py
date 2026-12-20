"""Référence indépendante Python standard pour contrôler les exports Spark."""
import json
from pathlib import Path
from collections import Counter

root=Path(__file__).resolve().parents[1]
events=[json.loads(line) for line in (root/'data/urgences_history.jsonl').read_text(encoding='utf-8').splitlines()]
unique=list({(e['visit_id'],e['status']):e for e in events}.values())
refs={f['facility_id']:f for f in map(json.loads,(root/'data/facilities.json').read_text(encoding='utf-8').splitlines())}
transfers=[e for e in unique if e['status']=='TRANSFERRED']
patients={e['patient_id'] for e in unique}
departments={(e['facility_id'],e['department']) for e in unique}
bad_unknown=sum(e['transfer_to'] not in refs for e in transfers)
bad_self=sum(e['facility_id']==e['transfer_to'] for e in transfers)
cross=sum(refs[e['facility_id']]['hospital_group']!=refs[e['transfer_to']]['hospital_group'] for e in transfers if e['transfer_to'] in refs)
forbidden=sum(refs[e['facility_id']]['hospital_group']!=refs[e['transfer_to']]['hospital_group'] and refs[e['transfer_to']]['type']!='CHU' for e in transfers if e['transfer_to'] in refs)
groups={}
for group in sorted({f['hospital_group'] for f in refs.values()}):
    selected=[e for e in transfers if refs[e['facility_id']]['hospital_group']==group and refs[e['transfer_to']]['hospital_group']==group]
    ids=[f['facility_id'] for f in refs.values() if f['hospital_group']==group]
    indegree=Counter(e['transfer_to'] for e in selected)
    outdegree=Counter(e['facility_id'] for e in selected)
    groups[group]=dict(transfer_events=len(selected),degrees={f:dict(inDegree=indegree[f],outDegree=outdegree[f],degree=indegree[f]+outdegree[f]) for f in ids})
result=dict(reference='Calcul Python standard indépendant, historique nettoyé',events=len(unique),
            patients=len(patients),facilities=len(refs),departments=len(departments),
            total_vertices=len(patients)+len(refs)+len(departments),
            total_edges=sum(e['status'] in ['ARRIVED','CARE_STARTED','TRANSFERRED'] for e in unique)+len(departments),
            transfers=len(transfers),unknown_destination=bad_unknown,self_transfer=bad_self,
            intergroup=cross,forbidden=forbidden,groups=groups)
(root/'preuves/historical_reference.json').write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8')
print(json.dumps({k:v for k,v in result.items() if k!='groups'},ensure_ascii=False,indent=2))
