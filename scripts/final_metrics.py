"""Export des métriques GraphX et contrôle indépendant du PageRank pondéré."""
import numpy as np
import json
from pathlib import Path
from common import session,ROOT,save_json,save_table
from graph_figure import render_group

spark=session('UrgenceNet-Graph-Final-Validation')
results=[]
reference_path=Path('/workspace/preuves/historical_reference.json')
historical_reference=json.loads(reference_path.read_text()) if reference_path.exists() else None
for group in ['GHT-Atlantique','GHT-Nord','GHT-Sud']:
    base=f'{ROOT}/gold/graph_analysis/groups/{group}'
    metrics=spark.read.parquet(base+'/graphx_metrics').orderBy('id')
    rows=metrics.collect();ids=[r.id for r in rows];index={v:i for i,v in enumerate(ids)}
    if historical_reference:
        for row in rows:
            for column in ['inDegree','outDegree','degree']:
                assert row[column]==historical_reference['groups'][group]['degrees'][row.id][column],f'Degré différent de la référence Python : {row.id}'
    weights=np.zeros((len(ids),len(ids)))
    weighted_rows=spark.read.parquet(base+'/weighted_edges').collect()
    save_json('graph_weighted_edges_'+group+'.json',[r.asDict() for r in weighted_rows])
    render_group(ids,[r.asDict() for r in weighted_rows],group,'/workspace/captures/06_graphe_'+group+'.png')
    for edge in weighted_rows:
        weights[index[edge.src],index[edge.dst]]=edge.weight
    for i in range(len(ids)):
        total=weights[i].sum()
        weights[i]=weights[i]/total if total else np.full(len(ids),1/len(ids))
    # Résolution du système linéaire stationnaire : indépendante des itérations GraphX.
    reference=np.linalg.solve(np.eye(len(ids))-.85*weights.T,np.full(len(ids),.15/len(ids)))
    observed=np.array([r.pagerank_weighted for r in rows])
    error=float(np.max(np.abs(reference-observed)))
    comparison=spark.read.parquet(base+'/comparison')
    mismatches=comparison.filter('NOT equal').count()
    assert mismatches==0
    assert error<1e-7, f'PageRank incorrect : {group}, erreur={error}'
    save_table('graphx_metrics_'+group,metrics)
    results.append(dict(hospital_group=group,vertices=len(ids),degree_mismatches=mismatches,
                        weighted_pagerank_max_error_vs_linear_system=error,weighted_pagerank_sum=float(observed.sum())))
save_json('graph_independent_validation.json',results)
if historical_reference:
    base=f'{ROOT}/gold/graph_analysis'
    assert spark.read.parquet(base+'/vertices').count()==historical_reference['total_vertices']
    assert spark.read.parquet(base+'/edges').count()==historical_reference['total_edges']
print('VALIDATION INDEPENDANTE DES GRAPHES OK',flush=True)
spark.stop()
