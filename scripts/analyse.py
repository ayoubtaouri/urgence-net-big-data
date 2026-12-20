"""Compléments reproductibles de relecture, calculés depuis les preuves conservées."""
from pathlib import Path
import csv
import json
import statistics

ROOT = Path(__file__).resolve().parents[1]
P = ROOT / 'preuves'
groups = ['GHT-Atlantique', 'GHT-Nord', 'GHT-Sud']
metrics = []
cases = []
summary = []
comparisons = []
for group in groups:
    gx = json.loads((P / f'graphx_metrics_{group}.json').read_text(encoding='utf8'))
    gf = json.loads((P / f'graph_degrees_{group}.json').read_text(encoding='utf8'))
    by_id = {r['id']: r for r in gf}
    assert len(gx) == len(gf)
    for r in gx:
        for key in ['inDegree', 'outDegree', 'degree']:
            assert r[key] == by_id[r['id']][key]
        comparisons.append(dict(id=r['id'], hospital_group=group,
            gf_in=by_id[r['id']]['inDegree'], gx_in=r['inDegree'],
            gf_out=by_id[r['id']]['outDegree'], gx_out=r['outDegree'],
            gf_degree=by_id[r['id']]['degree'], gx_degree=r['degree']))
    metrics.extend(gx)
    loops = json.loads((P / f'graph_loops_{group}.json').read_text(encoding='utf8'))
    assert len(loops) < 200, 'Vérifier que l’export n’est pas tronqué.'
    assert len({(r['a'], r['b']) for r in loops}) == len(loops)
    for r in loops:
        assert r['a'] < r['b']
        cases.append(dict(hospital_group=group,rule='reciprocite',
            object=f"{r['a']} -> {r['b']} -> {r['a']}",value='',threshold='',
            interpretation='Motif topologique ; parcours individuel et anomalie clinique non établis.'))
    relative = {}
    for key in ['inDegree', 'outDegree']:
        values = [r[key] for r in gf]
        mean = statistics.mean(values)
        sigma = statistics.pstdev(values)
        threshold = mean + 2 * sigma
        selected = [r for r in gf if r[key] > threshold]
        relative[key] = dict(mean=mean,sigma_population=sigma,threshold=threshold,
            flagged=[dict(id=r['id'],value=r[key]) for r in selected])
        for r in selected:
            cases.append(dict(hospital_group=group,rule=key+'_superieur_moyenne_plus_2sigma',
                object=r['id'],value=r[key],threshold=threshold,
                interpretation='Seuil exploratoire ajouté lors de la relecture ; explication métier nécessaire.'))
    summary.append(dict(hospital_group=group,reciprocal_pairs=len(loops),relative=relative,
        top3_in=sorted(gf,key=lambda r:(-r['inDegree'],r['id']))[:3],
        top3_out=sorted(gf,key=lambda r:(-r['outDegree'],r['id']))[:3]))
assert len(metrics) == 40
report = dict(source='Preuves enregistrées de l’essai du 13 décembre 2026 ; analyse complémentaire sans relance Spark.',
    degree_comparison_mismatches=0,metrics=metrics,comparisons=comparisons,
    groups=summary,reciprocal_pairs=sum(g['reciprocal_pairs'] for g in summary),
    relative_rule='strictement supérieur à moyenne + 2 écarts-types population, par groupe et sens',
    cases=cases)
(P / 'report_review_checks.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf8')
for name,rows in [('metriques_40_etablissements.csv',metrics),('cas_signales_relecture.csv',cases),
                  ('comparaison_degres_40.csv',comparisons)]:
    with (P / name).open('w',encoding='utf-8-sig',newline='') as out:
        writer=csv.DictWriter(out,fieldnames=list(rows[0]),delimiter=';')
        writer.writeheader();writer.writerows(rows)
print('40 établissements comparés ; 0 désaccord ;',report['reciprocal_pairs'],
      'réciprocités ;',len(cases)-report['reciprocal_pairs'],'alertes relatives.')
