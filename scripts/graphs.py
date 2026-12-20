"""Partie 6 : graphe hétérogène, transferts, motifs et contrôles GraphFrames."""
import json
from pathlib import Path
from time import perf_counter
from graphframes import GraphFrame
from common import session, facilities, ROOT, F, save_table, save_json
from graph_controls import annotate_transfers, validate_rules

spark = session('UrgenceNet-GraphFrames')
history = spark.read.parquet(f'{ROOT}/silver/urgences_history/')
refs = facilities(spark)
save_json('graph_rules_validation.json',validate_rules(spark,refs))
base = f'{ROOT}/gold/graph_analysis'

# Un patient peut apparaître dans plusieurs groupes. Son groupe canonique est le
# premier groupe par ordre lexical ; les affiliations complètes sont conservées.
patient_groups = (history.join(refs.select('facility_id','hospital_group'),'facility_id')
                  .groupBy('patient_id').agg(F.sort_array(F.collect_set('hospital_group')).alias('groups')))
patients = patient_groups.select(F.col('patient_id').alias('id'),F.lit('PATIENT').alias('vertex_type'),
                                 F.element_at('groups',1).alias('hospital_group'), F.to_json('groups').alias('affiliations'))
fv = refs.select(F.col('facility_id').alias('id'),F.lit('FACILITY').alias('vertex_type'),
                 'hospital_group', F.to_json(F.array('hospital_group')).alias('affiliations'))
departments = (history.select('facility_id','department').distinct()
               .join(refs.select('facility_id','hospital_group'),'facility_id')
               .withColumn('id',F.concat(F.lit('D-'),F.col('facility_id'),F.lit('-'),F.col('department'))))
dv = departments.select('id',F.lit('DEPARTMENT').alias('vertex_type'),'hospital_group',
                         F.to_json(F.array('hospital_group')).alias('affiliations'))
vertices = (patients.unionByName(fv).unionByName(dv)
            .withColumn('vertex_id',F.when(F.col('vertex_type')=='FACILITY',
                        F.regexp_extract('id',r'F-(\d+)',1).cast('long'))
                        .otherwise(-F.abs(F.xxhash64('id')))).cache())

e = history.join(refs.select('facility_id','hospital_group'),'facility_id')
def edge(frame, src, dst, relation):
    return frame.select(src.alias('src'),dst.alias('dst'),F.lit(relation).alias('relationship'),
                        'hospital_group','visit_id','patient_id','event_time')
admitted = edge(e.filter("status='ARRIVED'"),F.col('patient_id'),F.col('facility_id'),'ADMITTED_AT')
treated = edge(e.filter("status='CARE_STARTED'"),F.col('patient_id'),
               F.concat(F.lit('D-'),F.col('facility_id'),F.lit('-'),F.col('department')),'TREATED_IN')
transfers = edge(e.filter("status='TRANSFERRED'"),F.col('facility_id'),F.col('transfer_to'),'TRANSFERRED_TO')
has = departments.select(F.col('facility_id').alias('src'),F.col('id').alias('dst'),
                         F.lit('HAS_DEPARTMENT').alias('relationship'),'hospital_group',
                         F.lit(None).cast('string').alias('visit_id'),F.lit(None).cast('string').alias('patient_id'),
                         F.lit(None).cast('timestamp').alias('event_time'))
edges = admitted.unionByName(treated).unionByName(has).unionByName(transfers).cache()
assert vertices.count() == vertices.select('id').distinct().count(), 'Collision sommet'
assert vertices.count() == vertices.select('vertex_id').distinct().count(), 'Collision VertexId numérique'
assert edges.select(F.col('src').alias('id')).union(edges.select(F.col('dst').alias('id'))).join(vertices,'id','left_anti').count()==0
vertices.write.mode('overwrite').partitionBy('hospital_group').parquet(base+'/vertices')
edges.write.mode('overwrite').partitionBy('hospital_group').parquet(base+'/edges')
vertices.printSchema(); edges.printSchema()
save_json('graph_schemas.json',dict(vertices=vertices.schema.jsonValue(),edges=edges.schema.jsonValue()))
save_table('graph_vertices_counts',vertices.groupBy('hospital_group','vertex_type').count().orderBy('hospital_group','vertex_type'))
save_table('graph_edges_counts',edges.groupBy('hospital_group','relationship').count().orderBy('hospital_group','relationship'))
full = GraphFrame(vertices,edges)

# Contrôles globaux : inclure les transferts intergroupes AVANT le sous-graphe.
checks = annotate_transfers(transfers,refs)
save_table('graph_transfer_controls',checks.agg(F.count('*').alias('transfers'),
    *[F.sum(F.col(c).cast('int')).alias(c) for c in ['unknown_destination','self_transfer','intergroup','forbidden']]))
checks.write.mode('overwrite').partitionBy('hospital_group').parquet(base+'/transfer_controls')

# Deux admissions du même patient dans deux établissements distincts.
admission_pairs = (full.find('(p)-[a]->(f); (p)-[b]->(g)')
                   .filter("a.relationship='ADMITTED_AT' AND b.relationship='ADMITTED_AT' AND f.id < g.id")
                   .select(F.col('p.id').alias('patient_id'), F.col('f.id').alias('facility_a'),
                           F.col('g.id').alias('facility_b'),F.col('a.hospital_group').alias('hospital_group')).distinct())
admission_pairs.write.mode('overwrite').partitionBy('hospital_group').parquet(base+'/multiple_admissions')
save_table('graph_multiple_admissions',admission_pairs.orderBy('patient_id'))

all_metrics=[]
timings={}
for group in [r.hospital_group for r in refs.select('hospital_group').distinct().orderBy('hospital_group').collect()]:
    vs = fv.filter(F.col('hospital_group')==group).select('id','hospital_group')
    ids=vs.select(F.col('id').alias('src'))
    # Induit : mêmes établissements, arêtes intragroupe, une arête par événement.
    ts=(transfers.filter(F.col('hospital_group')==group)
        .join(vs.select(F.col('id').alias('dst')),'dst','inner')).cache()
    g=GraphFrame(vs,ts)
    start=perf_counter()
    degree=(vs.join(g.inDegrees,'id','left').join(g.outDegrees,'id','left')
            .fillna(0,subset=['inDegree','outDegree'])
            .withColumn('degree',F.col('inDegree')+F.col('outDegree')).cache())
    degree.count()
    timings[group]=dict(graphframes_degrees_seconds=perf_counter()-start,
                        vertices=vs.count(),transfer_events=ts.count())
    degree.write.mode('overwrite').parquet(base+f'/groups/{group}/graphframes_degrees')
    save_table('graph_degrees_'+group,degree.orderBy(F.desc('degree'),'id'))
    all_metrics.extend([r.asDict() for r in degree.collect()])
    # Motifs topologiques sur couples dédupliqués : éviter produit des copies
    # d'événements. Ce ne sont pas des parcours temporels d'un même patient.
    topology=GraphFrame(vs,ts.select('src','dst').distinct())
    chains=(topology.find('(a)-[ab]->(b); (b)-[bc]->(c)').filter('a.id != c.id')
            .select(F.col('a.id').alias('a'),F.col('b.id').alias('b'),F.col('c.id').alias('c')))
    loops=(topology.find('(a)-[ab]->(b); (b)-[ba]->(a)').filter('a.id < b.id')
           .select(F.col('a.id').alias('a'),F.col('b.id').alias('b')))
    for name,frame in [('chains',chains),('loops',loops)]:
        frame.write.mode('overwrite').parquet(base+f'/groups/{group}/{name}')
        save_table('graph_'+name+'_'+group,frame.orderBy(*frame.columns))
    # Export pondéré ET table d'événements identiques pour GraphX.
    weighted=ts.groupBy('src','dst').count().withColumnRenamed('count','weight')
    weighted.write.mode('overwrite').parquet(base+f'/groups/{group}/weighted_edges')
    ts.write.mode('overwrite').parquet(base+f'/groups/{group}/transfer_events')
    vs.write.mode('overwrite').parquet(base+f'/groups/{group}/facilities')
    inbound=ts.count()
    suspicious=degree.withColumn('received_share',F.col('inDegree')/F.lit(max(inbound,1))).withColumn('high_share',F.col('received_share')>=.30)
    suspicious.write.mode('overwrite').parquet(base+f'/groups/{group}/concentration')
    save_table('graph_concentration_'+group,suspicious.orderBy(F.desc('received_share')))
    # Représentation exportable d'un sous-graphe réel.
    import networkx as nx
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    net=nx.DiGraph()
    net.add_nodes_from(r.id for r in vs.collect())
    net.add_weighted_edges_from((r.src,r.dst,r.weight) for r in weighted.collect())
    top_nodes=sorted(net.nodes,key=lambda n:net.degree(n,weight='weight'),reverse=True)[:12]
    selected=sorted(net.subgraph(top_nodes).edges(data=True),key=lambda x:x[2]['weight'],reverse=True)[:24]
    view=nx.DiGraph();view.add_nodes_from(top_nodes)
    view.add_edges_from(selected)
    fig,ax=plt.subplots(figsize=(12,8))
    pos=nx.circular_layout(view)
    nx.draw_networkx(view,pos,ax=ax,node_color='#cce7f5',node_size=1500,font_size=9,
                     arrows=True,arrowsize=14,width=[.4+view[u][v]['weight']/10 for u,v in view.edges],
                     connectionstyle='arc3,rad=0.12')
    ax.set_title(f'{group} — sous-graphe : {len(top_nodes)} établissements, {len(selected)} liens les plus forts')
    ax.axis('off');fig.tight_layout()
    fig.savefig('/workspace/captures/06_graphe_'+group+'.png',dpi=160)
    plt.close(fig)

frequent=transfers.groupBy('patient_id','hospital_group').count().filter('count>=4')
save_table('graph_patients_ge4',frequent.orderBy(F.desc('count'),'patient_id'))
frequent.write.mode('overwrite').partitionBy('hospital_group').parquet(base+'/patients_ge4_transfers')
save_json('graphframes_timings.json',timings)
save_json('graphframes_metrics.json',all_metrics)
save_json('graph_rules.json',dict(patient_transfers_threshold=4,received_share_threshold=.30,
    loops='Réciprocité topologique ; ne prouve pas un retour du même patient.',
    group_boundary='Sous-graphes induits intragroupe ; contrôle intergroupe effectué séparément.',
    patient_group='Groupe canonique lexical et liste affiliations ; arêtes groupées selon établissement source.',
    alert_limits='Données synthétiques sans vérité terrain clinique : ne pas revendiquer précision/rappel réels.'))
print('GRAPHFRAMES TERMINE',flush=True)
spark.stop()
