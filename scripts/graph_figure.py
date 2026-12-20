"""Figure d'un sous-graphe réellement calculé, avec sélection explicitée."""
def render_group(nodes, weighted_edges, group, destination):
    import networkx as nx
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    net=nx.DiGraph();net.add_nodes_from(nodes)
    net.add_weighted_edges_from((e['src'],e['dst'],e['weight']) for e in weighted_edges)
    selected_nodes=sorted(net.nodes,key=lambda n:net.degree(n,weight='weight'),reverse=True)[:12]
    links=sorted(net.subgraph(selected_nodes).edges(data=True),key=lambda x:x[2]['weight'],reverse=True)[:24]
    view=nx.DiGraph();view.add_nodes_from(selected_nodes);view.add_edges_from(links)
    fig,ax=plt.subplots(figsize=(12,8));pos=nx.circular_layout(view)
    nx.draw_networkx(view,pos,ax=ax,node_color='#cce7f5',node_size=1500,font_size=9,
                     arrows=True,arrowsize=14,width=[.4+view[u][v]['weight']/10 for u,v in view.edges],
                     connectionstyle='arc3,rad=.12')
    ax.set_title(f'{group} — sous-graphe : {len(selected_nodes)} établissements, {len(links)} liens forts')
    ax.text(.5,-.04,'Flèches : sens du transfert ; épaisseur : nombre de transferts. Sélection selon activité pondérée.',
            ha='center',transform=ax.transAxes,fontsize=9,color='#425b6b')
    ax.axis('off');fig.tight_layout();fig.savefig(destination,dpi=160);plt.close(fig)
