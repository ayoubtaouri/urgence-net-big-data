# UrgenceNet

Mini-projet Big Data 2 — TAOURI Ayoub et ELOUARTASSI Mehdi.

Traitement de données synthétiques de passages aux urgences : batch Spark,
streaming Kafka et analyse des transferts avec GraphFrames et GraphX.
Les comptes rendus et le rapport sont remis séparément.

## Lancer le projet

Installer Git et Docker Desktop, puis ouvrir PowerShell :

```powershell
git clone https://github.com/ayoubtaouri/urgencenet.git
cd urgencenet
docker compose build
docker compose up -d
docker compose exec -T jupyter python -u scripts/demo.py
```

Le premier build télécharge les dépendances. La démo comprend une pause de
120 secondes pour tester la reprise des consommateurs. Fermer les kernels Spark
des notebooks avant de la lancer : les deux Workers disposent d'un cœur chacun.
Sous Windows : `./lancer.ps1 -Build -Demo`.

| Interface | Adresse | Accès local |
|---|---|---|
| Spark Master | http://localhost:8080 | Deux Workers actifs |
| Workers | http://localhost:8081 et http://localhost:8082 | Ressources |
| Jupyter | http://localhost:8888 | Token : `urgence2026` |
| Spark UI | http://localhost:4040 | Application en cours |
| Spark History | http://localhost:18080 | Jobs, stages et SQL terminés |
| MinIO | http://localhost:9001 | `minioadmin` / `minioadmin123` |

Les ports sont limités à localhost. Les identifiants sont ceux du TP local.

## Étapes séparées

Après le démarrage des conteneurs :

```powershell
# Initialisation et batch (parties 1 à 3)
docker compose exec -T jupyter python -u scripts/bootstrap.py
docker compose exec -T jupyter python -u scripts/batch.py

# Streaming : lancer le producteur et Bronze dans deux terminaux
docker compose exec -T jupyter python -u data/producer.py --mode kafka --bootstrap-servers kafka:29092 --rate 20 --clock-file /workspace/preuves/producer_clock.json
docker compose exec -T jupyter python -u scripts/streaming.py bronze
```

Pour traiter les messages disponibles puis terminer :

```powershell
docker compose exec -T jupyter python -u scripts/streaming.py silver --available-now
docker compose exec -T jupyter python -u scripts/streaming.py tumbling --available-now
docker compose exec -T jupyter python -u scripts/streaming.py sliding --available-now
docker compose exec -T jupyter python -u scripts/streaming.py sessions --available-now
docker compose exec -T jupyter python -u scripts/streaming.py inspect

# Graphes, après création de la Silver historique
docker compose exec -T jupyter python -u scripts/graphs.py
docker compose exec -T jupyter bash scripts/graphx.sh
docker compose exec -T jupyter python -u scripts/final_metrics.py
```

Bronze conserve les messages et leurs offsets Kafka. Silver dédoublonne par
`(visit_id, status)` et enrichit les événements. Gold contient les fenêtres
10 minutes, les fenêtres glissantes de 10 minutes avec un pas de 5 minutes,
et les sessions avec 5 minutes d'inactivité. Les fenêtres append attendent le watermark.
Les graphes utilisent l'historique, avec un sous-graphe par groupe hospitalier.

## Vérifications

```powershell
# Après arrêt du producteur et drainage de Bronze et Silver
docker compose exec -T jupyter python -u scripts/verify.py --label final
docker compose exec -T jupyter python -u scripts/validate_gold.py
docker compose --profile tools run --rm mc

# Test isolé des événements tardifs
docker compose exec -T jupyter python -u scripts/watermark.py

# Analyse des résultats conservés et tests du producteur, sur le PC
python scripts/analyse.py
python -m unittest discover -s tests -v
```

Résultats conservés de l'essai du 13 décembre 2026 : 49 000 événements historiques
nettoyés, 9 256 messages Bronze, 9 082 clés Silver et 3 161 fenêtres Delta fermées.
Les degrés GraphFrames et GraphX concordent sur les 40 établissements.
Les motifs comptent 211 paires réciproques. Les motifs et les seuils relatifs
sont des signaux exploratoires sur des données synthétiques.

Une nouvelle démo ajoute des événements ; les chiffres peuvent changer. La reprise
suppose les mêmes checkpoints. La commande Kafka consumer groups peut être vide,
car Spark conserve ses offsets dans ses checkpoints. Le dédoublonnage utilisé ne
borne pas entièrement l'état ; le test ne couvre pas toutes les pannes de production.

## Fichiers

- `data/` : générateur, établissements et historique synthétique.
- `notebooks/` : `cluster.ipynb`, `sql.ipynb` et `streaming.ipynb`.
- `scripts/` : traitements et contrôles.
- `preuves/` : résultats JSON/CSV et journaux d'exécution.
- `captures/` : captures réelles et graphes calculés.
- `tests/` : tests du producteur.

Versions : Spark 3.5.3, Python 3.11, Java 17, Scala 2.12, Kafka 3.9.0,
Delta Lake 3.2.0 et GraphFrames 0.9.3. Les packages Spark sont définis dans
`scripts/common.py` et `scripts/graphx.sh`.

## Arrêt et reprise

```powershell
docker compose stop
docker compose up -d
docker compose logs --tail=80 NOM_SERVICE

# Reprendre une démo interrompue après les étapes streaming
docker compose exec -T jupyter python -u scripts/reprise.py --from-step 05_audit
```

Conserver les volumes et les checkpoints pour reprendre. `docker compose down -v`
supprime les volumes et les données du TP.
