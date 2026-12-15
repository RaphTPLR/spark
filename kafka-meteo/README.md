# TP Kafka météo

## Démarrage

Dans `kafka-meteo` :

```powershell
docker compose up -d --build
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_stream
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_transformed
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_history_raw
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_records
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic weather_anomalies
```

Chaque commande longue ci-dessous se lance dans son propre terminal. Laisser tourner les traitements en continu pendant l'envoi des données. `Ctrl+C` les arrête.

## Exercices 1 à 3 : production et consommation

```powershell
docker compose exec pyspark-notebook python /home/jovyan/work/consumer.py weather_stream
docker compose exec pyspark-notebook python /home/jovyan/work/producer.py hello
docker compose exec pyspark-notebook python /home/jovyan/work/producer.py current --latitude 48.8566 --longitude 2.3522
```

La version ville et pays ajoute ces champs à tous les messages :

```powershell
docker compose exec pyspark-notebook python /home/jovyan/work/producer.py current --city Paris --country France --interval 60
```

## Exercices 4 et 5 : Spark streaming

Lancer la transformation, l'agrégation et la sauvegarde dans trois terminaux :

```powershell
docker compose exec pyspark-notebook /usr/local/spark/bin/spark-submit /home/jovyan/work/stream.py transform
docker compose exec pyspark-notebook /usr/local/spark/bin/spark-submit /home/jovyan/work/stream.py aggregate
docker compose exec pyspark-notebook python /home/jovyan/work/storage.py transformed
```

Puis lancer le producteur `current --city Paris --country France` dans un autre terminal. Les fenêtres de l'agrégation sont de cinq minutes, avancent chaque minute et sont publiées en console après expiration du watermark de dix minutes.

## Exercices 6 à 12 : historique et profils

Dans cet ordre :

```powershell
docker compose exec pyspark-notebook python /home/jovyan/work/storage.py history
docker compose exec pyspark-notebook python /home/jovyan/work/producer.py history Paris France --years 10
```

Arrêter `storage.py history` après la réception des jours annoncés par le producteur, puis :

```powershell
docker compose exec pyspark-notebook /usr/local/spark/bin/spark-submit /home/jovyan/work/historical.py
```

Le traitement valide les douze mois, calcule les moyennes, écarts types, extrêmes et quantiles, écrit les profils et les records dans HDFS, puis publie les records dans `weather_records`. Les données restent sous `/hdfs-data/{country}/{city}/` dans HDFS.

## Exercice 13 : anomalies et dashboard

Après la création du profil, lancer les deux traitements :

```powershell
docker compose exec pyspark-notebook /usr/local/spark/bin/spark-submit /home/jovyan/work/stream.py anomaly
docker compose exec pyspark-notebook python /home/jovyan/work/storage.py anomalies
```

Le dashboard est disponible sur <http://localhost:8000>. Il affiche les séries, alertes, codes météo, profils, records et anomalies présents dans HDFS. HDFS est disponible sur <http://localhost:9870>, Spark sur <http://localhost:8080> et Jupyter sur <http://localhost:8888>.

Les dossiers `work/checkpoints`, `work/logs` et `work/data` sont ignorés par Git. Les données HDFS sont dans des volumes Docker. Le dossier `work` partagé contient uniquement le code et les checkpoints locaux.
