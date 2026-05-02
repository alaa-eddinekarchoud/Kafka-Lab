# pos-log-pipeline

Mini-projet Kafka : pipeline de logs POS en temps reel.

## Prerequis
- Java 17
- Maven
- Kafka local sur localhost:9092

## Creation des topics
```
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pos-events --partitions 4 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic alertes-retours --partitions 1 --replication-factor 1
```

## Lancer les composants
1) Simulateur (producer)
```
mvn -q exec:java -Dexec.args="simulateur"
```

2) Chiffre d'affaires par ville
```
mvn -q exec:java -Dexec.args="chiffreAffaires"
```

3) Detecteur d'anomalies
```
mvn -q exec:java -Dexec.args="detecteur"
```

## Variables d'environnement (optionnel)
- BOOTSTRAP_SERVERS (defaut: localhost:9092)
- TOPIC_EVENTS (defaut: pos-events)
- TOPIC_ALERTES (defaut: alertes-retours)

## Plan de tests rapide
1) Lancer 1 simulateur, 1 chiffreAffaires, 1 detecteur et verifier les sorties.
2) Lancer 2 simulateurs en parallele (deux terminaux).
3) Lancer 3 instances chiffreAffaires et observer le rebalance.
4) Tuer une instance chiffreAffaires et verifier la reprise des messages non commits.
5) Observer le LAG en boucle :
```
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ca-1
```
