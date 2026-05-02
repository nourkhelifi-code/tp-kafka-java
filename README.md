\# TP Apache Kafka — Déploiement Mono-Machine



\## Prérequis

\- Java JDK 17+

\- Maven 3.8+

\- Apache Kafka 3.9.0 (mode KRaft, sans ZooKeeper)



\## Démarrage de Kafka

```powershell

kafka-server-start.bat -daemon %KAFKA\_HOME%\\config\\kraft\\server.properties

```



\## Création des topics

```powershell

kafka-topics.bat --bootstrap-server localhost:9092 --create --topic pos-events --partitions 4 --replication-factor 1

kafka-topics.bat --bootstrap-server localhost:9092 --create --topic alertes-retours --partitions 4 --replication-factor 1

```



\## Lancer le pipeline



\### 1. Simulateur de caisse (producteur)

```powershell

mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimulateurCaisse"

```



\### 2. Chiffre d'affaires par ville (consommateur)

```powershell

mvn exec:java "-Dexec.mainClass=tn.utm.kafka.ChiffreAffairesParVille"

```



\### 3. Détecteur d'anomalies (consommateur)

```powershell

mvn exec:java "-Dexec.mainClass=tn.utm.kafka.DetecteurAnomalies"

```



\## Structure du projet

src/main/java/tn/utm/kafka/

├── EvenementPOS.java            ← modèle de données

├── SimulateurCaisse.java        ← producteur

├── ChiffreAffairesParVille.java ← consommateur CA

├── DetecteurAnomalies.java      ← consommateur alertes

├── SimpleProducer.java          ← exercice 4.A

├── SimpleConsumer.java          ← exercice 4.A

├── ProducerJSON.java            ← exercice 4.C

└── ConsumerJSON.java            ← exercice 4.C



\## Classes principales



| Classe | Rôle | Topic | Groupe |

|---|---|---|---|

| SimulateurCaisse | Producteur | pos-events | — |

| ChiffreAffairesParVille | Consommateur | pos-events | ca-1 |

| DetecteurAnomalies | Consommateur + Producteur | pos-events → alertes-retours | alerte-1 |



\## Observer le LAG

```powershell

kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group ca-1

kafka-consumer-groups.bat --bootstrap-server localhost:9092 --describe --group alerte-1

```



\## Auteur

\- Nom : Khelifi Nour

\- Module : Architecture des systèmes distribués

\- Année : 2025-2026

