# Syllabus — Exploiter l'écosystème Hadoop : HDFS, MapReduce, Hive, HBase et NiFi

## 1. Fiche signalétique

| Élément | Valeur |
|---|---|
| Intitulé | Exploiter l'écosystème Hadoop : HDFS, MapReduce, Hive, HBase et NiFi |
| Titre RNCP visé | RNCP40573 — Expert en informatique et systèmes d'information (EISI) |
| Bloc visé | Aucun bloc déclaré (`RNCPBloc: []`) |
| Durée | 5 jours (35 h) : 4 jours de cours et 1 jour de TP |
| Modalité | Présentiel |
| Langue | Français |
| Évaluation | TP-01, projet de synthèse évalué (jour 5) |
| Version du cours | v0.19 |

## 2. Public visé

Ce module s'adresse aux apprenants qui préparent le titre **RNCP40573 — Expert en informatique et systèmes d'information (EISI)**. Le cours ne déclare aucun bloc de compétences : le public visé est celui du titre, sans spécialisation de bloc.

## 3. Prérequis

- Ligne de commande Linux : shell, droits, processus.
- SQL.
- Python de base.
- Docker et Docker Compose installés sur la machine de l'apprenant, ou accès à la VM du cours.

Aucune expérience du Big Data n'est attendue : le cours commence par les fondations et introduit chaque brique progressivement.

## 4. Objectifs pédagogiques et contribution au bloc

### Objectifs pédagogiques

À l'issue du cours, l'apprenant sait :

- situer Hadoop et son écosystème dans le Big Data, expliquer ce que recouvrent HDFS, YARN, MapReduce, Hive, HBase et NiFi, et ce qui a remplacé Pig, Sqoop et Oozie ;
- stocker, lire et administrer des données sur HDFS : blocs, réplication, rôles du NameNode et des DataNodes, commandes quotidiennes ;
- développer des jobs MapReduce en Python avec Hadoop Streaming, les tester localement avant le cluster et suivre leur exécution dans YARN ;
- requêter HDFS en SQL avec Hive : tables externes, partitions, `EXPLAIN`, comparaison avec MapReduce ;
- modéliser et manipuler des données HBase : modèle clé/valeur, shell, HappyBase ;
- construire un flux d'ingestion NiFi vers HDFS : processeurs, provenance, gestion des échecs ;
- conduire une chaîne complète, du fichier brut au résultat servi et visualisé, et documenter chaque étape par la commande lancée, le retour observé et la conclusion.

### Contribution au bloc

`config.yaml` déclare le titre RNCP40573 sans bloc de compétences (`RNCPBloc: []`). Le cours ne revendique donc aucun bloc.

À titre informatif, `RNCP.yaml` relève deux compétences du bloc optionnel **BC05 — Construire et implémenter des modèles de big data et d'IA** que le cours travaille :

- extraire, transformer et charger les données, en évaluer la qualité et la pertinence pour les soumettre à l'interprétation de tiers ;
- concevoir une base de données adaptée aux traitements analytiques, en optimisant les performances et l'accès aux connaissances.

Ces compétences ne constituent pas un rattachement au bloc BC05, qui n'est pas déclaré.

## 5. Programme minuté

Le fil rouge est le jeu de données **Spotify** (`data/Spotify_Most_Streamed_Songs.csv`, 953 chansons), utilisé dans les exercices du chapitre 03 au chapitre 07 et repris dans le TP final. Les durées sont indicatives et suivent le séquençage du cours.

### Jour 1 — Fondations : Hadoop, environnement, HDFS

| Horaire | Durée | Activité |
|---|---|---|
| 09:00–09:15 | 15 min | Accueil, tour de table, présentation du fil rouge et de l'agenda |
| 09:15–10:15 | 60 min | Chapitre 01 — Qu'est-ce que Hadoop ? Origines, limites du client/serveur, scale-out, écosystème et statut 2026 |
| 10:15–10:30 | 15 min | Pause |
| 10:30–11:30 | 60 min | Chapitre 02 — L'environnement de TP : cluster Docker Compose, quatre conteneurs, scripts, interfaces web |
| 11:30–12:30 | 60 min | EX 02 — Lancer Hadoop : conteneurs, services, vérifications, premier fichier dans HDFS |
| 12:30–13:30 | 60 min | Déjeuner |
| 13:30–14:30 | 60 min | Chapitre 03 — HDFS : pourquoi un système de fichiers distribué, blocs, réplication |
| 14:30–15:30 | 60 min | HDFS : NameNode, DataNodes, commandes, dépôt du CSV Spotify |
| 15:30–15:45 | 15 min | Pause |
| 15:45–16:30 | 45 min | EX 03 — HDFS : dépôt du CSV, vérification, `fsck` |
| 16:30–17:10 | 40 min | TD 01 — MapReduce en local : pipes mapper / `sort` / reducer, puis correction commentée |
| 17:10–17:25 | 15 min | Quiz éclair et récapitulatif du jour |

### Jour 2 — MapReduce et Hadoop Streaming

| Horaire | Durée | Activité |
|---|---|---|
| 09:00–09:20 | 20 min | Retour sur le jour 1 : points de vigilance, fil rouge |
| 09:20–10:30 | 70 min | Chapitre 04 — Le modèle MapReduce : pipeline, splits, mapper, reducer |
| 10:30–10:45 | 15 min | Pause |
| 10:45–12:30 | 105 min | Shuffle et tri, contrat d'exécution, sorties `part-*`, Hadoop Streaming |
| 12:30–13:30 | 60 min | Déjeuner |
| 13:30–14:00 | 30 min | Contrat d'exécution : pannes, en-tête, nombre de reducers |
| 14:00–14:30 | 30 min | Le geste Hadoop Streaming : contrat clé/valeur, test local avant le cluster |
| 14:30–15:45 | 75 min | EX 04 — Premier job WordCount : soumission, interfaces web, lecture des logs |
| 15:45–16:00 | 15 min | Pause |
| 16:00–16:40 | 40 min | TD 02 — Premier contact avec Hive : la question remplace le traitement |
| 16:40–17:00 | 20 min | Récapitulatif du jour 2 |

### Jour 3 — YARN et Hive

| Horaire | Durée | Activité |
|---|---|---|
| 09:00–09:15 | 15 min | Retour sur le jour 2 : chiffres du TD 02, concordance Hive ↔ pipes |
| 09:15–10:30 | 75 min | YARN : ResourceManager, NodeManager, ApplicationMaster, schedulers, gestion de la mémoire |
| 10:30–10:45 | 15 min | Pause |
| 10:45–12:00 | 75 min | Chapitre 05 — Hive : entrepôt SQL sur HDFS, tables externes, partitions, `EXPLAIN`, quand Hive plutôt que MapReduce |
| 12:00–12:30 | 30 min | EX 04 partie II — exercices 1 à 3 en autonomie |
| 12:30–13:30 | 60 min | Déjeuner |
| 13:30–14:30 | 60 min | EX 05 — Hive : parties I à III, guidées puis autonomes |
| 14:30–14:45 | 15 min | Récapitulatif du jour 3 |
| 14:45–15:00 | 15 min | Pause |
| 15:00–15:45 | 45 min | TD 03 — Premier contact avec HBase : la rowkey qui trie, puis correction |
| 15:45–16:30 | 45 min | Bouclage des exercices en autonomie |

### Jour 4 — HBase, NiFi et la chaîne complète

| Horaire | Durée | Activité |
|---|---|---|
| 09:00–09:15 | 15 min | Retour sur le jour 3 : le tri dans HBase, les chiffres du fil rouge |
| 09:15–10:30 | 75 min | Chapitre 06 — HBase : NoSQL, modèle de données, régions, ZooKeeper |
| 10:30–10:45 | 15 min | Pause |
| 10:45–11:45 | 60 min | HBase : rowkey, WAL, MemStore, HFile, HappyBase |
| 11:45–12:30 | 45 min | EX 06 — HBase : parties guidées I et II |
| 12:30–13:30 | 60 min | Déjeuner |
| 13:30–13:50 | 20 min | TD 04 — Premier contact avec NiFi : un fichier qui raconte son histoire |
| 13:50–14:30 | 40 min | Chapitre 07 — NiFi : FlowFiles, processeurs, Data Provenance, flux CSV → TSV → HDFS |
| 14:30–15:30 | 60 min | EX 07 — NiFi : construction du flux d'ingestion |
| 15:30–15:45 | 15 min | Pause |
| 15:45–16:15 | 30 min | La chaîne complète : HDFS → MapReduce → Hive → HBase → NiFi |
| 16:15–16:45 | 30 min | TD 05 — Répétition générale de la chaîne, puis correction |
| 16:45–17:00 | 15 min | Récapitulatif de la semaine et annonce du TP |

### Jour 5 — TP final évalué

| Horaire | Durée | Activité |
|---|---|---|
| 09:00–09:15 | 15 min | Consignes du TP, rappel des livrables et du modèle de rapport |
| 09:15–12:30 | 195 min | TP 01 — HDFS, MapReduce Q1 et Q2, Hive Q3 |
| 12:30–13:30 | 60 min | Déjeuner |
| 13:30–15:45 | 135 min | TP 01 — HBase Q4, NiFi Q5, visualisation Matplotlib du top 10 |
| 15:45–16:00 | 15 min | Pause |
| 16:00–16:45 | 45 min | TP 01 — rédaction du rapport et remise des livrables |
| 16:45–17:00 | 15 min | Bilan du module |

Le TP est un projet de synthèse : la même donnée traverse toute la chaîne, avec des questions inédites (classement des artistes par streams cumulés, clé composite `artiste#année`, stockage HBase, ingestion NiFi, graphique du top 10) et un bonus de changement de dimension (top des titres). Il dure une journée, soit 4 h à 5 h de manipulation, auxquelles s'ajoute la rédaction du rapport.

## 6. Méthodes pédagogiques

- **Alternance de théorie et de pratique** : chaque notion est mise en œuvre dans la séance sur le cluster — dépôt d'un fichier dans HDFS, écriture d'un mapper et d'un reducer, requête Hive, `put`/`get` HBase, construction d'un flux NiFi.
- **TD de premier contact** : chaque TD introduit le principe d'une brique avant son cours (TD 01 avant MapReduce, TD 02 avant Hive, TD 03 avant HBase, TD 04 avant NiFi) et se termine par une correction commentée.
- **Exercices guidés puis autonomes** : les exercices du chapitre 02 au chapitre 07 suivent le fil rouge Spotify ; les corrigés sont publics avec le cours.
- **Test local avant le cluster** : les mappers et reducers sont d'abord testés avec des pipes Unix, puis soumis à Hadoop ; les résultats sont validés par recoupement entre MapReduce, Hive et HBase.
- **Projet intégrateur** : le TP 01 reprend la chaîne complète sans filets, avec des questions nouvelles, et demande une documentation des actions et de leurs retours.

## 7. Moyens

- **Cluster de TP** : Docker Compose avec quatre conteneurs — un master Hadoop, deux slaves et un conteneur NiFi. Hadoop 3.3.6, Hive 4.1.0, HBase et ZooKeeper, NiFi 2.x.
- **Scripts du cours** : démarrage des services (`start-*`) et ouverture d'un terminal dans le master.
- **Interfaces web** : NameNode (port 9870), ResourceManager (port 8088), NiFi (port 8443).
- **Poste de travail** : machine de l'apprenant avec Docker et Docker Compose, ou VM du cours accessible à distance.
- **Supports** : chapitres 01 à 07, exercices et corrigés, TD et corrigés, énoncé du TP, annexes (scripts Python de référence), glossaire et ressources.
- **Données** : `data/Spotify_Most_Streamed_Songs.csv` (953 chansons, 644 artistes).
- **Outils** : Python 3, Hadoop Streaming, Beeline, HappyBase, Matplotlib.

## 8. Modalités d'évaluation

- **TP-01 — Analyse des streams par artiste (jour 5)** : seul élément noté. Le TP est évalué sur la documentation pas à pas (contexte, commande lancée, retour observé, conclusion), le code des jobs MapReduce, les résultats produits (`part-00000` de Q1 et Q2, requêtes Hive, `get`/`scan` HBase, `top10.txt`), le graphique Matplotlib au format PDF et la matrice de contrôle des cinq outils (qui ingère, qui déplace, qui stocke, qui calcule, qui sert).
- **Exercices et TD** : formatifs. Les corrigés sont publics avec le cours ; ils ne donnent pas lieu à une note.
- **QCM évaluatif** : un QCM de 23 questions sur les chapitres 01 à 06 (NiFi exclu) est disponible pour la variante de 4 jours sans TP. Il n'est pas utilisé comme évaluation dans le parcours de 5 jours, où le TP fait foi.

## 9. Accessibilité

Les supports du cours sont écrits (Markdown et PDF) et les manipulations s'exécutent sur un cluster Docker local ou sur une VM distante, ce qui laisse le choix du poste de travail. Les demandes d'aménagement individuel sont traitées avec l'organisme de formation.

## 10. Ressources

- Dépôt public du cours : <https://github.com/DiginamicAcademy/cours-hadoop>
- Fiche France Compétences du titre : <https://www.francecompetences.fr/recherche/rncp/40573/>
- Le dépôt public contient les chapitres, les exercices et leurs corrigés, les TD et leurs corrigés, l'énoncé du TP, les annexes, le glossaire et le jeu de données Spotify.
- L'environnement de TP (Docker Compose, scripts, images) est fourni avec le cours ; Docker et Docker Compose doivent être installés sur le poste ou disponibles sur la VM.

## 11. Mise à jour

Document établi le 3 décembre 2026 à partir de la version **v0.19** du cours public. Il est régénéré à chaque version publiée du cours ; la version documentée est consignée dans `CoursPublic.lock`.
