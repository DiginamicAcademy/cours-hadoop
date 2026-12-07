# Syllabus : Exploiter l'écosystème Hadoop : HDFS, MapReduce, Hive, HBase et NiFi

## 1. Fiche signalétique

| Élément | Valeur |
|---|---|
| Intitulé | Exploiter l'écosystème Hadoop : HDFS, MapReduce, Hive, HBase et NiFi |
| Titre RNCP visé | RNCP40573 : Expert en informatique et systèmes d'information, niveau 7, délivré par 3W ACADEMY |
| Bloc visé | Aucun bloc de compétences |
| Durée | 5 jours (35 h) : 4 jours de cours et 1 jour de TP |
| Mode de déroulement | Mixte : la formation peut se dérouler en présentiel, en distanciel ou en mode mixte |
| Encadrement | Formateur ou formatrice, sur place ou à distance |
| Langue | Français |
| Évaluation | TP 01, projet de synthèse évalué (jour 5) |
| Version du cours | v0.19.3 |

## 2. Public visé

Ce module s'adresse aux apprenants qui préparent le titre **RNCP40573 : Expert en informatique et systèmes d'information**, niveau 7, délivré par 3W ACADEMY. Le cours ne revendique aucun bloc de compétences : le public visé est celui du titre, sans spécialisation de bloc.

## 3. Prérequis

- Ligne de commande Linux : shell, droits, processus.
- SQL.
- Python de base.
- Docker et Docker Compose installés sur la machine de l'apprenant, ou accès à la VM du cours.

Aucune expérience du Big Data n'est attendue : le cours commence par les fondations et introduit chaque brique progressivement.

## 4. Objectifs pédagogiques et contribution au bloc

### Objectifs pédagogiques

À l'issue du cours, l'apprenant sait :

1. situer Hadoop et son écosystème dans le Big Data d'aujourd'hui ;
2. stocker, lire et administrer des données sur HDFS ;
3. développer des jobs MapReduce en Python (Hadoop Streaming) avec le réflexe du test local avant le cluster ;
4. requêter HDFS en SQL via Hive (tables externes, partitions, `EXPLAIN`) ;
5. modéliser et manipuler des données HBase (shell, HappyBase) ;
6. construire un flux d'ingestion NiFi vers HDFS (processeurs, provenance, gestion des échecs) ;
7. conduire un projet complet de bout en bout, du fichier brut au résultat servi et visualisé.

### Contribution au bloc

Le titre RNCP40573 est visé sans bloc de compétences : le cours ne revendique aucun bloc.

À titre informatif, le cours travaille deux compétences du bloc optionnel BC05, **Construire et implémenter des modèles de big data et d'IA**, sans revendiquer ce bloc :

- extraire, transformer et charger les données, en évaluer la qualité et la pertinence pour les soumettre à l'interprétation de tiers ;
- concevoir une base de données adaptée aux traitements analytiques, en optimisant les performances et en facilitant l'extraction de connaissances.

Ces compétences ne constituent pas un rattachement au bloc BC05.

## 5. Programme minuté

Le fil rouge est le jeu de données Spotify (953 chansons), utilisé dans les exercices du chapitre 03 au chapitre 07 et repris dans le TP final. Les horaires suivent la journée de 9h00 à 12h30 et de 13h30 à 17h00, avec la pause déjeuner de 12h30 à 13h30.

### Jour 1 : Fondations (Hadoop, environnement, HDFS)

| Horaire | Durée | Activité |
|---|---|---|
| 09:00-09:15 | 15 min | Accueil, tour de table, présentation du fil rouge et de l'agenda |
| 09:15-10:15 | 60 min | Chapitre 01, Introduction à Hadoop : origines, limites du serveur unique, scale-out, écosystème et statut en 2026 |
| 10:15-10:30 | 15 min | Pause |
| 10:30-11:30 | 60 min | Chapitre 02, Présentation de l'environnement Hadoop : cluster Docker Compose, quatre conteneurs, scripts et interfaces web |
| 11:30-12:30 | 60 min | Exercice 02, Lancement de Hadoop : conteneurs, services, vérifications et premier fichier dans HDFS |
| 12:30-13:30 | 60 min | Déjeuner |
| 13:30-14:30 | 60 min | Chapitre 03, HDFS : pourquoi un système de fichiers distribué, blocs et réplication |
| 14:30-15:30 | 60 min | HDFS : NameNode, DataNodes, commandes et dépôt du CSV Spotify |
| 15:30-15:45 | 15 min | Pause |
| 15:45-16:20 | 35 min | Exercice 03, HDFS : dépôt du CSV, vérification et fsck |
| 16:20-17:00 | 40 min | TD 01, MapReduce, le debug local avant la machine : pipes mapper, tri et reducer, puis correction commentée |

### Jour 2 : MapReduce et Hadoop Streaming

| Horaire | Durée | Activité |
|---|---|---|
| 09:00-09:20 | 20 min | Retour sur le jour 1 : points de vigilance et fil rouge |
| 09:20-10:30 | 70 min | Chapitre 04, MapReduce et YARN : pipeline, splits, mapper et reducer |
| 10:30-10:45 | 15 min | Pause |
| 10:45-12:30 | 105 min | Shuffle et tri, contrat d'exécution, sorties `part-*` et Hadoop Streaming |
| 12:30-13:30 | 60 min | Déjeuner |
| 13:30-14:00 | 30 min | Contrat d'exécution : pannes, en-tête et nombre de reducers |
| 14:00-14:30 | 30 min | Le geste Hadoop Streaming : contrat clé/valeur et test local avant le cluster |
| 14:30-15:45 | 75 min | Exercice 04, MapReduce et YARN : premier job WordCount, soumission, interfaces web et lecture des logs |
| 15:45-16:00 | 15 min | Pause |
| 16:00-16:40 | 40 min | TD 02, Hive, la question plutôt que le traitement, puis correction commentée |
| 16:40-17:00 | 20 min | Récapitulatif du jour 2 |

### Jour 3 : YARN et Hive

| Horaire | Durée | Activité |
|---|---|---|
| 09:00-09:15 | 15 min | Retour sur le jour 2 : chiffres du TD 02, concordance entre Hive et les pipes |
| 09:15-10:30 | 75 min | YARN : ResourceManager, NodeManager, ApplicationMaster, schedulers et gestion de la mémoire |
| 10:30-10:45 | 15 min | Pause |
| 10:45-12:00 | 75 min | Chapitre 05, Hive : entrepôt SQL sur HDFS, tables externes, partitions, `EXPLAIN` et quand Hive plutôt que MapReduce |
| 12:00-12:30 | 30 min | Exercice 04, partie II : exercices 1 à 3 en autonomie |
| 12:30-13:30 | 60 min | Déjeuner |
| 13:30-14:30 | 60 min | Exercice 05, Hive : parties I à III, guidées puis autonomes |
| 14:30-14:45 | 15 min | Récapitulatif du jour 3 |
| 14:45-15:00 | 15 min | Pause |
| 15:00-15:45 | 45 min | TD 03, HBase, une table triée avant d'être interrogée, puis correction commentée |
| 15:45-16:30 | 45 min | Bouclage des exercices en autonomie |
| 16:30-17:00 | 30 min | Consolidation : reprise des requêtes Hive et préparation du jour 4 |

### Jour 4 : HBase, NiFi et la chaîne complète

| Horaire | Durée | Activité |
|---|---|---|
| 09:00-09:15 | 15 min | Retour sur le jour 3 : le tri dans HBase et les chiffres du fil rouge |
| 09:15-10:30 | 75 min | Chapitre 06, HBase : NoSQL, modèle de données, régions et ZooKeeper |
| 10:30-10:45 | 15 min | Pause |
| 10:45-11:45 | 60 min | HBase : rowkey, WAL, MemStore, HFile et HappyBase |
| 11:45-12:30 | 45 min | Exercice 06, HBase : parties guidées I et II |
| 12:30-13:30 | 60 min | Déjeuner |
| 13:30-13:50 | 20 min | TD 04, NiFi, le fichier qui raconte son histoire |
| 13:50-14:30 | 40 min | Chapitre 07, NiFi : FlowFiles, processeurs, Data Provenance et flux CSV vers TSV vers HDFS |
| 14:30-15:30 | 60 min | Exercice 07, NiFi : construction du flux d'ingestion |
| 15:30-15:45 | 15 min | Pause |
| 15:45-16:15 | 30 min | La chaîne complète : HDFS, MapReduce, Hive, HBase et NiFi |
| 16:15-16:45 | 30 min | TD 05, La chaîne, une dernière fois : répétition générale, puis correction commentée |
| 16:45-17:00 | 15 min | Récapitulatif de la semaine et annonce du TP |

### Jour 5 : TP final évalué

| Horaire | Durée | Activité |
|---|---|---|
| 09:00-09:15 | 15 min | Consignes du TP, rappel des livrables et du modèle de rapport |
| 09:15-12:30 | 195 min | TP 01 : HDFS, MapReduce Q1 et Q2, Hive Q3 |
| 12:30-13:30 | 60 min | Déjeuner |
| 13:30-15:15 | 105 min | TP 01 : HBase Q4, NiFi Q5 et visualisation Matplotlib du top 10 |
| 15:15-15:30 | 15 min | Pause |
| 15:30-16:45 | 75 min | TP 01 : rédaction du rapport et remise des livrables |
| 16:45-17:00 | 15 min | Bilan du module |

Le TP est un projet de synthèse : la même donnée traverse toute la chaîne, avec des questions inédites (classement des artistes par streams cumulés, clé composite `artiste#année`, stockage HBase, ingestion NiFi, graphique du top 10) et un bonus de changement de dimension (top des titres). Il occupe la journée, avec environ 5 heures de manipulation et la rédaction du rapport.

## 6. Méthodes pédagogiques

- **Alternance de théorie et de pratique** : chaque notion est mise en œuvre dans la séance sur le cluster, avec le dépôt d'un fichier dans HDFS, l'écriture d'un mapper et d'un reducer, une requête Hive, un `put` et un `get` HBase ou la construction d'un flux NiFi.
- **TD de premier contact** : chaque TD introduit le principe d'une brique avant son cours (TD 01 avant MapReduce, TD 02 avant Hive, TD 03 avant HBase, TD 04 avant NiFi) et se termine par une correction commentée.
- **Exercices guidés puis autonomes** : les exercices des chapitres 03 à 07 suivent le fil rouge Spotify ; les corrigés sont publics avec le cours.
- **Test local avant le cluster** : les mappers et reducers sont d'abord testés avec des pipes Unix, puis soumis à Hadoop ; les résultats sont validés par recoupement entre MapReduce, Hive et HBase.
- **Projet intégrateur** : le TP 01 reprend la chaîne complète sans filets, avec des questions nouvelles, et demande une documentation des actions et de leurs retours.
- **Encadrement** : la formation est animée par un formateur ou une formatrice, qui peut intervenir sur place ou à distance selon le mode de déroulement retenu.

## 7. Moyens

- **Cluster de TP** : Docker Compose avec quatre conteneurs (un master Hadoop, deux slaves et un conteneur NiFi). Hadoop 3.3.6, Hive 4.1.0, HBase et ZooKeeper, NiFi 2.11.0.
- **Scripts du cours** : démarrage des services et ouverture d'un terminal dans le master.
- **Interfaces web** : NameNode (port 9870), ResourceManager (port 8088) et NiFi (port 8443).
- **Poste de travail** : machine de l'apprenant avec Docker et Docker Compose, ou VM du cours accessible à distance.
- **Supports** : chapitres 01 à 07, exercices et corrigés, TD et corrigés, énoncé du TP, annexes, glossaire et ressources.
- **Données** : jeu de données Spotify (953 chansons, 644 artistes).
- **Outils** : Python 3, Hadoop Streaming, Beeline, HappyBase et Matplotlib.
- **Mode de déroulement et encadrement** : la formation peut se dérouler en présentiel, en distanciel ou en mode mixte. Le cluster peut tourner sur le poste de l'apprenant ou sur une VM distante. L'encadrement est assuré par un formateur ou une formatrice, sur place ou à distance.

## 8. Modalités d'évaluation

- **TP 01, Analyse des streams par artiste (jour 5)** : seul élément noté. Le TP est évalué sur la documentation pas à pas (contexte, commande lancée, retour observé, conclusion), le code des jobs MapReduce, les résultats produits (`part-00000` de Q1 et Q2, requêtes Hive, `get` et `scan` HBase, `top10.txt`), le graphique Matplotlib au format PDF et la matrice de contrôle des cinq outils (qui ingère, qui déplace, qui stocke, qui calcule, qui sert).
- **Exercices et TD** : formatifs. Les corrigés sont publics avec le cours ; ils ne donnent pas lieu à une note.
- **QCM évaluatif** : 23 questions sur les chapitres 01 à 06 (NiFi exclu), 20 à choix unique et 3 à réponses multiples. Il est prévu pour une session de 4 jours sans TP et n'est pas utilisé dans le parcours de 5 jours, où le TP fait foi. Il est disponible sur l'outil d'évaluation en ligne (LMS).

## 9. Accessibilité

Les supports du cours sont écrits (Markdown et PDF) et les manipulations s'exécutent sur un cluster Docker local ou sur une VM distante, ce qui laisse le choix du poste de travail. La formation peut se dérouler en présentiel, en distanciel ou en mode mixte. Les demandes d'aménagement individuel sont traitées avec l'organisme de formation.

## 10. Ressources

Les ressources ci-dessous sont citées par leur titre. Chaque chapitre est résumé en une ou deux phrases, puis suivi de sa portée pédagogique, rattachée aux objectifs numérotés de la section 4.

### Chapitres

- **Chapitre 01, Introduction à Hadoop** : il retrace les origines de Hadoop, explique les limites du stockage centralisé, présente l'architecture HDFS, MapReduce et YARN, les fichiers de configuration et l'écosystème en 2026. Portée : objectif 1, en donnant la vue d'ensemble qui permet de situer chaque brique avant de la manipuler.
- **Chapitre 02, Présentation de l'environnement Hadoop** : il décrit le cluster Docker Compose du cours, ses quatre conteneurs, ses scripts de démarrage et les interfaces web, ainsi que l'accès à une VM distante. Portée : objectif 2, en installant le poste de travail et les réflexes de vérification des services.
- **Chapitre 03, HDFS** : il explique pourquoi un système de fichiers distribué existe, comment les fichiers sont découpés en blocs et répliqués, puis détaille les commandes quotidiennes et les rôles du NameNode, des DataNodes et du Secondary NameNode. Portée : objectif 2, en faisant lire, déposer et vérifier des données dans HDFS.
- **Chapitre 04, MapReduce et YARN** : il présente le pipeline MapReduce, la distinction entre bloc HDFS, split et conteneur YARN, le shuffle et le tri, le contrat Hadoop Streaming, le test local et la lecture des logs. Portée : objectif 3, en faisant écrire, tester et soumettre des jobs MapReduce en Python.
- **Chapitre 05, Hive, l'entrepôt SQL sur Hadoop** : il montre comment Hive interroge des données HDFS en SQL, distingue tables externes et managées, explique les partitions, `EXPLAIN` et le lien avec MapReduce. Portée : objectif 4, en faisant écrire des requêtes SQL sur les données du fil rouge.
- **Chapitre 06, HBase** : il présente le modèle clé/valeur de HBase, son architecture en régions, le rôle de ZooKeeper, le stockage WAL, MemStore et HFile, puis la manipulation par le shell et HappyBase. Portée : objectif 5, en faisant concevoir une table et lire des données par leur clé.
- **Chapitre 07, NiFi, l'usine à flux de données** : il traite le problème de l'ingestion, le modèle dataflow de NiFi (FlowFile, processeurs, connections, back pressure), la Data Provenance et la construction d'un flux CSV vers TSV vers HDFS. Portée : objectif 6, en faisant construire et surveiller un flux d'ingestion avec gestion des échecs.
- **Glossaire et ressources** : il rassemble les sigles, les termes et les liens de référence du cours. Portée : objectifs 1 à 7, en fournissant le vocabulaire commun et les points de départ pour approfondir chaque notion.

### TP, exercices et TD

- **TP 01, Analyse des streams par artiste** : projet de synthèse évalué, il fait traverser toute la chaîne à la même donnée, du dépôt HDFS au graphique du top 10, avec un rapport qui documente chaque action et son retour. Portée : objectifs 2 à 7, en particulier l'objectif 7, car il mobilise ensemble HDFS, MapReduce, Hive, HBase et NiFi.
- **Exercice 02, Lancement de Hadoop** : il fait démarrer les conteneurs et les services, ouvrir les interfaces web et déposer un premier fichier dans HDFS. Portée : objectif 2, en installant les gestes de vérification du cluster.
- **Exercice 03, HDFS** : il fait déposer le CSV Spotify, vérifier son intégrité et observer ses blocs et sa réplication. Portée : objectif 2, en appliquant les commandes HDFS à une donnée réelle.
- **Exercice 04, MapReduce et YARN** : il fait écrire un premier job WordCount, puis calculer des totaux et des moyennes sur le jeu Spotify, avec une clé composite. Portée : objectif 3, en allant du job minimal aux agrégations du fil rouge.
- **Exercice 05, Hive** : il fait créer des tables et écrire des requêtes SQL sur les données déposées dans HDFS, puis comparer les résultats avec ceux de MapReduce. Portée : objectif 4, en consolidant la lecture SQL et le recoupement entre moteurs.
- **Exercice 06, HBase** : il fait manipuler HBase par le shell et HappyBase, puis stocker les résultats d'un job MapReduce dans une table. Portée : objectif 5, en reliant le modèle clé/valeur au calcul distribué.
- **Exercice 07, NiFi** : il fait construire un flux d'ingestion, le surveiller dans Data Provenance et traiter les échecs. Portée : objectif 6, en appliquant le modèle dataflow à un fichier réel.
- **TD 01, MapReduce, le debug local avant la machine** : il fait simuler le shuffle avec des pipes Unix avant de soumettre un job. Portée : objectif 3, en installant le réflexe du test local.
- **TD 02, Hive, la question plutôt que le traitement** : il fait formuler une question et la résoudre en SQL sans écrire de mapper ni de reducer. Portée : objectif 4, en montrant ce que le déclaratif apporte au traitement distribué.
- **TD 03, HBase, une table triée avant d'être interrogée** : il fait observer le rôle de la rowkey et le tri lexicographique avant de lire une table. Portée : objectif 5, en préparant la conception de la table du TP.
- **TD 04, NiFi, le fichier qui raconte son histoire** : il fait suivre un fichier dans Data Provenance, du processeur source à la destination. Portée : objectif 6, en montrant la traçabilité de l'ingestion.
- **TD 05, La chaîne, une dernière fois** : il fait rejouer la chaîne complète en local sur la donnée du fil rouge, sans question nouvelle. Portée : objectifs 2 à 7, en servant de répétition générale avant le TP.

### Documents de référence

- **Annexes** : elles comprennent les scripts de référence des jobs MapReduce, de la préparation des données, du stockage HBase et de la visualisation, ainsi que des fiches de connexion à la VM (SSH, SCP, FileZilla, PuTTY, bureau à distance, ODBC). Portée : objectifs 2 à 7, en fournissant les commandes et les scripts de départ.
- **Dépôt public du cours** : il contient les chapitres, les exercices et leurs corrigés, les TD et leurs corrigés, l'énoncé du TP, les annexes, le glossaire et le jeu de données Spotify. Adresse : <https://github.com/DiginamicAcademy/cours-hadoop>

## 11. Mise à jour

Document mis à jour le 7 décembre 2026. Il correspond à la version **v0.19.3** du cours public. Référentiel RNCP consulté le 7 décembre 2026 : fiche RNCP40573 (https://www.francecompetences.fr/recherche/rncp/40573/).
