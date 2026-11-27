# Taxi Analytics Spark

Petit dépôt d'apprentissage pour étudier Apache Spark avec PySpark et pratiquer sur un mini-projet d'analyse de trajets de taxi.

## Fonctionnalités
- Chargement des trajets, chauffeurs et zones depuis des fichiers CSV.
- Nettoyage des données et vérification de leur qualité.
- Enrichissement des trajets avec le revenu total, la durée en heures, la vitesse moyenne et une catégorie de distance.
- Analyses des revenus et du nombre de trajets par chauffeur, ville de départ et type de véhicule.
- Export des résultats au format Parquet.

## Installation
```bash
python -m venv sparkEnv
# Windows: sparkEnv\Scripts\activate
# Linux/macOS: source sparkEnv/bin/activate
pip install -r requirements.txt
```

Java 17 est recommandé. Place `trips.csv`, `drivers.csv` et `zones.csv` dans `data/raw/`.

## Exécution
Depuis le dossier parent de `taxiAnalyticsSpark`:
```bash
python -m taxiAnalyticsSpark.src.main
```

Les tables Parquet sont écrites dans `data/processed/`.

## Tests
```bash
python -m unittest discover -s tests
```

## Règles métier
- Les indicateurs de revenus portent sur les trajets `Completed`.
- Revenu = `fareAmount + tipAmount`.
- Les lignes sans date, durée, distance, identifiants ou prix sont écartées.
- Les pourboires manquants sont remplacés par 0.
- Les doublons sont identifiés par `tripId`.
- L'analyse par ville utilise la ville de départ (`pickupCity`).
