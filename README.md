# Taxi Analytics Spark

Mini-projet ETL PySpark sur des données synthétiques de trajets.

## Installation
```bash
python -m venv sparkEnv
# Windows: sparkEnv\Scripts\activate
# Linux/macOS: source sparkEnv/bin/activate
pip install -r requirements.txt
```

Java 17 est recommandé. Place `trips.csv`, `drivers.csv` et `zones.csv` dans `data/raw/`.

## Exécution
Depuis la racine du projet:
```bash
python -m src.main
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
