import pandas as pd
from pathlib import Path

# Cherche le premier CSV de juillet 2024 (même dans les sous-dossiers)
fichier = sorted(Path("data/raw/trips/202407").rglob("*.csv"))[0]
print("Fichier lu :", fichier)

# On lit seulement 100 000 lignes pour aller vite
df = pd.read_csv(fichier, nrows=100_000)

print("\nColonnes :")
print(df.columns.tolist())

print("\nLes 5 premières lignes :")
print(df.head())

print("\nValeurs manquantes par colonne :")
print(df.isna().sum())

print("\nRépartition abonnés / occasionnels :")
print(df["member_casual"].value_counts())