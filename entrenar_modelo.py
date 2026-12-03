# Databricks notebook source
# MAGIC %md
# MAGIC # Reentrenamiento automático · Temperatura de Málaga dentro de 24 horas
# MAGIC Cada vez que se ejecuta (a mano o desde el job):
# MAGIC 1. Comprueba si hay **datos nuevos** desde el último entrenamiento. Si no los hay, termina sin hacer nada.
# MAGIC 2. Entrena un **modelo candidato** (*challenger*) con todos los datos disponibles.
# MAGIC 3. Lo compara con el modelo en producción (*champion*) sobre los **últimos 30 días**.
# MAGIC 4. Lo registra en Unity Catalog y, **solo si mejora**, le pasa la etiqueta `champion`.

# COMMAND ----------
dbutils.widgets.dropdown("forzar", "no", ["no", "si"], "Forzar reentrenamiento")
dbutils.widgets.text("mejora_minima_pct", "0", "Mejora mínima para promocionar (%)")

import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from mlflow.models import infer_signature
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error

mlflow.set_registry_uri("databricks-uc")
client = MlflowClient()

MODELO = "workspace.clima.temp_malaga_24h"          # modelo registrado en Unity Catalog
OBJETIVO = "malaga"                                   # provincia a predecir
PROVINCIAS = ["malaga", "madrid", "sevilla", "granada", "cadiz", "cordoba", "almeria"]
HORIZONTE = 24                                        # horas hacia delante
usuario = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{usuario}/clima_reentrenamiento")

# COMMAND ----------
# 1. ¿Hay datos nuevos desde el último entrenamiento?
ultimo_dato = str(spark.sql(f"SELECT max(fecha_hora_utc) FROM workspace.clima.{OBJETIVO}").first()[0])

try:
    champion = client.get_model_version_by_alias(MODELO, "champion")
except Exception:
    champion = None

entrenado_hasta = champion.tags.get("datos_hasta") if champion else None
print(f"Último dato disponible: {ultimo_dato} · Champion entrenado hasta: {entrenado_hasta}")

if champion and entrenado_hasta == ultimo_dato and dbutils.widgets.get("forzar") == "no":
    dbutils.notebook.exit("Sin datos nuevos: no se reentrena")

# COMMAND ----------
# 2. Preparar datos: temperatura de varias provincias a la misma hora (gracias a la clave fecha_hora_utc)
cols = ", ".join(f"{p}.temperatura_c AS {p}" for p in PROVINCIAS)
joins = " ".join(
    f"JOIN workspace.clima.{p} {p} ON {p}.fecha_hora_utc = {OBJETIVO}.fecha_hora_utc"
    for p in PROVINCIAS if p != OBJETIVO)
pdf = spark.sql(f"""
    SELECT {OBJETIVO}.fecha_hora_utc AS t, {cols}
    FROM workspace.clima.{OBJETIVO} {OBJETIVO} {joins}
    WHERE {OBJETIVO}.fecha_hora_utc >= '2010-01-01'
""").toPandas()
pdf = pdf.sort_values("t").set_index("t").asfreq("h")


def variables(df):
    X = df[PROVINCIAS].copy()
    X["obj_hace_1h"] = df[OBJETIVO].shift(1)
    X["obj_hace_24h"] = df[OBJETIVO].shift(24)
    X["hora_sin"] = np.sin(2 * np.pi * df.index.hour / 24)
    X["hora_cos"] = np.cos(2 * np.pi * df.index.hour / 24)
    X["dia_sin"] = np.sin(2 * np.pi * df.index.dayofyear / 365.25)
    X["dia_cos"] = np.cos(2 * np.pi * df.index.dayofyear / 365.25)
    return X


datos = variables(pdf).assign(y=pdf[OBJETIVO].shift(-HORIZONTE)).dropna()
corte = datos.index.max() - pd.Timedelta(days=30)
train, test = datos[datos.index <= corte], datos[datos.index > corte]
X_cols = [c for c in datos.columns if c != "y"]
print(f"Entrenamiento: {len(train)} horas · Prueba (últimos 30 días): {len(test)} horas")

# COMMAND ----------
# 3. Entrenar el candidato y compararlo con el champion sobre los mismos 30 días
with mlflow.start_run(run_name=f"reentreno_{ultimo_dato[:10]}") as run:
    modelo = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05, random_state=42)
    modelo.fit(train[X_cols], train.y)

    mae_nuevo = mean_absolute_error(test.y, modelo.predict(test[X_cols]))
    mae_persistencia = mean_absolute_error(test.y, test[OBJETIVO])   # "mañana igual que ahora"

    mae_champion = None
    if champion:
        try:
            m_champ = mlflow.pyfunc.load_model(f"models:/{MODELO}@champion")
            mae_champion = mean_absolute_error(test.y, m_champ.predict(test[X_cols]))
        except Exception as e:
            print("No se pudo evaluar el champion:", e)

    mlflow.log_params({"horizonte_h": HORIZONTE, "provincias": ",".join(PROVINCIAS), "datos_hasta": ultimo_dato})
    mlflow.log_metrics({"mae_nuevo": mae_nuevo, "mae_persistencia": mae_persistencia,
                        **({"mae_champion": mae_champion} if mae_champion is not None else {})})

    info = mlflow.sklearn.log_model(
        modelo, artifact_path="modelo", registered_model_name=MODELO,
        signature=infer_signature(train[X_cols], modelo.predict(train[X_cols].head(100))),
        input_example=train[X_cols].head(3))

# COMMAND ----------
# 4. Registrar y decidir si se promociona
version = info.registered_model_version
client.set_model_version_tag(MODELO, version, "datos_hasta", ultimo_dato)
client.set_model_version_tag(MODELO, version, "mae_30d", f"{mae_nuevo:.3f}")

mejora_min = float(dbutils.widgets.get("mejora_minima_pct")) / 100
promociona = mae_champion is None or mae_nuevo < mae_champion * (1 - mejora_min)

if promociona:
    client.set_registered_model_alias(MODELO, "champion", version)
    decision = f"Versión {version} PROMOCIONADA a champion"
else:
    client.set_registered_model_alias(MODELO, "challenger", version)
    decision = f"Versión {version} se queda como challenger (no mejora al champion)"

resumen = pd.DataFrame([{
    "version": version, "datos_hasta": ultimo_dato,
    "mae_nuevo": round(mae_nuevo, 3),
    "mae_champion_anterior": None if mae_champion is None else round(mae_champion, 3),
    "mae_persistencia": round(mae_persistencia, 3),
    "decision": decision}])
display(resumen)
print(decision)
