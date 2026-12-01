# Databricks notebook source
# MAGIC %md
# MAGIC # Clima horario por provincia (ERA5 · Destination Earth)
# MAGIC Carga en `workspace.clima` una tabla por provincia, con `fecha_hora_utc` como clave principal.
# MAGIC Es **incremental**: la primera vez carga todo (desde 2000) y después solo añade las horas nuevas (MERGE).
# MAGIC Se puede ejecutar a mano (haz **Pull** antes en el Git folder) o como job programado.

# COMMAND ----------
import glob, os
import pandas as pd

# Ruta de los datos: carpeta del repo, tanto en Git folder como en un job conectado a GitHub
try:
    base = os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
    repo = f"/Workspace{base}" if os.path.isdir(f"/Workspace{base}/data") else os.getcwd()
except Exception:
    repo = os.getcwd()
print("Leyendo datos de", repo)

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.clima")

# COMMAND ----------
resumen = []
for carpeta in sorted(glob.glob(f"{repo}/data/*/")):
    provincia = os.path.basename(carpeta.rstrip("/"))
    tabla = f"workspace.clima.{provincia}"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tabla} (
            fecha_hora_utc   TIMESTAMP NOT NULL,
            temperatura_c    DOUBLE,
            precipitacion_mm DOUBLE,
            CONSTRAINT pk_{provincia} PRIMARY KEY (fecha_hora_utc)
        )""")

    # Solo leemos los años a partir del último dato cargado
    ultimo = spark.sql(f"SELECT max(fecha_hora_utc) FROM {tabla}").first()[0]
    ficheros = sorted(glob.glob(f"{carpeta}*.csv"))
    if ultimo is not None:
        ficheros = [f for f in ficheros if int(os.path.basename(f)[:4]) >= ultimo.year]
    pdf = pd.concat([pd.read_csv(f, parse_dates=["fecha_hora_utc"]) for f in ficheros])
    if ultimo is not None:
        pdf = pdf[pdf.fecha_hora_utc > pd.Timestamp(ultimo)]
    if pdf.empty:
        resumen.append((provincia, 0)); continue

    spark.createDataFrame(pdf).createOrReplaceTempView("nuevos")
    spark.sql(f"""
        MERGE INTO {tabla} t USING nuevos n ON t.fecha_hora_utc = n.fecha_hora_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    resumen.append((provincia, len(pdf)))

display(spark.createDataFrame(resumen, "provincia string, filas_nuevas long"))

# COMMAND ----------
# MAGIC %sql
# MAGIC -- Ejemplo: Málaga, Madrid y Bilbao a la misma hora (últimas 48 horas disponibles)
# MAGIC SELECT m.fecha_hora_utc,
# MAGIC        m.temperatura_c  AS malaga,
# MAGIC        md.temperatura_c AS madrid,
# MAGIC        b.temperatura_c  AS bilbao
# MAGIC FROM workspace.clima.malaga m
# MAGIC JOIN workspace.clima.madrid  md USING (fecha_hora_utc)
# MAGIC JOIN workspace.clima.bizkaia b  USING (fecha_hora_utc)
# MAGIC ORDER BY m.fecha_hora_utc DESC
# MAGIC LIMIT 48
