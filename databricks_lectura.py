# Databricks notebook source
# MAGIC %md
# MAGIC # Clima horario por provincia (ERA5 · Destination Earth)
# MAGIC Crea una tabla por provincia en el esquema `workspace.clima`, con la fecha y hora (UTC) como clave principal.
# MAGIC Así se pueden cruzar varias provincias por la misma hora.
# MAGIC Haz **Pull** en el Git folder antes de ejecutar para tener la última versión.

# COMMAND ----------
import glob, os
import pandas as pd

usuario = spark.sql("SELECT current_user()").first()[0]
repo = f"/Workspace/Users/{usuario}/clima"

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.clima")

for f in sorted(glob.glob(f"{repo}/data/*.csv")):
    provincia = os.path.basename(f).replace(".csv", "")
    tabla = f"workspace.clima.{provincia}"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tabla} (
            fecha_hora_utc   TIMESTAMP NOT NULL,
            temperatura_c    DOUBLE,
            precipitacion_mm DOUBLE,
            CONSTRAINT pk_{provincia} PRIMARY KEY (fecha_hora_utc)
        )""")
    pdf = pd.read_csv(f, parse_dates=["fecha_hora_utc"])
    spark.createDataFrame(pdf).write.mode("overwrite").insertInto(tabla)
    print(f"{tabla}: {len(pdf)} filas")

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
