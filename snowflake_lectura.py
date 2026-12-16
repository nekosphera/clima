# Carga incremental del clima horario por provincia en Snowflake (versión Snowpark de databricks_lectura.py)
# Crea en el esquema CLIMA una tabla por provincia con FECHA_HORA_UTC como clave principal.
# La primera vez carga todo (desde 2000); después solo añade las horas nuevas (MERGE).
import re

def main(session, repo: str) -> str:
    origen = f"@{repo}/branches/main/data"
    session.sql(f"ALTER GIT REPOSITORY {repo} FETCH").collect()          # equivalente al "Pull"
    session.sql("CREATE SCHEMA IF NOT EXISTS CLIMA").collect()
    session.sql("CREATE STAGE IF NOT EXISTS CLIMA.STG_CLIMA").collect()   # copia de trabajo de los CSV
    session.sql("""CREATE FILE FORMAT IF NOT EXISTS CLIMA.FF_CSV
                   TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"'""").collect()

    # Provincias y años disponibles en el repositorio (data/<provincia>/<año>.csv)
    ficheros = {}
    for fila in session.sql(f"LS {origen}/").collect():
        m = re.search(r"data/([^/]+)/(\d{4})\.csv$", fila["name"])
        if m:
            ficheros.setdefault(m.group(1), []).append(int(m.group(2)))

    resumen = []
    for provincia in sorted(ficheros):
        tabla = f"CLIMA.{provincia.upper()}"
        session.sql(f"""
            CREATE TABLE IF NOT EXISTS {tabla} (
                FECHA_HORA_UTC   TIMESTAMP_NTZ NOT NULL,
                TEMPERATURA_C    FLOAT,
                PRECIPITACION_MM FLOAT,
                CONSTRAINT PK_{provincia.upper()} PRIMARY KEY (FECHA_HORA_UTC))""").collect()

        # Solo leemos los años a partir del último dato cargado
        ultimo = session.sql(f"SELECT MAX(FECHA_HORA_UTC) FROM {tabla}").collect()[0][0]
        anios = sorted(a for a in ficheros[provincia] if ultimo is None or a >= ultimo.year)
        patron = r".*(" + "|".join(str(a) for a in anios) + r")[.]csv"

        session.sql(f"""COPY FILES INTO @CLIMA.STG_CLIMA/data/{provincia}/
                        FROM {origen}/{provincia}/ PATTERN = '{patron}'""").collect()

        filtro = f"WHERE f > '{ultimo}'::TIMESTAMP_NTZ" if ultimo is not None else ""
        res = session.sql(f"""
            MERGE INTO {tabla} t USING (
                SELECT f, temp, prec FROM (
                    SELECT TO_TIMESTAMP_NTZ($1) AS f, TRY_TO_DOUBLE($2) AS temp, TRY_TO_DOUBLE($3) AS prec
                    FROM @CLIMA.STG_CLIMA/data/{provincia}/
                         (FILE_FORMAT => 'CLIMA.FF_CSV', PATTERN => '{patron}'))
                {filtro}
                QUALIFY ROW_NUMBER() OVER (PARTITION BY f ORDER BY f) = 1) n
            ON t.FECHA_HORA_UTC = n.f
            WHEN MATCHED THEN UPDATE SET TEMPERATURA_C = n.temp, PRECIPITACION_MM = n.prec
            WHEN NOT MATCHED THEN INSERT VALUES (n.f, n.temp, n.prec)""").collect()
        resumen.append(f"{provincia}: {res[0][0]} filas nuevas")

    return f"{len(resumen)} provincias procesadas\n" + "\n".join(resumen)
