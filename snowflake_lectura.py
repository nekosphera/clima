# Carga incremental del clima horario por provincia en Snowflake (versión Snowpark de databricks_lectura.py)
# Crea el esquema CLIMA (en la misma base de datos que el GIT REPOSITORY) con una tabla por provincia.
# La primera vez carga todo (desde 2000); después solo añade las horas nuevas (MERGE).
# Se puede usar como procedimiento (CALL CARGAR_CLIMA('CLIMA_REPO')) o ejecutar snowflake/cargar_clima.py en un Workspace.
import re


def _fila(r):
    return {k.lower().strip('"'): v for k, v in r.as_dict().items()}


def buscar_repo(session):
    """Devuelve el nombre completo del GIT REPOSITORY que apunta a github.com/nekosphera/clima."""
    for r in session.sql("SHOW GIT REPOSITORIES IN ACCOUNT").collect():
        f = _fila(r)
        if "nekosphera/clima" in str(f.get("origin", "")).lower():
            return f'{f["database_name"]}.{f["schema_name"]}.{f["name"]}'
    raise ValueError("No encuentro ningún GIT REPOSITORY de https://github.com/nekosphera/clima")


def main(session, repo: str = None) -> str:
    if not repo:
        repo = buscar_repo(session)
    if repo.count(".") == 0:                                   # nombre corto: usar la base de datos actual
        repo = f"{session.get_current_database()}.{session.get_current_schema()}.{repo}"
    bd = repo.split(".")[0]
    esquema = f"{bd}.CLIMA"
    stage = f"@{esquema}.STG_CLIMA"
    origen = f"@{repo}/branches/main/data"

    try:
        session.sql(f"ALTER GIT REPOSITORY {repo} FETCH").collect()      # equivalente al "Pull"
    except Exception as e:
        print("Aviso: no se pudo hacer FETCH del repositorio:", e)
    session.sql(f"CREATE SCHEMA IF NOT EXISTS {esquema}").collect()
    session.sql(f"CREATE STAGE IF NOT EXISTS {esquema}.STG_CLIMA").collect()
    session.sql(f"""CREATE FILE FORMAT IF NOT EXISTS {esquema}.FF_CSV
                    TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"'""").collect()

    # Provincias y años disponibles en el repositorio (data/<provincia>/<año>.csv)
    ficheros = {}
    for r in session.sql(f"LS {origen}/").collect():
        m = re.search(r"data/([^/]+)/(\d{4})\.csv$", str(_fila(r)["name"]))
        if m:
            ficheros.setdefault(m.group(1), []).append(int(m.group(2)))

    if not ficheros:
        raise ValueError(f"No encuentro CSV en {origen}/ (¿se ha hecho Fetch del repositorio?)")

    resumen = []
    for provincia in sorted(ficheros):
        tabla = f"{esquema}.{provincia.upper()}"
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

        session.sql(f"""COPY FILES INTO {stage}/data/{provincia}/
                        FROM {origen}/{provincia}/ PATTERN = '{patron}'""").collect()

        filtro = f"WHERE f > '{ultimo}'::TIMESTAMP_NTZ" if ultimo is not None else ""
        res = session.sql(f"""
            MERGE INTO {tabla} t USING (
                SELECT f, temp, prec FROM (
                    SELECT TO_TIMESTAMP_NTZ($1) AS f, TRY_TO_DOUBLE($2) AS temp, TRY_TO_DOUBLE($3) AS prec
                    FROM {stage}/data/{provincia}/
                         (FILE_FORMAT => '{esquema}.FF_CSV', PATTERN => '{patron}'))
                {filtro}
                QUALIFY ROW_NUMBER() OVER (PARTITION BY f ORDER BY f) = 1) n
            ON t.FECHA_HORA_UTC = n.f
            WHEN MATCHED THEN UPDATE SET TEMPERATURA_C = n.temp, PRECIPITACION_MM = n.prec
            WHEN NOT MATCHED THEN INSERT VALUES (n.f, n.temp, n.prec)""").collect()
        resumen.append(f"{provincia}: {res[0][0]} filas nuevas")

    return f"{len(resumen)} provincias cargadas en {esquema}\n" + "\n".join(resumen)
