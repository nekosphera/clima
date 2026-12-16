-- Crea en Snowflake el notebook CARGAR_CLIMA a partir de este repositorio y lo ejecuta (carga las tablas de CLIMA.CLIMA).
-- Uso: en el repositorio de Snowflake, pulsa Fetch y luego, en este archivo, ··· » Execute immediate.
USE WAREHOUSE COMPUTE_WH;

CREATE OR REPLACE NOTEBOOK CLIMA.PUBLIC.CARGAR_CLIMA
  FROM '@CLIMA.PUBLIC.CLIMA/branches/main/snowflake/'
  MAIN_FILE = 'cargar_clima.ipynb'
  QUERY_WAREHOUSE = COMPUTE_WH;

ALTER NOTEBOOK CLIMA.PUBLIC.CARGAR_CLIMA ADD LIVE VERSION FROM LAST;

EXECUTE NOTEBOOK CLIMA.PUBLIC.CARGAR_CLIMA();
