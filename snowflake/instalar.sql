-- Crea el procedimiento CARGAR_CLIMA con el código Python del repositorio (snowflake_lectura.py) y lo ejecuta.
-- Carga una tabla por provincia en CLIMA.CLIMA. Uso: pulsa Fetch en el repositorio y luego, en este archivo, ··· » Execute immediate.
USE WAREHOUSE COMPUTE_WH;

CREATE OR REPLACE PROCEDURE CLIMA.PUBLIC.CARGAR_CLIMA(REPO STRING)
  RETURNS STRING
  LANGUAGE PYTHON
  RUNTIME_VERSION = '3.11'
  PACKAGES = ('snowflake-snowpark-python')
  IMPORTS = ('@CLIMA.PUBLIC.CLIMA/branches/main/snowflake_lectura.py')
  HANDLER = 'snowflake_lectura.main'
  EXECUTE AS CALLER;

CALL CLIMA.PUBLIC.CARGAR_CLIMA('CLIMA.PUBLIC.CLIMA');
