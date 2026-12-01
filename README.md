# Clima horario por provincia (ERA5 · Destination Earth)

Temperatura (ºC) y precipitación (mm) **hora a hora desde 2020** en la capital de cada
provincia española, a partir del reanálisis ERA5 del Earth Data Hub de Destination Earth.

- `data/<provincia>.csv` → `fecha_hora_utc`, `temperatura_c`, `precipitacion_mm`
- `scripts/provincias.csv` → provincias y coordenadas de su capital
- Se actualiza solo el día 3 de cada mes (ERA5 se publica con unos días de retraso).
- Las horas están en UTC: en España hay que sumar 1 hora en invierno y 2 en verano.

Uso en Databricks Free Edition: Workspace → Create → Git folder → pegar la URL de este repo
(sin cambiar el nombre de la carpeta) → abrir `databricks_lectura.py` → Run all.
Se crea una tabla por provincia en `workspace.clima`, con `fecha_hora_utc` como clave principal.
