# Clima horario por provincia (ERA5 · Destination Earth)

Temperatura (ºC) y precipitación (mm) **hora a hora desde 2000** en la capital de cada
provincia española, a partir del reanálisis ERA5 del Earth Data Hub de Destination Earth.

- `data/<provincia>/<año>.csv` → `fecha_hora_utc`, `temperatura_c`, `precipitacion_mm`
- `scripts/provincias.csv` → provincias y coordenadas de su capital
- GitHub comprueba **cada hora** si hay horas nuevas publicadas y solo añade las que faltan.
- Las horas están en UTC: en España hay que sumar 1 hora en invierno y 2 en verano.

## Uso en Databricks Free Edition
- **A mano:** Workspace → Create → Git folder → pegar la URL de este repo → abrir `databricks_lectura.py` → Run all.
  Se crea una tabla por provincia en `workspace.clima`, con `fecha_hora_utc` como clave principal.
- **Programado:** `databricks jobs create --json @job_clima.json` crea un job que cada hora (minuto 40)
  lee el repo de GitHub, añade a las tablas solo las horas nuevas y, si hay datos nuevos, reentrena el modelo.

## Reentrenamiento automático (`entrenar_modelo.py`)
Predice la temperatura de Málaga dentro de 24 horas a partir de varias provincias andaluzas y Madrid.
Si hay datos nuevos, entrena un candidato, lo compara con el modelo en producción (alias `champion`)
sobre los últimos 30 días y solo lo promociona si mejora. Modelo registrado en `workspace.clima.temp_malaga_24h`.
