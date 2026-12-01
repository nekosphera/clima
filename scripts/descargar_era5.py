"""Descarga del Earth Data Hub (Destination Earth) la temperatura y la
precipitación horarias de ERA5 en la capital de cada provincia
(scripts/provincias.csv) y guarda un CSV por provincia en data/.
La primera vez descarga desde INICIO; después solo añade las horas nuevas."""
import os
import pandas as pd
import xarray as xr

TOKEN = os.environ["EDH_TOKEN"]
URL = f"https://edh:{TOKEN}@data.earthdatahub.destine.eu/era5/reanalysis-era5-single-levels-v0.zarr"
INICIO = pd.Timestamp("2020-01-01")

prov = pd.read_csv("scripts/provincias.csv")
os.makedirs("data", exist_ok=True)

# Desde dónde descargar: la última hora ya guardada (o INICIO)
ultimas = []
for p in prov.provincia:
    f = f"data/{p}.csv"
    ultimas.append(pd.read_csv(f, usecols=["fecha_hora_utc"]).fecha_hora_utc.max() if os.path.exists(f) else None)
desde = min((pd.Timestamp(u) + pd.Timedelta(hours=1)) if u else INICIO for u in ultimas)

ds = xr.open_dataset(URL, engine="zarr", chunks={})
t = "valid_time" if "valid_time" in ds.coords else "time"
lon = prov.lon % 360 if float(ds.longitude.max()) > 180 else prov.lon

# Punto de rejilla más cercano a cada capital (selección vectorizada)
puntos = ds[["t2m", "tp"]].sel(
    latitude=xr.DataArray(prov.lat.values, dims="provincia"),
    longitude=xr.DataArray(lon.values, dims="provincia"),
    method="nearest",
).assign_coords(provincia=prov.provincia.values)

fin = pd.Timestamp(ds[t].values.max())
print(f"Descargando de {desde} a {fin}")

nuevos = []
for anio in range(desde.year, fin.year + 1):
    ini_a = max(desde, pd.Timestamp(f"{anio}-01-01"))
    fin_a = min(fin, pd.Timestamp(f"{anio}-12-31 23:00"))
    if ini_a > fin_a:
        continue
    bloque = puntos.sel({t: slice(ini_a, fin_a)}).compute()
    df = bloque.to_dataframe()[["t2m", "tp"]].reset_index()
    nuevos.append(df)
    print(f"  {anio}: {len(df)} filas")

if not nuevos:
    print("Nada nuevo")
    raise SystemExit

todo = pd.concat(nuevos)
todo["temperatura_c"] = (todo.t2m - 273.15).round(2)
todo["precipitacion_mm"] = (todo.tp * 1000).clip(lower=0).round(2)
todo = todo.rename(columns={t: "fecha_hora_utc"})

for p, g in todo.groupby("provincia"):
    g = g[["fecha_hora_utc", "temperatura_c", "precipitacion_mm"]].dropna()
    f = f"data/{p}.csv"
    if os.path.exists(f):
        g = pd.concat([pd.read_csv(f, parse_dates=["fecha_hora_utc"]), g])
    g = g.drop_duplicates("fecha_hora_utc").sort_values("fecha_hora_utc")
    g.to_csv(f, index=False, date_format="%Y-%m-%d %H:%M:%S")
print("Hecho")
