"""Descarga del Earth Data Hub (Destination Earth) la temperatura y la
precipitación horarias de ERA5 en la capital de cada provincia
(scripts/provincias.csv). Guarda un CSV por provincia y año:
data/<provincia>/<año>.csv

Es incremental: solo descarga las horas que faltan (hacia atrás hasta INICIO
y hacia delante hasta el último dato publicado)."""
import glob
import os
import pandas as pd
import xarray as xr

TOKEN = os.environ["EDH_TOKEN"]
URL = f"https://edh:{TOKEN}@data.earthdatahub.destine.eu/era5/reanalysis-era5-single-levels-v0.zarr"
INICIO = pd.Timestamp("2000-01-01")
H = pd.Timedelta(hours=1)

prov = pd.read_csv("scripts/provincias.csv")

# Rango ya guardado (común a todas las provincias)
primeras, ultimas = [], []
for p in prov.provincia:
    fs = sorted(glob.glob(f"data/{p}/*.csv"))
    if not fs:
        primeras.append(None); ultimas.append(None); continue
    primeras.append(pd.read_csv(fs[0], usecols=[0]).iloc[:, 0].min())
    ultimas.append(pd.read_csv(fs[-1], usecols=[0]).iloc[:, 0].max())
completo = all(primeras)

ds = xr.open_dataset(URL, engine="zarr", chunks={})
t = "valid_time" if "valid_time" in ds.coords else "time"
fin = pd.Timestamp(ds[t].values.max())
lon = prov.lon % 360 if float(ds.longitude.max()) > 180 else prov.lon

if completo:
    tramos = [(INICIO, max(pd.Timestamp(x) for x in primeras) - H),
              (min(pd.Timestamp(x) for x in ultimas) + H, fin)]
else:
    tramos = [(INICIO, fin)]
tramos = [(a, b) for a, b in tramos if a <= b]
if not tramos:
    print(f"Nada nuevo (último dato publicado: {fin})")
    raise SystemExit

puntos = ds[["t2m", "tp"]].sel(
    latitude=xr.DataArray(prov.lat.values, dims="provincia"),
    longitude=xr.DataArray(lon.values, dims="provincia"),
    method="nearest",
).assign_coords(provincia=prov.provincia.values)


def guardar(df):
    df = df.rename(columns={t: "fecha_hora_utc"})
    df["temperatura_c"] = (df.t2m - 273.15).round(2)
    df["precipitacion_mm"] = (df.tp * 1000).clip(lower=0).round(2)
    df["anio"] = df.fecha_hora_utc.dt.year
    for (p, anio), g in df.groupby(["provincia", "anio"]):
        g = g[["fecha_hora_utc", "temperatura_c", "precipitacion_mm"]].dropna()
        f = f"data/{p}/{anio}.csv"
        os.makedirs(os.path.dirname(f), exist_ok=True)
        if os.path.exists(f):
            g = pd.concat([pd.read_csv(f, parse_dates=["fecha_hora_utc"]), g])
        g = g.drop_duplicates("fecha_hora_utc").sort_values("fecha_hora_utc")
        g.to_csv(f, index=False, date_format="%Y-%m-%d %H:%M:%S")


for a, b in tramos:
    print(f"Descargando de {a} a {b}")
    for anio in range(a.year, b.year + 1):
        ini_a, fin_a = max(a, pd.Timestamp(f"{anio}-01-01")), min(b, pd.Timestamp(f"{anio}-12-31 23:00"))
        bloque = puntos.sel({t: slice(ini_a, fin_a)}).compute()
        df = bloque.to_dataframe()[["t2m", "tp"]].reset_index()
        guardar(df)
        print(f"  {anio}: {len(df)} filas")
print("Hecho")
