"""
web_metricas.py — Guarda mes a mes las métricas de la web para el módulo ESTADÍSTICAS.

Fuentes (todas por la API REST de kmlentes.pe, SOLO LECTURA):
  • Search Console (Site Kit): clics, impresiones y posición media por mes
    (Google guarda 16 meses), más búsquedas y páginas principales.
  • Google Analytics 4 (Site Kit): sesiones, usuarios, vistas, carritos y compras
    por mes (desde 2025), sesiones por canal, ciudades y dispositivos.
  • Google Shopping / listados gratuitos (Google for WooCommerce): clics e
    impresiones por mes y productos con más clics.

Escribe en:
  web_metricas_mensual (mes, fuente, clave, valor)   — una fila por métrica y mes
  web_metricas_top     (clave, datos jsonb)          — rankings (búsquedas, páginas…)

Cron diario 06:40. También se puede lanzar desde el panel (botón "Actualizar").

Uso:
    python recurrente/web_metricas.py            # actualiza todo
    python recurrente/web_metricas.py --prueba   # no guarda, solo muestra
"""
import argparse
import json
import os
import sys
import time
from datetime import date, datetime, timedelta

_AQUI = os.path.dirname(os.path.abspath(__file__))
_RAIZ = os.path.dirname(_AQUI)
if _RAIZ not in sys.path:
    sys.path.insert(0, _RAIZ)

from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402
from recurrente.reporte_seo import SITIO, _get_json, _wp  # noqa: E402

GSC = f"{SITIO}/wp-json/google-site-kit/v1/modules/search-console/data/searchanalytics"
GA4 = f"{SITIO}/wp-json/google-site-kit/v1/modules/analytics-4/data/report"
GLA = f"{SITIO}/wp-json/wc/gla/mc/reports"
INICIO_GA4 = date(2025, 1, 1)
INICIO_SHOPPING = date(2026, 1, 1)


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def crear_tablas():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS web_metricas_mensual (
            mes DATE NOT NULL, fuente TEXT NOT NULL, clave TEXT NOT NULL, valor NUMERIC,
            actualizado TIMESTAMP DEFAULT NOW(), PRIMARY KEY (mes, fuente, clave))"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS web_metricas_top (
            clave TEXT PRIMARY KEY, datos JSONB, actualizado TIMESTAMP DEFAULT NOW())"""))


def _mes(d):
    return date(d.year, d.month, 1)


def _hace_12_meses(hoy):
    """Primer día del mes de hace 11 meses (ventana de 12 meses que incluye el actual)."""
    y, m = hoy.year, hoy.month - 11
    while m <= 0:
        m += 12
        y -= 1
    return date(y, m, 1)


# ------------------------------------------------------------------------------
# Search Console
# ------------------------------------------------------------------------------
def search_console(s, hoy):
    fin = hoy - timedelta(days=3)                       # Search Console va ~3 días atrasado
    ini = date(fin.year - 1, fin.month, 1) - timedelta(days=120)   # pide de más: Google recorta a 16 meses
    code, d = _get_json(s, GSC, params={"startDate": ini.isoformat(), "endDate": fin.isoformat(), "dimensions": "date"})
    if code != 200 or not isinstance(d, list):
        raise RuntimeError(f"Search Console respondió {code}: {str(d)[:200]}")
    meses = {}
    for f in d:
        m = _mes(date.fromisoformat(f["keys"][0]))
        x = meses.setdefault(m, {"clics": 0, "impresiones": 0, "_pos": 0.0, "dias": 0})
        x["clics"] += f.get("clicks", 0)
        x["impresiones"] += f.get("impressions", 0)
        x["_pos"] += f.get("position", 0) * f.get("impressions", 0)
        x["dias"] += 1
    filas = []
    for m, x in meses.items():
        filas += [(m, "gsc", "clics", x["clics"]), (m, "gsc", "impresiones", x["impresiones"]),
                  (m, "gsc", "dias", x["dias"])]
        if x["impresiones"]:
            filas.append((m, "gsc", "posicion", round(x["_pos"] / x["impresiones"], 2)))

    tops = {}
    ini12 = _hace_12_meses(hoy)
    for clave, dim, desde, lim in (("gsc_busquedas_12m", "query", ini12, 50), ("gsc_paginas_12m", "page", ini12, 30),
                                   ("gsc_busquedas_90d", "query", fin - timedelta(days=90), 30),
                                   ("gsc_dispositivos_12m", "device", ini12, 10)):
        _, r = _get_json(s, GSC, params={"startDate": desde.isoformat(), "endDate": fin.isoformat(),
                                         "dimensions": dim, "limit": lim})
        tops[clave] = [{"clave": f["keys"][0], "clics": f.get("clicks", 0), "impresiones": f.get("impressions", 0),
                        "ctr": round(f.get("ctr", 0) * 100, 2), "posicion": round(f.get("position", 0), 1)}
                       for f in (r if isinstance(r, list) else [])]
    tops["gsc_periodo"] = {"hasta": fin.isoformat()}
    return filas, tops


# ------------------------------------------------------------------------------
# Google Analytics 4
# ------------------------------------------------------------------------------
def _ga4(s, metricas, dimensiones, desde, hasta, limite=1000):
    code, d = _get_json(s, GA4, params={"startDate": desde.isoformat(), "endDate": hasta.isoformat(),
                                        "metrics": ",".join(metricas), "dimensions": ",".join(dimensiones),
                                        "limit": limite})
    if code != 200 or not isinstance(d, dict):
        raise RuntimeError(f"Analytics respondió {code}: {str(d)[:200]}")
    out = []
    for r in d.get("rows") or []:
        dims = [x.get("value") for x in r.get("dimensionValues", [])]
        vals = [float(x.get("value") or 0) for x in r.get("metricValues", [])]
        out.append((dims, dict(zip(metricas, vals))))
    return out


def analytics(s, hoy):
    filas = []
    mets = ["sessions", "totalUsers", "newUsers", "screenPageViews", "engagedSessions",
            "addToCarts", "checkouts", "ecommercePurchases", "purchaseRevenue"]
    for dims, v in _ga4(s, mets, ["yearMonth"], INICIO_GA4, hoy):
        m = date(int(dims[0][:4]), int(dims[0][4:]), 1)
        for k, val in v.items():
            filas.append((m, "ga4", k, val))
    for dims, v in _ga4(s, ["sessions"], ["yearMonth", "sessionDefaultChannelGroup"], INICIO_GA4, hoy):
        m = date(int(dims[0][:4]), int(dims[0][4:]), 1)
        filas.append((m, "ga4_canal", dims[1] or "(sin dato)", v["sessions"]))

    ini12 = _hace_12_meses(hoy)
    tops = {}
    # Ciudades solo de Perú: las de EE. UU. (Prineville, Forest City…) son centros de datos / robots
    tops["ga4_ciudades_12m"] = [{"clave": dims[0], "sesiones": int(v["sessions"]), "usuarios": int(v["totalUsers"])}
                                for dims, v in sorted(_ga4(s, ["sessions", "totalUsers"], ["city", "country"], ini12, hoy, 500),
                                                      key=lambda x: -x[1]["sessions"])
                                if dims[1] == "Peru" and dims[0] != "(not set)"][:15]
    for clave, dim, lim in (("ga4_paises_12m", "country", 10), ("ga4_dispositivos_12m", "deviceCategory", 10),
                            ("ga4_paginas_entrada_12m", "landingPage", 25)):
        tops[clave] = [{"clave": dims[0], "sesiones": int(v["sessions"]), "usuarios": int(v["totalUsers"])}
                       for dims, v in sorted(_ga4(s, ["sessions", "totalUsers"], [dim], ini12, hoy, lim),
                                             key=lambda x: -x[1]["sessions"])][:lim]
    return filas, tops


# ------------------------------------------------------------------------------
# Google Shopping (listados gratuitos) — Google for WooCommerce
# ------------------------------------------------------------------------------
def shopping(s, hoy):
    filas = []
    m = INICIO_SHOPPING
    while m <= hoy:
        sig = date(m.year + (m.month == 12), m.month % 12 + 1, 1)
        fin = min(sig - timedelta(days=1), hoy - timedelta(days=1))
        if fin >= m:
            code, d = _get_json(s, f"{GLA}/programs", params={"after": m.isoformat(), "before": fin.isoformat(),
                                                             "fields": "clicks,impressions"})
            if code == 200 and isinstance(d, dict):
                tot = d.get("totals") or {}
                filas += [(m, "shopping", "clics", tot.get("clicks", 0)),
                          (m, "shopping", "impresiones", tot.get("impressions", 0))]
            else:
                log(f"  Shopping {m:%Y-%m}: HTTP {code}")
        m = sig
    _, top = _get_json(s, f"{GLA}/products", params={
        "after": _hace_12_meses(hoy).isoformat(), "before": (hoy - timedelta(days=1)).isoformat(),
        "fields": "clicks,impressions", "orderby": "clicks", "order": "desc", "per_page": 25})
    tops = {"shopping_productos_12m": [{"clave": p.get("name"), **(p.get("subtotals") or {})}
                                       for p in (top or {}).get("products") or []]}
    return filas, tops


# ------------------------------------------------------------------------------
def guardar(filas, tops):
    with engine.begin() as c:
        for m, fuente, clave, valor in filas:
            c.execute(text("""INSERT INTO web_metricas_mensual (mes, fuente, clave, valor, actualizado)
                              VALUES (:m, :f, :k, :v, NOW())
                              ON CONFLICT (mes, fuente, clave) DO UPDATE SET valor = EXCLUDED.valor, actualizado = NOW()"""),
                      {"m": m, "f": fuente, "k": clave, "v": valor})
        for clave, datos in tops.items():
            c.execute(text("""INSERT INTO web_metricas_top (clave, datos, actualizado) VALUES (:k, CAST(:d AS JSONB), NOW())
                              ON CONFLICT (clave) DO UPDATE SET datos = EXCLUDED.datos, actualizado = NOW()"""),
                      {"k": clave, "d": json.dumps(datos, ensure_ascii=False)})


def actualizar(prueba=False):
    """Descarga todo y lo guarda. Devuelve un resumen {fuente: 'ok' | 'error: …'}."""
    crear_tablas()
    s = _wp()
    hoy = date.today()
    resumen = {}
    for nombre, fn in (("Search Console", search_console), ("Analytics", analytics), ("Shopping", shopping)):
        t0 = time.time()
        try:
            filas, tops = fn(s, hoy)
            if prueba:
                log(f"{nombre}: {len(filas)} filas, tops {list(tops)}")
                for f in sorted(filas)[-8:]:
                    log(f"   {f}")
            else:
                guardar(filas, tops)
            resumen[nombre] = f"ok ({len(filas)} datos, {time.time() - t0:.0f} s)"
        except Exception as e:
            resumen[nombre] = f"error: {str(e)[:160]}"
        log(f"{nombre}: {resumen[nombre]}")
    return resumen


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--prueba", action="store_true")
    a = ap.parse_args()
    r = actualizar(prueba=a.prueba)
    sys.exit(0 if all(v.startswith("ok") for v in r.values()) else 1)
