"""
🗂️ Plantillas de temporada: guardan juntas todas las piezas que cambian en un evento (Navidad, San Valentín…).

Cada plantilla (tabla plantillas_temporada, columna datos en JSON) tiene:
  promo   → precios, textos, barra, tema y banner de la web (ajustes.promo_lentes, ver promos.py)
  videos  → plantillas de video, música y texto de los estados (ajustes.videos_auto)
  pagina  → título, extracto y contenido de kmlentes.pe/promociones/ con marcadores:
            {base} {packs} {hasta} {nombre} se llenan con los datos de la promo al aplicarla
  notas   → lo que hay que revisar a mano antes de usarla

La plantilla «estandar» es la de todo el año: sin descuento ni adornos. ajustes.temporada_estado dice cuál está activa y
cuál está programada. revisar() corre cada día a las 05:35 (recurrente/videos_diarios.py): empieza el evento programado
y, cuando la promo del evento venció, vuelve a la Estándar.

Uso:  .venv/bin/python temporadas.py estado | revisar
"""
import json
import os
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

import requests
from sqlalchemy import text

import promos
from database import engine

ESTANDAR = "estandar"
CLAVE_ESTADO = "temporada_estado"
PAGINA_PROMOS = 6000
CAMPOS_VIDEOS = ("plantillas", "musica_estilo", "texto_estado")
# No son de temporada: al cambiar de plantilla se conservan los que haya en ese momento.
PROMO_FIJOS = ("registro_sanitario",)
MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre",
         "noviembre", "diciembre"]


def hoy_lima():
    return datetime.now(ZoneInfo("America/Lima")).date()


def _tabla(c):
    c.execute(text("""CREATE TABLE IF NOT EXISTS plantillas_temporada (
        clave TEXT PRIMARY KEY, nombre TEXT NOT NULL, datos TEXT NOT NULL, actualizado TIMESTAMP DEFAULT NOW())"""))


def _leer_ajuste(clave):
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {"k": clave}).scalar()
    return json.loads(v) if v else {}


def _guardar_ajuste(clave, datos):
    with engine.begin() as c:
        c.execute(text("""INSERT INTO ajustes (clave, valor) VALUES (:k, :v)
                          ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor"""),
                  {"k": clave, "v": json.dumps(datos, ensure_ascii=False)})


def estado():
    """{'activa': clave, 'programada': {'clave', 'desde', 'hasta'} | None, 'pagina_pendiente': bool}"""
    return {"activa": ESTANDAR, "programada": None, "pagina_pendiente": False, **_leer_ajuste(CLAVE_ESTADO)}


def listar():
    with engine.begin() as c:
        _tabla(c)
        filas = c.execute(text("""SELECT clave, nombre, datos, actualizado FROM plantillas_temporada
                                  ORDER BY (clave = :e) DESC, nombre"""), {"e": ESTANDAR}).mappings().all()
    return [dict(f, datos=json.loads(f["datos"])) for f in filas]


def leer(clave):
    p = next((x for x in listar() if x["clave"] == clave), None)
    if not p:
        raise ValueError(f"No existe la plantilla «{clave}»")
    return p


def guardar(clave, nombre, datos):
    with engine.begin() as c:
        _tabla(c)
        c.execute(text("""INSERT INTO plantillas_temporada (clave, nombre, datos) VALUES (:c, :n, :d)
                          ON CONFLICT (clave) DO UPDATE SET nombre = EXCLUDED.nombre, datos = EXCLUDED.datos,
                          actualizado = NOW()"""), {"c": clave, "n": nombre, "d": json.dumps(datos, ensure_ascii=False)})


def borrar(clave):
    e = estado()
    if clave == ESTANDAR or clave == e["activa"] or clave == (e["programada"] or {}).get("clave"):
        raise ValueError("No se puede borrar la Estándar ni una plantilla activa o programada.")
    with engine.begin() as c:
        c.execute(text("DELETE FROM plantillas_temporada WHERE clave = :c"), {"c": clave})


def _vivo():
    """Promo y videos tal como están configurados ahora en el panel."""
    v = _leer_ajuste("videos_auto")
    return {"promo": promos.leer_promo(), "videos": {k: v[k] for k in CAMPOS_VIDEOS if k in v}}


def actualizar_desde_vivo(clave):
    """Guarda en la plantilla la promo y los videos que están puestos ahora (la página y las notas no cambian)."""
    p = leer(clave)
    guardar(clave, p["nombre"], {**p["datos"], **_vivo()})


def crear_desde_vivo(nombre):
    """Plantilla nueva con lo que está puesto ahora; la página se copia de la plantilla activa."""
    import re
    import unicodedata
    base = unicodedata.normalize("NFKD", nombre).encode("ascii", "ignore").decode().lower()
    clave = re.sub(r"[^a-z0-9]+", "-", base).strip("-")
    if not clave or any(p["clave"] == clave for p in listar()):
        raise ValueError("Escribe un nombre que no exista ya.")
    guardar(clave, nombre.strip(), {**leer(estado()["activa"])["datos"], **_vivo(), "notas": ""})
    return clave


def fechas_sugeridas(p, hoy=None):
    """Las mismas fechas de la plantilla, en su próxima vez (la Navidad 2026 → 2027)."""
    hoy = hoy or hoy_lima()
    pr = p["datos"]["promo"]
    if not (pr.get("desde") and pr.get("hasta")):
        return hoy, hoy
    n = 0
    while date.fromisoformat(promos.mover_anios(pr, n)["hasta"]) < hoy:
        n += 1
    m = promos.mover_anios(pr, n)
    return date.fromisoformat(m["desde"]), date.fromisoformat(m["hasta"])


# ------------------------------------------------------------------------------ aplicar
def _rellenar(t, pr):
    h = date.fromisoformat(pr["hasta"]) if pr.get("hasta") else None
    for k, v in {"{base}": promos.soles(pr["precio_base"]),
                 "{packs}": " · ".join(f"{x['n']} pares {promos.soles(x['precio'])}" for x in promos.packs_ordenados(pr)),
                 "{hasta}": f"{h.day} de {MESES[h.month - 1]}" if h else "",
                 "{nombre}": pr.get("nombre", "")}.items():
        t = t.replace(k, v)
    return t


def publicar_pagina(datos, pr):
    """Escribe kmlentes.pe/promociones/. Devuelve (ok, detalle)."""
    pg = datos.get("pagina")
    if not pg:
        return True, "sin página"
    try:
        r = requests.post(f"{os.getenv('WOO_URL', 'https://kmlentes.pe').rstrip('/')}/wp-json/wp/v2/pages/{PAGINA_PROMOS}",
                          json={"title": _rellenar(pg["titulo"], pr), "excerpt": _rellenar(pg["extracto"], pr),
                                "content": _rellenar(pg["contenido"], pr)},
                          auth=(os.getenv("WP_USER"), os.getenv("WP_APP_PASSWORD")), timeout=60)
        return r.status_code == 200, "" if r.status_code == 200 else f"HTTP {r.status_code}: {r.text[:200]}"
    except Exception as e:
        return False, str(e)


def _publicar(e, datos, pr):
    # la página va primero: publicar la promo purga la caché de todo el sitio
    ok1, d1 = publicar_pagina(datos, pr)
    ok2, d2 = promos.publicar_en_web(pr)
    e["pagina_pendiente"] = not (ok1 and ok2)
    _guardar_ajuste(CLAVE_ESTADO, e)
    return ok1 and ok2, "; ".join(str(d) for ok, d in ((ok1, d1), (ok2, d2)) if not ok)


def aplicar(clave, desde=None, hasta=None):
    """Pone la plantilla en el panel y en la web ahora mismo. Devuelve (web_ok, detalle).
    Antes guarda en la plantilla saliente los cambios que se le hicieron mientras estuvo activa."""
    p = leer(clave)
    e = estado()
    if e["activa"] != clave:
        actualizar_desde_vivo(e["activa"])
    pr = {**promos.DEFECTO, **p["datos"]["promo"]}
    if clave != ESTANDAR:
        if not (desde and hasta):
            raise ValueError("Un evento necesita fecha de inicio y de fin.")
        if pr.get("desde"):
            pr = promos.mover_anios(pr, desde.year - int(pr["desde"][:4]))
        pr.update({"activo": True, "desde": desde.isoformat(), "hasta": hasta.isoformat()})
    actual = promos.leer_promo()
    pr.update({k: actual[k] for k in PROMO_FIJOS if k in actual})
    promos.guardar_promo(pr)
    promos.registrar_historial(pr, f"Plantilla {p['nombre']}")
    _guardar_ajuste("videos_auto", {**_leer_ajuste("videos_auto"), **p["datos"]["videos"]})
    e["activa"] = clave
    if (e["programada"] or {}).get("clave") == clave:
        e["programada"] = None
    return _publicar(e, p["datos"], pr)


def programar(clave, desde, hasta):
    """Si ya toca, la aplica; si no, queda programada para su fecha de inicio. Devuelve (web_ok, detalle)."""
    if clave == ESTANDAR or hasta < desde or hasta < hoy_lima():
        raise ValueError("Revisa las fechas: «Hasta» debe ser posterior a «Desde» y no haber pasado.")
    if desde <= hoy_lima():
        return aplicar(clave, desde, hasta)
    leer(clave)
    _guardar_ajuste(CLAVE_ESTADO, {**estado(), "programada": {"clave": clave, "desde": desde.isoformat(),
                                                              "hasta": hasta.isoformat()}})
    return True, "programada"


def cancelar_programada():
    _guardar_ajuste(CLAVE_ESTADO, {**estado(), "programada": None})


def que_toca(e, promo, hoy):
    """Qué debe hacer revisar(): ('evento', programada) | ('estandar', None) | ('reintentar', None) | (None, None)"""
    prog = e["programada"]
    if prog and prog["desde"] <= hoy.isoformat() <= prog["hasta"]:
        return "evento", prog
    if e["activa"] != ESTANDAR and promo.get("hasta") and promo["hasta"] < hoy.isoformat():
        return "estandar", None
    if e["pagina_pendiente"]:
        return "reintentar", None
    return None, None


def revisar(hoy=None):
    """Cambio automático de cada día. Devuelve líneas para el log; lanza error si la web no respondió bien."""
    e = estado()
    if not any(p["clave"] == ESTANDAR for p in listar()):
        return []
    accion, prog = que_toca(e, promos.leer_promo(), hoy or hoy_lima())
    if accion == "evento":
        ok, det = aplicar(prog["clave"], date.fromisoformat(prog["desde"]), date.fromisoformat(prog["hasta"]))
        msg = f"empieza la plantilla «{prog['clave']}» hasta el {prog['hasta']}"
    elif accion == "estandar":
        ok, det = aplicar(ESTANDAR)
        msg = f"terminó «{e['activa']}»: vuelve la plantilla Estándar"
    elif accion == "reintentar":
        ok, det = _publicar(e, leer(e["activa"])["datos"], promos.leer_promo())
        msg = "se reintentó la publicación en la web"
    else:
        return []
    if not ok:
        raise RuntimeError(f"{msg}, pero la web no respondió bien (se reintenta mañana): {det}")
    return [msg]


if __name__ == "__main__":
    if sys.argv[1:] == ["revisar"]:
        print("\n".join(revisar()) or "nada que cambiar")
    else:
        print(json.dumps(estado(), ensure_ascii=False))
        for x in listar():
            print(f"{x['clave']:12} {x['nombre']:12} {x['actualizado']:%d/%m/%Y %H:%M}")
