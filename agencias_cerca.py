"""
agencias_cerca.py — Alternativas de agencia Shalom cuando el cliente nombra una que no está en la lista (pedido del usuario,
29-dic-2026: Zaida pidió «Shalom de las joyas», que no existe con ese nombre). Lo usan envio_datos.py y pedido_auto.py.

    python agencias_cerca.py "las joyas" ["CUSCO / CUSCO / SAN SEBASTIAN / CUSCO CO VIA EVITAMIENTO"]     # prueba
"""
import difflib
import math
import re
import sys
import unicodedata
from urllib.parse import unquote, urljoin, urlparse

import requests
from sqlalchemy import text

MAXIMO = 3
KM_MAX = 40                 # más lejos ya no es «cercana»
VACIAS = {"shalom", "agencia", "agencias", "destino", "sede", "de", "del", "la", "las", "los", "el", "en", "por", "favor", "al", "a", "y"}


def norm(t):
    t = unicodedata.normalize("NFKD", str(t or "")).encode("ascii", "ignore").decode().lower()
    return " ".join(re.findall(r"[a-z0-9]+", t))


def limpio(t):
    return " ".join(str(t or "").split())


def coord(a):
    try:
        la, lo = float(a["latitud"]), float(a["longitud"])
    except (TypeError, ValueError):
        return None
    return (la, lo) if en_peru(la, lo) else None


def en_peru(la, lo):
    return -18.6 <= la <= 0.2 and -81.6 <= lo <= -68.4


def km(p, q):
    a, b, c, d = map(math.radians, (*p, *q))
    return 12742 * math.asin(math.sqrt(math.sin((c - a) / 2) ** 2 + math.cos(a) * math.cos(c) * math.sin((d - b) / 2) ** 2))


def misma_zona(a, b):
    p, q = coord(a), coord(b)
    return km(p, q) <= KM_MAX if p and q else (a["departamento"], a["provincia"]) == (b["departamento"], b["provincia"])


def todas(c):
    return [dict(r) for r in c.execute(text("SELECT * FROM shalom_agencias WHERE activo AND es_destino")).mappings()]


def _region(ags, texto):
    """Agencias del distrito (o provincia, o departamento) que el cliente nombra en su texto. [] si no nombra ninguno."""
    t = f" {norm(texto)} "
    for campo in ("distrito", "provincia", "departamento"):
        r = [a for a in ags if len(norm(a[campo])) > 2 and f" {norm(a[campo])} " in t
             and not (campo == "distrito" and norm(a["distrito"]) == norm(a["provincia"]))]     # «Cusco» es la ciudad, no solo el distrito
        if r:
            return r
    return []


def alternativas(c, texto, previa=None):
    """Hasta 3 agencias para proponer, sin la que ya se había mencionado (previa = su nombre completo).
    Si no hay cómo saber la zona, []: entonces solo se le pide una ubicación."""
    ags = todas(c)
    ant = next((a for a in ags if a["nombre"] == previa), None)
    pal = [w for w in norm(texto).split() if w not in VACIAS and len(w) > 2]
    todo = lambda a: norm(" ".join(str(a[k] or "") for k in ("lugar", "distrito", "provincia", "departamento", "direccion")))
    grupo = [a for a in ags if pal and all(w in todo(a) for w in pal)]       # coincide con varias
    if ant and any(a["provincia"] == ant["provincia"] and a["departamento"] == ant["departamento"] for a in grupo):
        grupo = [a for a in grupo if a["provincia"] == ant["provincia"] and a["departamento"] == ant["departamento"]]
    elif not grupo:
        grupo = _region(ags, texto)
    ref = coord(ant) if ant else None
    if ref and grupo and not any(coord(a) and km(ref, coord(a)) <= KM_MAX for a in grupo):
        ref = None                              # cambió de ciudad: la anterior ya no sirve de referencia
    if not grupo and ref:
        grupo = [a for a in ags if coord(a) and km(ref, coord(a)) <= KM_MAX]
    grupo = [a for a in grupo if a["nombre"] != previa]
    if not ref and len(grupo) > 5:
        return []                               # una ciudad entera sin más pistas: mejor preguntar por dónde está
    clave = " ".join(pal)
    parecida = lambda a: difflib.SequenceMatcher(None, clave, norm(a["lugar"])).ratio() >= 0.75
    grupo.sort(key=lambda a: (not parecida(a), km(ref, coord(a)) if ref and coord(a) else 9999, a["lugar"]))
    return grupo[:MAXIMO]


def cerca_de(c, punto):
    """[(agencia, km)] más cercanas a la ubicación que mandó el cliente."""
    r = sorted(((a, km(punto, coord(a))) for a in todas(c) if coord(a)), key=lambda x: x[1])
    return [x for x in r if x[1] <= KM_MAX][:MAXIMO]


def linea(i, a, dist=None):
    return (f"{i}. *{limpio(a['lugar']).title()}* ({limpio(a['distrito']).title()})"
            + (f" — a {dist:.1f} km" if dist is not None else "") + f"\n{limpio(a['direccion']).title()}")


# ------------------------------------------------------------------ ubicación que manda el cliente
_HOSTS = re.compile(r"(?:^|\.)(?:google\.com|google\.com\.pe|goo\.gl)$")


def _de_url(u):
    u = unquote(u)
    for pat in (r"!3d(-?\d+\.\d+)!4d(-?\d+\.\d+)", r"[?&](?:q|query|ll|destination|daddr)=(?:loc:)?\s*(-?\d+\.\d+),[\s+]*(-?\d+\.\d+)",
                r"/(?:search|place|dir)/(-?\d+\.\d+),[\s+]*(-?\d+\.\d+)", r"@(-?\d+\.\d+),(-?\d+\.\d+)"):
        m = re.search(pat, u)
        if m and en_peru(float(m.group(1)), float(m.group(2))):
            return float(m.group(1)), float(m.group(2))
    return None


def ubicacion(texto):
    """(lat, lng) de un enlace de Google Maps o de una ubicación compartida; None si no se puede. Solo se abren enlaces de Google."""
    for u in re.findall(r"https?://\S+", texto or ""):
        for _ in range(5):
            host = (urlparse(u).hostname or "").lower()
            if not _HOSTS.search(host):
                break
            p = _de_url(u)
            if p:
                return p
            try:
                r = requests.get(u, allow_redirects=False, timeout=10, headers={"User-Agent": "Mozilla/5.0"}, stream=True)
                sig = r.headers.get("Location")
                r.close()
            except requests.RequestException:
                break
            if not sig:
                break
            u = urljoin(u, sig)
    m = re.search(r"(-?\d{1,2}\.\d{4,}),\s*(-?\d{2}\.\d{4,})", texto or "")
    return (float(m.group(1)), float(m.group(2))) if m and en_peru(float(m.group(1)), float(m.group(2))) else None


if __name__ == "__main__":
    from database import engine
    with engine.connect() as con:
        for n, x in enumerate(alternativas(con, sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None), 1):
            print(linea(n, x))
