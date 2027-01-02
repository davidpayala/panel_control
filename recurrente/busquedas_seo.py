"""
busquedas_seo.py — Búsquedas de Google sobre lentes → qué página de kmlentes.pe debe atraer cada una.

Pedido del usuario (14-dic-2026): en la revisión semanal, mirar las búsquedas relacionadas con lentes
y qué página puede adaptarse para atraerlas; si no hay página o no está claro cuál, preguntarle.

Cómo funciona:
  • Tabla seo_busquedas_mapa: un tema por fila con su patrón (regex sobre la búsqueda), la página
    destino, el término que la página debe usar y el estado:
      confirmado → el usuario dijo que esa es la página (Claude puede adaptarla).
      propuesto  → Claude cree que es esa página; se le pregunta al usuario para confirmar.
      preguntar  → no hay página clara: se le pregunta al usuario cuál usar o si se crea una.
  • Cada semana: búsquedas de Search Console (28 días, búsqueda+página) vía Site Kit, agrupadas por
    tema. Para cada tema: impresiones, clics, posición, qué páginas muestra Google y si la página
    destino ya usa el término en título, H1 o descripción.
  • Las búsquedas de lentes con impresiones que no encajan en ningún tema se listan para preguntar.
  • Las búsquedas de un modelo concreto ("breeze hazel freshlady") van solas a la ficha: no se mapean.

Uso:  python recurrente/busquedas_seo.py           → imprime el análisis
      python recurrente/busquedas_seo.py --mapa    → muestra la tabla de temas
"""
import json
import os
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from datetime import date, timedelta

_RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _RAIZ not in sys.path:
    sys.path.insert(0, _RAIZ)

import requests  # noqa: E402
from dotenv import load_dotenv  # noqa: E402
from sqlalchemy import text  # noqa: E402

load_dotenv(os.path.join(_RAIZ, ".env"))
from database import engine  # noqa: E402

SITIO = "https://kmlentes.pe"
# Identificador propio: la CDN de Hostinger responde 403 a los scripts que dicen ser Chrome desde un VPS (26-dic-2026)
UA = "KMLentes-Auditoria/1.0 (+https://kmlentes.pe)"
MIN_IMPRESIONES = 15          # avisos generales (p. ej. URLs ?add-to-cart=) desde aquí (28 días)
MIN_TEMA = 1                  # los temas se siguen siempre, aunque tengan pocas impresiones (pedido 14-dic)
MIN_SUELTA = 3                # búsquedas de lentes sin tema: se listan desde 3 impresiones en 28 días
PALABRAS_LENTES = r"lente|lentilla|pupilente|contact|circle|esclera|sclera|estuche|freshlady|fresh lady|meetone"
# Búsquedas que no son del negocio (lentes de medida para anteojos, etc.) o demasiado cortas: se ignoran.
IGNORAR = r"oftalm|lunas|anteojo|gafas|lentes de sol|^lentes? de$|^lentes$"
# Palabras genéricas: si al quitarlas queda otra palabra y Google ya muestra una ficha, es un modelo concreto.
GENERICAS = (r"lentes?|lentillas?|pupilentes?|de|contacto|color(es)?|para|los|las|el|la|en|y|con|sin|medida|"
             r"natural(es)?|peru|lima|precio|comprar|mujer|hombre|ojos|marron|miel|gris|grises|verdes?|azul(es)?|"
             r"negros?|blancos?|rojos?|rosados?|morados?|violeta|amarillos?|naranja|celestes?")
# Búsqueda de un modelo concreto (marca + nombre de modelo, o código): va sola a la ficha de producto.
MARCAS = r"fresh ?lady|meetone|fancylook|magister|freshgo|medidevice|uyaai|eyeshare|visua?l?show|urbanlayer"

# tema, patrón, url, término que la página debe usar, estado, nota  (orden = prioridad)
MAPA_INICIAL = [
    ("pupilentes grandes", r"(pupilente|lente|lentilla).*(grande|agrand)|grande.*(pupilente|lente)|circle|ojos grandes|big eyes",
     "/circle-lens/", "pupilentes grandes", "confirmado", "El usuario lo confirmó el 14-dic-2026."),
    ("escleras", r"esclera|sclera", "/lentes-fantasia/escleras/", "lentes esclera", "confirmado", ""),
    ("lentes crazy", r"crazy", "/lentes-fantasia/lentes-crazy/", "lentes crazy", "confirmado", ""),
    ("fantasía y cosplay", r"fantas|cosplay|anime|sharingan|halloween|demon|kimetsu|naruto|vampir|zombie|ojos de gato",
     "/lentes-fantasia/", "lentes de contacto de fantasía", "confirmado", ""),
    ("estuches y accesorios", r"estuche|accesorio|solucion|solución|aplicador|pinza",
     "/accesorios/", "estuches para lentes de contacto", "confirmado", ""),
    ("con medida / miopía", r"medida|miop|graduad|receta",
     "/lentes-para-miopia/", "lentes de contacto con medida", "confirmado",
     "Confirmado por el usuario (14-dic-2026); el artículo del blog enlaza a esta página."),
    ("precios", r"precio|cuanto|cuánto|cuesta|barato|económic",
     "/cuanto-cuestan-los-lentes-de-contacto-en-peru/", "cuánto cuestan los lentes de contacto", "confirmado",
     "Artículo creado el 14-dic-2026 a pedido del usuario."),
    ("pupilentes (genérico)", r"pupi ?lente", "/", "pupilentes", "confirmado",
     "El usuario eligió la portada (14-dic-2026)."),
    ("miel", r"\bmiel\b|\bhoney\b", "/lentes-naturales/lentes-de-contacto-de-color-miel/", "lentes de contacto color miel", "confirmado", ""),
    ("verdes", r"verde|\bgreen\b", "/lentes-naturales/lentes-de-contacto-verdes/", "lentes de contacto verdes", "confirmado", ""),
    ("azules", r"azul|celeste", "/lentes-naturales/lentes-de-contacto-azules/", "lentes de contacto azules", "confirmado", ""),
    ("grises", r"\bgris", "/gris/", "lentes de contacto grises", "confirmado", ""),
    ("marrón", r"marr[oó]n|chocolate|caf[eé]\b|\bbrown\b", "/marron-chocolate/", "lentes de contacto marrón", "confirmado", ""),
    ("rosado y morado", r"rosad|morad|violeta|lila", "/lentes-fantasia/", "lentes de contacto rosados", "confirmado", ""),
    ("rojos", r"\broj[oa]s?\b", "/lentes-fantasia/", "lentes de contacto rojos", "confirmado",
     "El usuario eligió Fantasía (14-dic-2026)."),
    ("marca FreshLady", r"fresh ?lady", "/lentes-de-contacto-freshlady/", "lentes de contacto FreshLady", "confirmado",
     "Confirmado (14-dic-2026): /marca/freshlady/ cede (canonical a esta página, km_seo_marcas.php)."),
    ("marca Meetone", r"meetone", "/lentes-de-contacto-meetone/", "lentes de contacto Meetone", "confirmado",
     "Confirmado (14-dic-2026): /marca/meetone/ cede (canonical a esta página, km_seo_marcas.php)."),
    ("naturales", r"natural", "/lentes-naturales/", "lentes de contacto naturales", "confirmado", ""),
    ("KM Lentes (la tienda)", r"\bkm\b", "/", "KM Lentes", "confirmado", "Búsqueda de la marca de la tienda."),
    ("lentes de contacto (genérico)", r"^(los )?lentes?( de)? contacto( de color| de colores| colores)?$|^colores (en|de) lentes( de contacto)?$|^lentillas?$|^lentes$",
     "/", "lentes de contacto", "confirmado", ""),
    ("Perú / Lima / comprar", r"per[uú]|lima|comprar|tienda|venta|donde|dónde|delivery",
     "/", "lentes de contacto en Perú", "confirmado", ""),
]


def _norm(s):
    s = unicodedata.normalize("NFKD", (s or "").lower())
    return "".join(c for c in s if not unicodedata.combining(c))


def _tabla(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS seo_busquedas_mapa (
        orden INTEGER, tema TEXT PRIMARY KEY, patron TEXT, url TEXT, termino TEXT,
        estado TEXT, nota TEXT, actualizado TIMESTAMP DEFAULT NOW())"""))
    # Temas de MAPA_INICIAL que aún no están en la tabla (los existentes no se pisan: pueden estar confirmados)
    for i, (t, p, u, term, e, n) in enumerate(MAPA_INICIAL):
        conn.execute(text("INSERT INTO seo_busquedas_mapa (orden, tema, patron, url, termino, estado, nota) "
                          "VALUES (:o,:t,:p,:u,:term,:e,:n) ON CONFLICT (tema) DO UPDATE SET orden=EXCLUDED.orden"),
                     {"o": i * 10, "t": t, "p": p, "u": u, "term": term, "e": e, "n": n})


def mapa():
    with engine.begin() as c:
        _tabla(c)
        return [dict(r._mapping) for r in c.execute(text("SELECT * FROM seo_busquedas_mapa ORDER BY orden"))]


def fijar(tema, url=None, estado=None, termino=None, nota=None):
    """Actualiza un tema (p. ej. cuando el usuario confirma la página)."""
    campos = {k: v for k, v in (("url", url), ("estado", estado), ("termino", termino), ("nota", nota)) if v is not None}
    with engine.begin() as c:
        _tabla(c)
        sets = ", ".join(f"{k}=:{k}" for k in campos) + ", actualizado=NOW()"
        c.execute(text(f"UPDATE seo_busquedas_mapa SET {sets} WHERE tema=:tema"), {**campos, "tema": tema})


def busquedas_gsc(dias=28):
    s = requests.Session()
    s.auth = (os.getenv("WP_USER", ""), os.getenv("WP_APP_PASSWORD", ""))
    fin = date.today() - timedelta(days=3)
    ini = fin - timedelta(days=dias - 1)
    r = s.get(f"{SITIO}/wp-json/google-site-kit/v1/modules/search-console/data/searchanalytics",
              params={"startDate": ini.isoformat(), "endDate": fin.isoformat(), "dimensions": "query,page",
                      "limit": 5000}, timeout=120)
    if not r.ok:
        raise RuntimeError(f"Search Console vía Site Kit: HTTP {r.status_code} {r.text[:150]}")
    return r.json(), f"{ini} a {fin}"


def _es_modelo(q):
    """Marca + algo más que no sea genérico → búsqueda de un modelo concreto (va a la ficha)."""
    qn = _norm(q)
    if not re.search(MARCAS, qn):
        return bool(re.search(r"\b(nl|fl|kl|sl|el)-?\w*\d{2,}", qn))
    resto = re.sub(MARCAS + r"|lentes?|de|contacto|lentillas?|pupilentes?|peru|lima|precio|son|buenos?|"
                   r"originales?|marca|tienda|color(es)?", " ", qn)
    return len(resto.split()) >= 1


VACIAS = {"de", "del", "la", "el", "en", "para", "los", "las", "y", "con", "color"}


def _contiene(texto, termino):
    """Todas las palabras importantes del término están en el texto (sin tildes ni mayúsculas)."""
    palabras = set(re.findall(r"\w+", texto))
    return all(w in palabras or w.rstrip("s") in palabras or w + "s" in palabras or w + "es" in palabras
               for w in re.findall(r"\w+", termino) if w not in VACIAS)


def _ruta(url):
    """URL de la tabla → ruta como la da Search Console: sin dominio ni #sección (el usuario las escribe completas)."""
    return (url or "").replace(SITIO, "").split("#")[0] or ("/" if url else "")


def _revisar_pagina(url, termino):
    url = _ruta(url)
    try:
        h = requests.get(SITIO + url, headers={"User-Agent": UA}, timeout=60).text
    except Exception:
        return None
    t = _norm((re.search(r"<title>(.*?)</title>", h, re.S) or [0, ""])[1])
    d = _norm((re.search(r'<meta name="description" content="([^"]*)', h) or [0, ""])[1])
    h1 = _norm(" ".join(re.findall(r"<h1[^>]*>(.*?)</h1>", h, re.S)))
    cuerpo = _norm(re.sub(r"<[^>]+>", " ", re.sub(r"<(script|style)[^>]*>.*?</\1>", "", h, flags=re.S)))
    term = _norm(termino)
    return {"en_titulo": _contiene(t, term), "en_h1": _contiene(h1, term), "en_descripcion": _contiene(d, term),
            "veces_en_texto": cuerpo.count(term)}


def analizar(min_tema=MIN_TEMA, min_suelta=MIN_SUELTA):
    filas, periodo = busquedas_gsc()
    temas = mapa()
    por_tema = defaultdict(lambda: {"imp": 0, "clics": 0, "pos_x_imp": 0.0, "paginas": Counter(), "busquedas": Counter()})
    sueltas = defaultdict(lambda: {"imp": 0, "clics": 0, "paginas": Counter()})
    consultas = Counter()   # todas las búsquedas de lentes (para detectar las nuevas la próxima semana)
    for f in filas:
        q, pag = f["keys"][0], f["keys"][1].replace(SITIO, "") or "/"
        qn = _norm(q)
        if not re.search(PALABRAS_LENTES, qn) or re.search(IGNORAR, qn) or _es_modelo(q):
            continue
        consultas[qn] += f["impressions"]
        tema = next((t for t in temas if re.search(t["patron"], qn)), None)
        if tema:
            d = por_tema[tema["tema"]]
            d["imp"] += f["impressions"]
            d["clics"] += f["clicks"]
            d["pos_x_imp"] += f["position"] * f["impressions"]
            d["paginas"][pag.split("?")[0]] += f["impressions"]
            d["busquedas"][q] += f["impressions"]
        else:
            s = sueltas[q]
            s["imp"] += f["impressions"]
            s["clics"] += f["clicks"]
            s["paginas"][pag.split("?")[0]] += f["impressions"]
    resultado = []
    for t in temas:
        d = por_tema.get(t["tema"])
        if not d or d["imp"] < min_tema:
            continue
        total = sum(d["paginas"].values()) or 1
        fila = {
            "tema": t["tema"], "estado": t["estado"], "url": t["url"], "termino": t["termino"], "nota": t["nota"],
            "impresiones": d["imp"], "clics": d["clics"], "posicion": round(d["pos_x_imp"] / max(d["imp"], 1), 1),
            "busquedas": d["busquedas"].most_common(5),
            "paginas_google": [(p, round(n * 100 / total)) for p, n in d["paginas"].most_common(3)],
        }
        if t["url"]:
            fila["destino_pct"] = round(d["paginas"].get(_ruta(t["url"]), 0) * 100 / total)
            fila["pagina"] = _revisar_pagina(t["url"], t["termino"])
        resultado.append(fila)
    def _modelo_por_ficha(q, s):
        pag = s["paginas"].most_common(1)[0][0]
        resto = re.sub(r"\b(" + GENERICAS + r")\b", " ", _norm(q)).split()
        return pag.startswith("/product/") and len(resto) >= 1
    sin_tema = sorted(((q, s["imp"], s["clics"], s["paginas"].most_common(1)[0][0]) for q, s in sueltas.items()
                       if s["imp"] >= min_suelta and not _modelo_por_ficha(q, s)), key=lambda x: -x[1])
    carrito = [f for f in filas if "add-to-cart=" in f["keys"][1]]
    return {"periodo": periodo, "temas": resultado, "sin_tema": sin_tema[:30], "consultas": dict(consultas),
            "urls_add_to_cart": {"filas": len(carrito), "impresiones": sum(f["impressions"] for f in carrito),
                                 "urls": len({f["keys"][1] for f in carrito})}}


def seguimiento(actual, anterior):
    """Compara cada tema con la semana anterior: ¿llega más a su página destino? ¿mejora la posición?
    También marca las búsquedas nuevas (no aparecían la semana pasada). Modifica `actual` y lo devuelve."""
    prev = {t["tema"]: t for t in (anterior or {}).get("temas", [])}
    for t in actual.get("temas", []):
        p = prev.get(t["tema"])
        if not p:
            t["cambio"] = "nuevo"
            continue
        t["antes"] = {k: p.get(k) for k in ("impresiones", "clics", "posicion", "destino_pct")}
        d_ant, d_act = p.get("destino_pct"), t.get("destino_pct")
        pos_ant, pos_act = p.get("posicion") or 0, t.get("posicion") or 0
        if d_act is not None and d_ant is not None and d_act >= d_ant + 10 or (pos_ant and pos_act <= pos_ant - 1.5):
            t["cambio"] = "mejora"
        elif d_act is not None and d_ant is not None and d_act <= d_ant - 10 or (pos_ant and pos_act >= pos_ant + 3):
            t["cambio"] = "empeora"
        else:
            t["cambio"] = "igual"
    previas = set((anterior or {}).get("consultas", {}) or {})
    if previas:
        actual["nuevas"] = sorted(((q, n) for q, n in actual.get("consultas", {}).items()
                                   if q not in previas and n >= 2), key=lambda x: -x[1])[:30]
        nuevas = {q for q, _ in actual["nuevas"]}
        actual["sin_tema"] = [list(x) + [_norm(x[0]) in nuevas] for x in actual.get("sin_tema", [])]
    return actual


def acciones(a):
    """Acciones para Claude (temas confirmados con la página sin preparar) y preguntas para el usuario."""
    claude, usuario = [], []
    for t in a.get("temas", []):
        base = f"«{t['tema']}» ({t['impresiones']} impresiones en 28 días, posición {t['posicion']})"
        if t["estado"] == "confirmado" and t.get("pagina"):
            pg = t["pagina"]
            # Se adapta solo si el término falta en título o descripción (el H1 es opcional) y el tema tiene
            # algo de volumen; si la página ya está preparada, lo que queda es esperar y seguirlo.
            falta = [x for x, ok in (("título", pg["en_titulo"]), ("descripción", pg["en_descripcion"])) if not ok]
            if falta and t["impresiones"] >= 5:
                claude.append(f"Adaptar {t['url']} para {base}: el término «{t['termino']}» falta en "
                              f"{', '.join(falta)}; Google muestra esa página en el {t.get('destino_pct')} % "
                              f"de las impresiones del tema.")
        elif t["estado"] == "propuesto":
            usuario.append(f"¿Confirmas {t['url']} como la página para {base}? {t['nota']}")
        elif t["estado"] == "preguntar":
            usuario.append(f"¿Qué página debe atraer {base}? {t['nota']}")
    ac = a.get("urls_add_to_cart") or {}
    try:
        robots_bloquea = "add-to-cart" in requests.get(f"{SITIO}/robots.txt", headers={"User-Agent": UA}, timeout=30).text
    except Exception:
        robots_bloquea = None
    if ac.get("impresiones", 0) >= MIN_IMPRESIONES and robots_bloquea is False:
        claude.append(f"Seguimiento: Google todavía muestra {ac['urls']} direcciones con «?add-to-cart=» "
                      f"({ac['impresiones']} impresiones en 28 días). El robots.txt ya está corregido (14-dic) y llevan "
                      "noindex: deberían ir bajando semana a semana.")
    elif ac.get("impresiones", 0) >= MIN_IMPRESIONES:
        usuario.append(f"Google muestra {ac['urls']} direcciones con «?add-to-cart=» ({ac['impresiones']} impresiones en "
                       "28 días). El robots.txt las bloquea y por eso Google no ve que son copias de la ficha. "
                       "Cómo: Rank Math → Configuración general → Editar robots.txt → borrar las 2 líneas "
                       "«Disallow: /*?add-to-cart=» y «Disallow: /*?*add-to-cart=» (o pídeselo a Claude).")
    for t in a.get("temas", []):
        if t.get("cambio") == "empeora" and t["estado"] == "confirmado":
            ant = t.get("antes") or {}
            claude.append(f"«{t['tema']}» empeoró vs la semana pasada: llega a {t['url']} en el {t.get('destino_pct')} % "
                          f"(antes {ant.get('destino_pct')} %), posición {t['posicion']} (antes {ant.get('posicion')}). "
                          "Investigar la causa.")
    # Preguntas agrupadas: variantes en singular/plural o con/sin "lentes de contacto" van juntas.
    grupos = defaultdict(lambda: {"busquedas": [], "imp": 0, "pag": None, "nueva": False})
    for x in a.get("sin_tema", []):
        q, imp, cl, pag = x[:4]
        clave = " ".join(sorted(w.rstrip("s") for w in re.sub(r"\b(lentes?|de|contacto|color)\b", " ", _norm(q)).split()))
        g = grupos[clave or _norm(q)]
        g["busquedas"].append(q)
        g["imp"] += imp
        g["pag"] = g["pag"] or pag
        g["nueva"] = g["nueva"] or (len(x) > 4 and bool(x[4]))
    for g in sorted(grupos.values(), key=lambda g: -g["imp"]):
        nueva = " (nueva esta semana)" if g["nueva"] else ""
        lista = ", ".join(f"«{b}»" for b in g["busquedas"][:4])
        usuario.append(f"Búsquedas sin página asignada{nueva}: {lista} ({g['imp']} impresiones en 28 días; hoy Google "
                       f"muestra {g['pag']}). ¿Qué página debería atraerlas?")
    return {"claude": claude, "usuario": usuario}



def separar_respondidas(avisos):
    """(avisos vigentes, [(búsqueda, página)]): aparta las preguntas «Búsquedas sin página asignada» de un reporte ya
    guardado que el usuario respondió después (ya tienen tema confirmado), para que el panel no las repita."""
    temas = [t for t in mapa() if t["estado"] == "confirmado" and t["url"]]
    vigentes, respondidas = [], []
    for av in avisos:
        qs = re.findall(r"«([^»]+)»", av.split(" impresiones en ")[0]) if av.startswith("Búsquedas sin página asignada") else []
        hallados = [next((t for t in temas if re.search(t["patron"], _norm(q))), None) for q in qs]
        if qs and all(hallados):
            respondidas += [(q, _ruta(t["url"])) for q, t in zip(qs, hallados)]
        else:
            vigentes.append(av)
    return vigentes, respondidas


if __name__ == "__main__":
    if "--mapa" in sys.argv:
        for m in mapa():
            print(f"[{m['estado']:10}] {m['tema']:24} → {m['url'] or '¿?'}  ({m['termino']})")
        sys.exit(0)
    a = analizar()
    print(json.dumps(a, indent=1, ensure_ascii=False, default=str)[:7000])
    print(json.dumps(acciones(a), indent=1, ensure_ascii=False))
