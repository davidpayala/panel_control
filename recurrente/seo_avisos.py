"""
seo_avisos.py — Avisos del reporte SEO que se van cerrando durante la semana (pedido del usuario, 30-dic-2026).

El reporte semanal es una foto del sábado. Aquí cada aviso del último reporte pasa a la tabla seo_avisos, se vuelve a
comprobar contra Google y la web (cron diario y botón del panel) y se cierra, o se actualiza su texto, cuando cambia.
También se cierran a mano: botón del panel o `./seo_cli.py aviso-listo A12 --nota "..."`.
Hace lo mismo con los pendientes #id del grupo «SEO» que hablan de fotos rechazadas por Google.

Regla: solo se cierra con una comprobación que respondió bien. Si Google o la web fallan, el aviso se queda abierto.

    python recurrente/seo_avisos.py          # comprobar y actualizar
"""
import os
import re
import sys

_RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (_RAIZ, os.path.join(_RAIZ, "recurrente")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402

SKU = r"\b[A-Z]{2,3}-?[A-Z]*\d{2,}[A-Z]?\b"


def cargar():
    """Pasa a la tabla los avisos del último reporte (una vez) y devuelve su id."""
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS seo_avisos (
            id SERIAL PRIMARY KEY, reporte_id INTEGER NOT NULL, para TEXT NOT NULL, orden INTEGER, original TEXT NOT NULL,
            texto TEXT NOT NULL, estado TEXT NOT NULL DEFAULT 'abierto', nota TEXT,
            creado TIMESTAMP DEFAULT NOW(), revisado TIMESTAMP, cerrado TIMESTAMP, UNIQUE (reporte_id, para, orden))"""))
        r = c.execute(text("SELECT id, acciones FROM seo_reportes ORDER BY id DESC LIMIT 1")).fetchone()
        if not r:
            return None
        for para in ("usuario", "claude"):
            for i, t in enumerate((r.acciones or {}).get(para) or []):
                c.execute(text("INSERT INTO seo_avisos (reporte_id, para, orden, original, texto) VALUES (:r, :p, :o, :t, :t) "
                               "ON CONFLICT DO NOTHING"), {"r": r.id, "p": para, "o": i, "t": t})
    return r.id


def listar(para=None, estado=None):
    rep = cargar()
    with engine.connect() as c:
        return [dict(x) for x in c.execute(text(
            "SELECT * FROM seo_avisos WHERE reporte_id = :r AND (CAST(:p AS TEXT) IS NULL OR para = :p) "
            "AND (CAST(:e AS TEXT) IS NULL OR estado = :e) ORDER BY para DESC, orden"),
            {"r": rep, "p": para, "e": estado}).mappings()]


def cerrar(aviso_id, nota=""):
    with engine.begin() as c:
        return c.execute(text("UPDATE seo_avisos SET estado = 'cerrado', cerrado = NOW(), nota = :n "
                              "WHERE id = :i AND estado = 'abierto' RETURNING texto"), {"i": aviso_id, "n": nota}).scalar()


# ------------------------------------------------------------------------------
# Estado real de las cosas (cada dato se pide una sola vez)
# ------------------------------------------------------------------------------
class Actual:
    def __init__(self):
        self._c = {}

    def _una(self, clave, f):
        if clave not in self._c:
            self._c[clave] = f()
        return self._c[clave]

    def google(self):
        """(productos rechazados, {aviso: cantidad}) de Merchant Center. Lanza error si no responde completo."""
        def f():
            import reporte_seo as R
            from collections import Counter
            s, issues = R._wp(), []
            for pag in range(1, 11):
                r = s.get(f"{R.SITIO}/wp-json/wc/gla/mc/issues/product", params={"per_page": 100, "page": pag}, timeout=90)
                r.raise_for_status()
                lote = r.json()["issues"]
                issues += lote
                if len(lote) < 100:
                    break
            else:
                raise RuntimeError("demasiadas páginas de avisos en Merchant Center")
            return (sorted({i["product"] for i in issues if i.get("severity") == "error"}),
                    Counter(i["issue"] for i in issues if i.get("severity") != "error"))
        return self._una("google", f)

    def html(self, nombre):
        def f():
            import auditoria_web as A
            urls = {k: v for k, v in A.paginas_a_medir([]).items() if k == nombre}
            h = A.revisar_html(urls).get(nombre) if urls else None
            if not h or h.get("estado") != 200:
                raise RuntimeError(f"no se pudo revisar la página {nombre}")
            return h
        return self._una("html " + nombre, f)

    def pagina(self, url, termino):
        def f():
            import busquedas_seo as B
            p = B._revisar_pagina(url, termino)
            if not p:
                raise RuntimeError(f"no se pudo leer {url}")
            return p
        return self._una(f"pag {url} {termino}", f)


def _comprobar(t, ahora):
    """None = sigue igual · ('cerrar', nota) · ('texto', texto nuevo)."""
    if t.startswith("Google rechaza"):
        rech, _ = ahora.google()
        if not rech:
            return "cerrar", "Google ya no rechaza ninguno"
        return "texto", f"Google rechaza {len(rech)} producto{'s' if len(rech) > 1 else ''} (revisar foto): {', '.join(rech[:10])}"
    if t.startswith("Avisos de Merchant Center"):
        _, av = ahora.google()
        if not av:
            return "cerrar", "Merchant Center ya no tiene avisos"
        return "texto", "Avisos de Merchant Center a revisar cuando puedas: " + ", ".join(f"{k} ({v})" for k, v in av.most_common(3))
    if t.startswith("Búsquedas sin página asignada"):
        import busquedas_seo as B
        _, resp = B.separar_respondidas([t])
        if resp:
            return "cerrar", "asignadas: " + " · ".join(f"«{q}» → {u if u != '/' else 'página principal'}" for q, u in resp)
    m = re.match(r"La página (\S+) (?:pesa|descarga) \d+ KB de HTML", t)
    if m:
        import auditoria_web as A
        kb = ahora.html(m[1])["html_comprimido_kb"]
        if kb <= A.LIMITE_HTML_KB:
            return "cerrar", f"descarga {kb} KB, dentro del límite de {A.LIMITE_HTML_KB} KB"
    if t.startswith("La portada no tiene imagen para compartir") and ahora.html("portada")["og_image"]:
        return "cerrar", "la portada ya tiene imagen para compartir"
    m = re.match(r"Adaptar (\S+) para .*?el término «([^»]+)» falta en", t)
    if m:
        p = ahora.pagina(m[1], m[2])
        if p["en_titulo"] and p["en_descripcion"]:
            return "cerrar", f"{m[1]} ya usa «{m[2]}» en título y descripción"
    m = re.match(r"Pedido del usuario en el grupo SEO \(#(\d+)", t)
    if m:
        with engine.connect() as c:
            e = c.execute(text("SELECT estado FROM seo_pendientes WHERE id = :i"), {"i": int(m[1])}).scalar()
        if e and e != "pendiente":
            return "cerrar", f"pedido #{m[1]} {e}"
    if t.startswith("Pendientes que el usuario ya cerró"):
        return "cerrar", "informativo"
    return None


def _pendientes_de_fotos(ahora, log):
    """Pendientes #id del grupo sobre fotos rechazadas: quita los productos que Google ya aceptó y cierra si no queda ninguno."""
    with engine.connect() as c:
        filas = c.execute(text("SELECT id, texto FROM seo_pendientes WHERE estado = 'pendiente' AND para = 'usuario' "
                               "AND texto ILIKE '%google rechaza%'")).fetchall()
    for f in filas:
        skus = re.findall(SKU, f.texto)
        if not skus:
            continue
        rech = " ".join(ahora.google()[0])
        quedan = [k for k in skus if re.search(rf"(?<![\w-]){re.escape(k)}(?![\w-])", rech)]
        if len(quedan) == len(skus):
            continue
        listos = ", ".join(k for k in skus if k not in quedan)
        with engine.begin() as c:
            if not quedan:
                c.execute(text("UPDATE seo_pendientes SET estado = 'resuelto', cerrado = NOW(), nota = :n WHERE id = :i"),
                          {"n": f"Google ya aceptó {listos}", "i": f.id})
                log(f"#{f.id} cerrado: Google ya aceptó {listos}")
                continue
            lista = quedan[0] if len(quedan) == 1 else ", ".join(quedan[:-1]) + " y " + quedan[-1]
            nuevo, n = re.subn(rf"{SKU}(?:(?:, | y | e ){SKU})*", lista, f.texto, count=1)
            if n and sorted(re.findall(SKU, nuevo)) == sorted(quedan):   # solo si la lista quedó exacta
                c.execute(text("UPDATE seo_pendientes SET texto = :t WHERE id = :i"), {"t": nuevo, "i": f.id})
                log(f"#{f.id} actualizado: Google ya aceptó {listos}; quedan {lista}")


def revisar(log=print):
    """Comprueba los avisos abiertos. Devuelve (cerrados, actualizados, no comprobados)."""
    ahora, n = Actual(), [0, 0, 0]
    for a in listar(estado="abierto"):
        try:
            r = _comprobar(a["texto"], ahora)
        except Exception as e:
            n[2] += 1
            log(f"A{a['id']} sin comprobar: {str(e)[:150]}")
            continue
        if r and r[0] == "cerrar":
            cerrar(a["id"], r[1])
            n[0] += 1
            log(f"A{a['id']} cerrado: {r[1]}")
            continue
        cambio = bool(r) and r[1] != a["texto"]
        with engine.begin() as c:
            c.execute(text("UPDATE seo_avisos SET texto = :t, revisado = NOW() WHERE id = :i"),
                      {"t": r[1] if cambio else a["texto"], "i": a["id"]})
        if cambio:
            n[1] += 1
            log(f"A{a['id']} actualizado: {r[1][:160]}")
    try:
        _pendientes_de_fotos(ahora, log)
    except Exception as e:
        n[2] += 1
        log(f"Pendientes de fotos sin comprobar: {str(e)[:150]}")
    return tuple(n)


if __name__ == "__main__":
    from datetime import datetime
    print(f"[{datetime.now():%Y-%m-%d %H:%M}] cerrados, actualizados, sin comprobar:", revisar())
