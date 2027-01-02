"""
🔁 Cambio de SKU de un lente: panel + kmlentes.pe.

Panel (en la misma transacción que el UPDATE de Variantes que hace Catálogo → Editar):
  · tablas que no se actualizan solas por la base: proveedor_mapeo, historial anual/mensual, estados y
    publicaciones de Facebook, marca por ubicación, registro de RAW, permalinks
  · lentes con medida: si cambia el código base (NL036B-0750 → NL300A-0750) se renombran también las
    demás medidas del mismo producto (todas deben compartir el código base)

Web (después de guardar en el panel):
  · SKU del producto (y de sus variaciones), slug = sku en minúsculas (WordPress redirige la dirección
    vieja a la nueva automáticamente), nombre "(SKU)", descripciones y metadatos SEO que tengan el código
  · fotos: las que tienen RAW se regeneran con el código nuevo; las demás (formato KM antiguo) se les
    reescribe el recuadro del código; si una foto no tiene ese recuadro se deja igual y se avisa.
    Las fotos nuevas se suben a WordPress en el mismo lugar de la galería (las viejas quedan en la biblioteca).
"""
import io
import os
import re
import sys

import requests
from PIL import Image, ImageDraw
from sqlalchemy import text

_raiz = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_raiz, "recurrente"))

import imagenes_producto as ip
import seo_woo

MEDIDA = re.compile(r"^(.+)-(\d{4})$")
TABLAS_SKU = ["proveedor_mapeo", "historial_estados", "historial_facebook", "historialanual",
              "stock_mensual_historico", "ubicacion_marca", "woo_permalinks",
              "vencimiento_ubicacion", "vencimiento_transito"]
META_CON_SKU = ("rank_math_", "km_", "_wc_gla")


def sku_base(s):
    return ip.sku_base(s)


# ------------------------------------------------------------------------------------------
# Panel
# ------------------------------------------------------------------------------------------
def hermanos_medida(conn, viejo, nuevo):
    """Si cambia el código base de un lente con medida: {sku_viejo: sku_nuevo} de las OTRAS medidas."""
    mv, mn = MEDIDA.match(viejo or ""), MEDIDA.match(nuevo or "")
    if not (mv and mn) or mv.group(1) == mn.group(1):
        return {}
    filas = conn.execute(text("""SELECT sku FROM Variantes WHERE id_producto = (SELECT id_producto FROM Variantes WHERE sku = :s)
                                 AND sku <> :s AND sku ~ ('^' || :b || '-[0-9]{4}$')"""),
                         {"s": viejo, "b": mv.group(1)}).fetchall()
    return {f[0]: f"{mn.group(1)}-{MEDIDA.match(f[0]).group(2)}" for f in filas}


def actualizar_tablas_panel(conn, viejo, nuevo):
    """Lo que la base no cambia sola (las tablas con llave foránea —ventas, movimientos, ubicaciones— sí)."""
    for t in TABLAS_SKU:
        try:
            conn.execute(text(f"UPDATE {t} SET sku = :n WHERE sku = :v"), {"n": nuevo, "v": viejo})
        except Exception:
            raise
    # Presencia en la hoja del proveedor (la rehace stock_proveedor a las 07:40 y 14:40; mientras, que siga al SKU)
    conn.execute(text("DELETE FROM proveedor_presencia WHERE sku = :n AND EXISTS "
                      "(SELECT 1 FROM proveedor_presencia WHERE sku = :v)"), {"n": nuevo, "v": viejo})
    conn.execute(text("UPDATE proveedor_presencia SET sku = :n WHERE sku = :v"), {"n": nuevo, "v": viejo})
    conn.execute(text("DELETE FROM auditoria_skus_woo WHERE sku = :v"), {"v": viejo})
    bv, bn = sku_base(viejo), sku_base(nuevo)
    if bv != bn:
        conn.execute(text("UPDATE imagenes_raw SET sku = :n WHERE sku = :v"), {"n": bn, "v": bv})


# ------------------------------------------------------------------------------------------
# Imágenes
# ------------------------------------------------------------------------------------------
def recuadro_codigo(im):
    """Recuadro del código: abajo a la izquierda (formato actual) o arriba a la derecha (diseño anterior)."""
    return _recuadro_abajo_izq(im) or _recuadro_arriba_der(im)


def _recuadro_arriba_der(im):
    import cv2
    import numpy as np
    W, H = im.size
    k = W / 800
    zx0, zy1 = int(W * 0.70), int(H * 0.12)
    zona = np.asarray(im.crop((zx0, 0, W, zy1)).convert("RGB"))
    blanco = (zona.min(axis=2) > 205).astype(np.uint8)
    blanco = cv2.morphologyEx(blanco, cv2.MORPH_CLOSE, np.ones((max(3, int(4 * k)), max(3, int(4 * k))), np.uint8))
    n, _, stats, _ = cv2.connectedComponentsWithStats(blanco, 8)
    for x, y, w, h, area in sorted(stats[1:], key=lambda s: -s[4]):
        if 12 * k <= h <= 40 * k and 35 * k <= w <= 200 * k and area >= 0.7 * w * h and x + w > (W - zx0) * 0.8:
            return int(x + zx0), int(y), int(x + w + zx0), int(y + h)
    return None


def _recuadro_abajo_izq(im):
    """(x0, y0, x1, y1) del recuadro blanco del código (abajo a la izquierda, formato KM), o None.
    Busca una zona blanca rectangular del tamaño esperado (≈ 60–200 × 22–40 px a escala 800)."""
    import cv2
    import numpy as np
    W, H = im.size
    k = W / 800
    zx1, zy0 = int(W * 0.45), int(H * 0.86)
    zona = np.asarray(im.crop((0, zy0, zx1, H)).convert("RGB"))
    blanco = (zona.min(axis=2) > 205).astype(np.uint8)
    blanco = cv2.morphologyEx(blanco, cv2.MORPH_CLOSE, np.ones((max(3, int(6 * k)), max(3, int(6 * k))), np.uint8))
    n, _, stats, _ = cv2.connectedComponentsWithStats(blanco, 8)
    mejor = None
    for x, y, w, h, area in stats[1:]:
        if not (22 * k <= h <= 42 * k and 45 * k <= w <= 220 * k):
            continue
        if x > 60 * k or area < 0.7 * w * h:
            continue
        if mejor is None or abs(y + h / 2 - (756 * k - zy0)) < abs(mejor[1] + mejor[3] / 2 - (756 * k - zy0)):
            mejor = (x, y, w, h)
    if not mejor:
        return None
    x, y, w, h = mejor
    return int(x), int(y + zy0), int(x + w), int(y + h + zy0)


def reescribir_codigo(im, nuevo):
    """Tapa el recuadro del código con uno nuevo (mismo estilo que generar_imagenes). None si no hay recuadro."""
    import generar_imagenes as gi
    caja = recuadro_codigo(im)
    if not caja:
        return None
    x0, y0, x1, y1 = caja                              # interior blanco del recuadro viejo
    im = im.copy()
    d = ImageDraw.Draw(im)
    k = im.size[0] / 800
    borde = max(1, round(1.5 * k))
    x0, y0, x1, y1 = x0 - borde - 1, y0 - borde - 1, x1 + borde, y1 + borde   # contorno exterior
    alto = y1 - y0
    f = gi.fuente("Medium", alto * 17 / 29)
    ancho = max(x1 - x0, d.textlength(nuevo, font=f) + 20 * k)
    if x0 > im.size[0] / 2:                            # recuadro a la derecha: crece hacia la izquierda
        x0 = x1 - ancho
    d.rounded_rectangle((x0, y0, x0 + ancho, y1), max(2, 5 * k), fill=gi.BLANCO, outline=gi.NAVY, width=borde + 1)
    d.text((x0 + ancho / 2, (y0 + y1) / 2), nuevo, font=f, fill=gi.NAVY, anchor="mm")
    return im


def _regenerar_desde_raw(reg, sku_nuevo, panel):
    import regenerar_imagenes as rg
    im = ip.abrir_raw(open(rg.ruta_raw(reg["raw"]), "rb").read())
    centro = (reg["centro_x"], reg["centro_y"]) if reg["centro_x"] is not None else None
    titulo = reg["titulo"] or rg.titulo_panel(panel.get("modelo"), panel.get("nombre"))
    km, _ = ip.generar_km(im, sku_nuevo, titulo, panel.get("diametro"), centro=centro, zoom=reg["zoom"] or 1.0)
    return km


# ------------------------------------------------------------------------------------------
# Web
# ------------------------------------------------------------------------------------------
def _reemplazar(txt, viejo, nuevo):
    if not isinstance(txt, str) or not viejo:
        return txt
    return re.sub(r"(?<![A-Za-z0-9])" + re.escape(viejo) + r"(?![A-Za-z0-9])", nuevo, txt)


def cambiar_en_web(viejo, nuevo, mapa_medidas=None, log=print):
    """Aplica el cambio de SKU en kmlentes.pe. Devuelve lista de mensajes."""
    from database import engine
    w = seo_woo.conectar_woo()
    msgs = []
    bv, bn = sku_base(viejo), sku_base(nuevo)
    mapa = {viejo: nuevo, **(mapa_medidas or {})}

    # producto: simple con el SKU viejo, o padre de la variación
    prods = w.get("products", params={"sku": viejo, "status": "any"}).json()
    prod = prods[0] if prods else None
    if prod and prod.get("parent_id"):
        prod = w.get(f"products/{prod['parent_id']}").json()
    if not prod and bv != viejo:
        prods = w.get("products", params={"sku": bv, "status": "any"}).json()
        prod = prods[0] if prods else None
    if not prod:
        return ["ℹ️ El SKU no está en kmlentes.pe: solo se cambió en el panel."]

    # variaciones (lentes con medida)
    if prod["type"] == "variable":
        cambios = []
        for pag in range(1, 20):
            vs = w.get(f"products/{prod['id']}/variations", params={"per_page": 100, "page": pag}).json()
            if not vs:
                break
            cambios += [{"id": v["id"], "sku": mapa[v["sku"]]} for v in vs if v.get("sku") in mapa]
        if cambios:
            w.post(f"products/{prod['id']}/variations/batch", {"update": cambios})
            msgs.append(f"✅ {len(cambios)} variación(es) con SKU nuevo")
    if bv == bn and prod["type"] == "variable":
        return msgs                                       # solo cambió el sufijo de una medida

    # datos del producto
    datos = {"sku": bn if prod["type"] == "variable" or prod.get("sku") == bv else nuevo,
             "slug": bn.lower(), "name": _reemplazar(prod["name"], bv, bn),
             "description": _reemplazar(prod.get("description"), bv, bn),
             "short_description": _reemplazar(prod.get("short_description"), bv, bn)}
    meta = [{"id": m["id"], "key": m["key"], "value": _reemplazar(m["value"], bv, bn)}
            for m in prod.get("meta_data", []) if m["key"].startswith(META_CON_SKU)
            and isinstance(m.get("value"), str) and _reemplazar(m["value"], bv, bn) != m["value"]]
    if meta:
        datos["meta_data"] = meta

    # fotos
    with engine.connect() as c:
        regs = {r["wp_media_id"]: dict(r) for r in c.execute(text(
            "SELECT * FROM imagenes_raw WHERE sku = :s AND wp_media_id IS NOT NULL"), {"s": bn}).mappings()}
        panel = c.execute(text("""SELECT p.modelo, p.nombre, p.diametro FROM Variantes v JOIN Productos p USING (id_producto)
                                  WHERE v.sku = :s"""), {"s": nuevo}).mappings().first() or {}
    imagenes, regen, sello, igual = [], 0, 0, []
    for n, img in enumerate(prod.get("images", [])):
        nueva = None
        try:
            if img["id"] in regs:
                nueva = _regenerar_desde_raw(regs[img["id"]], bn, dict(panel))
                tipo = "raw"
            else:
                im = Image.open(io.BytesIO(requests.get(img["src"], timeout=60).content)).convert("RGB")
                nueva = reescribir_codigo(im, bn)
                tipo = "sello"
        except Exception as e:
            log(f"   ⚠️ foto {n + 1}: {e}")
        if nueva is None:
            imagenes.append({"id": img["id"]})
            igual.append(n + 1)
            continue
        alt = datos["name"] if n == 0 else f"{datos['name']} - foto {n + 1}"
        mid, src = ip.subir_a_wordpress(ip.a_webp(nueva), f"{bn}_{n + 1}.webp", alt, datos["name"])
        ip.heredar_caja(img["id"], mid, bn, src)
        imagenes.append({"id": mid, "alt": alt})
        if tipo == "raw":
            regen += 1
            with engine.begin() as c:
                c.execute(text("UPDATE imagenes_raw SET wp_media_id = :m, actualizado = NOW() WHERE sku = :s AND wp_media_id = :v"),
                          {"m": mid, "s": bn, "v": img["id"]})
        else:
            sello += 1
    if imagenes:
        datos["images"] = imagenes

    r = w.put(f"products/{prod['id']}", datos)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"La web respondió {r.status_code}: {r.text[:300]}")
    nuevo_prod = r.json()
    msgs.append(f"✅ Web: SKU {bn}, dirección {nuevo_prod['permalink']} (la anterior redirige sola), nombre y textos actualizados")
    msgs.append(f"🖼️ Fotos: {regen} regenerada(s) desde la RAW, {sello} con el código reescrito"
                + (f", sin cambio (no tienen el recuadro del código): foto {', '.join(map(str, igual))}" if igual else ""))
    with engine.begin() as c:
        c.execute(text("""UPDATE Productos SET url_tienda = :u, url_imagen = COALESCE(:i, url_imagen)
                          WHERE id_producto IN (SELECT id_producto FROM Variantes WHERE sku = :s)"""),
                  {"u": nuevo_prod["permalink"], "i": ip.foto_publicidad(nuevo_prod) or (nuevo_prod["images"][0]["src"] if nuevo_prod.get("images") else None),
                   "s": nuevo})
        c.execute(text("UPDATE woo_permalinks SET permalink = :u WHERE sku = ANY(:s)"),
                  {"u": nuevo_prod["permalink"], "s": [bn, nuevo]})
    return msgs
