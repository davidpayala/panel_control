"""
🖼️ Fotos de los productos de kmlentes.pe desde el panel (Catálogo → Editar).

  · leer_galeria(sku)                 → producto de la web y sus fotos en orden (la 1ª es la principal)
  · generar_km(raw, sku, titulo, ...) → imagen 1500×1500 con el formato KM (marco, título, diámetro, código)
  · publicar_foto(...)                → sube la imagen a WordPress, la pone en la posición elegida,
                                         guarda RAW + KM en el servidor y en el Synology
  · guardar_orden(...)                → reordena/quita fotos de la galería (alt: nombre, "nombre - foto N")

Lentes con medida: el código de la foto va sin -0000 (es el del producto padre).

Synology: NAS_IMAGENES (por defecto /volume1/Neko/Panel-Control/Imagenes/<SKU>/), por SSH con la misma
llave del respaldo (alias NAS_SSH). Si el NAS no responde o no hay permiso, el archivo queda en
/home/panel-control/imagenes_km/panel/ y se reintenta en la siguiente subida o desde sync_woo.
"""
import io
import json
import os
import re
import shlex
import subprocess
import sys
from datetime import datetime

import requests
from dotenv import load_dotenv
from PIL import Image, ImageOps

_raiz = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(_raiz, ".env"))
sys.path.insert(0, os.path.join(_raiz, "recurrente"))

import seo_woo

WP = "https://kmlentes.pe/wp-json/wp/v2"
LOCAL = "/home/panel-control/imagenes_km/panel"
META_PUBLICIDAD = "_km_foto_publicidad"   # la lee web_snippets/km_seo_marcas.php
PENDIENTES = os.path.join(LOCAL, "pendientes_nas.json")
NAS_SSH = os.getenv("NAS_SSH", "synology-respaldo")
NAS_IMAGENES = os.getenv("NAS_IMAGENES", "/volume1/Neko/Panel-Control/Imagenes")


def sku_base(sku):
    return re.sub(r"-\d{4}$", "", (sku or "").strip())


def _sesion_wp():
    s = requests.Session()
    s.auth = (os.getenv("WP_USER"), os.getenv("WP_APP_PASSWORD"))
    return s


# ------------------------------------------------------------------------------------------
# Web
# ------------------------------------------------------------------------------------------
def leer_galeria(sku):
    """(producto_web, [ {id, src, alt, name} ... ]) o (None, []) si el SKU no está en la web."""
    w = seo_woo.conectar_woo()
    base = sku_base(sku)
    prods = w.get("products", params={"sku": base, "status": "any"}).json()
    if not prods:                                 # puede ser el SKU de una variación
        prods = w.get("products", params={"sku": sku, "status": "any"}).json()
        if prods and prods[0].get("parent_id"):
            prods = [w.get(f"products/{prods[0]['parent_id']}").json()]
    if not prods:
        return None, []
    p = prods[0]
    return p, [{"id": i["id"], "src": i["src"], "alt": i.get("alt", ""), "name": i.get("name", "")} for i in p["images"]]


# ------------------------------------------------------------------------------------------
# Fotos de la caja: valen para la tienda y para Google, NUNCA para publicidad (pedido del usuario, 30-dic-2026)
# ------------------------------------------------------------------------------------------
# Las consultas de estados, videos, mensajes, publicaciones, catálogos y cotizaciones usan la función SQL
# foto_publica(url), que devuelve NULL si la foto es de una caja.
def asegurar_fotos_caja():
    from sqlalchemy import text
    from database import engine
    with engine.begin() as c:
        if c.execute(text("SELECT to_regclass('public.fotos_caja') IS NOT NULL AND to_regproc('public.foto_publica') IS NOT NULL")).scalar():
            return
        c.execute(text("SELECT pg_advisory_xact_lock(hashtext('fotos_caja'))"))
        c.execute(text("""CREATE TABLE IF NOT EXISTS fotos_caja (
            wp_media_id INTEGER PRIMARY KEY, sku VARCHAR(50), src TEXT NOT NULL, creado TIMESTAMP DEFAULT NOW())"""))
        c.execute(text("CREATE INDEX IF NOT EXISTS fotos_caja_src ON fotos_caja (src)"))
        c.execute(text("""CREATE OR REPLACE FUNCTION foto_publica(u TEXT) RETURNS TEXT LANGUAGE sql STABLE AS $f$
            SELECT CASE WHEN TRIM(u) = '' OR EXISTS (SELECT 1 FROM public.fotos_caja f WHERE f.src = TRIM(u)) THEN NULL ELSE TRIM(u) END
            $f$"""))


def cajas(ids):
    """De estos medios de WordPress, cuáles son fotos de caja."""
    from sqlalchemy import text
    from database import engine
    asegurar_fotos_caja()
    with engine.connect() as c:
        return {r[0] for r in c.execute(text("SELECT wp_media_id FROM fotos_caja WHERE wp_media_id = ANY(:i)"), {"i": list(ids)})}


def marcar_caja(media_id, sku, src, es_caja=True):
    from sqlalchemy import text
    from database import engine
    asegurar_fotos_caja()
    with engine.begin() as c:
        if es_caja:
            c.execute(text("INSERT INTO fotos_caja (wp_media_id, sku, src) VALUES (:i, :s, :u) "
                           "ON CONFLICT (wp_media_id) DO UPDATE SET sku = :s, src = :u"), {"i": media_id, "s": sku_base(sku), "u": src})
        else:
            c.execute(text("DELETE FROM fotos_caja WHERE wp_media_id = :i"), {"i": media_id})


def heredar_caja(viejo_id, nuevo_id, sku, src):
    """La foto se volvió a generar con otro id: si la anterior era de caja, la nueva también."""
    if cajas([viejo_id]):
        marcar_caja(nuevo_id, sku, src)


def foto_publicidad(producto):
    """Primera foto del producto de la web que no es de la caja, o None si todas lo son."""
    ims = producto.get("images") or []
    de_caja = cajas([i["id"] for i in ims])
    return next((i["src"] for i in ims if i["id"] not in de_caja), None)


def sincronizar_publicidad(producto):
    """Tras cambiar fotos o marcas: foto del panel y, en la web, la foto para compartir el enlace y el catálogo de Facebook."""
    _actualizar_panel(producto)
    ims = producto.get("images") or []
    pub = foto_publicidad(producto)
    valor = pub if ims and pub and pub != ims[0]["src"] else ""   # solo si la principal es de caja
    actual = next((m["value"] for m in producto.get("meta_data") or [] if m["key"] == META_PUBLICIDAD), "")
    if valor != (actual or ""):
        r = seo_woo.conectar_woo().put(f"products/{producto['id']}", {"meta_data": [{"key": META_PUBLICIDAD, "value": valor}]})
        if r.status_code not in (200, 201):
            raise RuntimeError(f"La web no guardó la foto de publicidad: {r.status_code}")
        refrescar_pagina(producto)


def guardar_orden(producto, ids, publicar=None):
    """Deja la galería del producto con estas fotos y en este orden. Devuelve el producto actualizado."""
    w = seo_woo.conectar_woo()
    nombre = producto["name"]
    imagenes = [{"id": i, "alt": nombre if n == 0 else f"{nombre} - foto {n + 1}"} for n, i in enumerate(ids)]
    datos = {"images": imagenes}
    if publicar and producto.get("status") != "publish":
        datos["status"] = "publish"               # borrador sin foto → ya tiene foto: se publica
    r = w.put(f"products/{producto['id']}", datos)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"La web respondió {r.status_code}: {r.text[:300]}")
    nuevo = r.json()
    sincronizar_publicidad(nuevo)
    refrescar_pagina(nuevo)
    return nuevo


def refrescar_pagina(producto):
    """WooCommerce cambia las fotos sin avisar a LiteSpeed y la página pública sigue mostrando las viejas: se vuelve
    a guardar el producto con su mismo estado (no cambia ningún dato) y LiteSpeed purga solo sus páginas.
    Si falla no es grave: la caché vence sola."""
    try:
        r = _sesion_wp().post(f"{WP}/product/{producto['id']}", json={"status": producto["status"]}, timeout=60)
        return r.ok
    except (requests.RequestException, KeyError):
        return False


def _actualizar_panel(producto):
    """Foto y estado publicado en el panel (Productos.url_imagen / publicado). La foto del panel es la de publicidad: la
    primera que no sea de la caja; si solo hay de caja se guarda esa (miniatura) y foto_publica() la descarta."""
    from sqlalchemy import text
    from database import engine
    principal = foto_publicidad(producto) or (producto["images"][0]["src"] if producto.get("images") else None)
    with engine.begin() as c:
        ids = [r[0] for r in c.execute(text(
            "SELECT DISTINCT id_producto FROM Variantes WHERE sku = :s OR sku ~ ('^' || :s || '-[0-9]{4}$')"),
            {"s": producto.get("sku") or ""})]
        for i in ids:
            c.execute(text("UPDATE Productos SET url_imagen = COALESCE(:u, url_imagen), url_tienda = COALESCE(url_tienda, :t), "
                           "publicado = :pub WHERE id_producto = :i"),
                      {"u": principal, "t": producto.get("permalink"), "pub": producto.get("status") == "publish", "i": i})


def subir_a_wordpress(datos_webp, nombre_archivo, alt, titulo):
    s = _sesion_wp()
    r = s.post(f"{WP}/media", data=datos_webp, timeout=180, headers={
        "Content-Disposition": f'attachment; filename="{nombre_archivo}"', "Content-Type": "image/webp"})
    r.raise_for_status()
    m = r.json()
    s.post(f"{WP}/media/{m['id']}", json={"alt_text": alt, "title": titulo}, timeout=60)
    return m["id"], m["source_url"]


# ------------------------------------------------------------------------------------------
# Generar la imagen con el formato KM
# ------------------------------------------------------------------------------------------
def abrir_raw(datos):
    im = Image.open(io.BytesIO(datos))
    im = ImageOps.exif_transpose(im)              # fotos de celular giradas
    return im.convert("RGB")


def centro_auto(im):
    import generar_imagenes as gi
    return gi.centro_ojos(im)


def vision_de(sku):
    """Visión del lente en el panel: 'Normal', 'Visión parcial' o 'Sin visión' (vacío = Normal)."""
    from sqlalchemy import text
    from database import engine
    with engine.connect() as c:
        v = c.execute(text("""SELECT p.detalles_tecnicos->>'vision' FROM Variantes v JOIN Productos p USING (id_producto)
                              WHERE v.sku = :s OR v.sku ~ ('^' || :s || '-[0-9]{4}$')
                              ORDER BY (p.detalles_tecnicos->>'vision') IS NULL LIMIT 1"""), {"s": sku_base(sku)}).scalar()
    return v or "Normal"


def generar_km(im, sku, titulo, diametro, centro=None, zoom=1.0):
    """Devuelve (imagen PIL 1500×1500, modo de recorte). Si el lente es «Sin visión» o «Visión parcial»
    en el panel, la imagen lleva la advertencia."""
    import generar_imagenes as gi
    foto, modo = gi.recortar(im, sku_base(sku), centro=centro, zoom=zoom)
    try:
        diam = float(str(diametro).replace(",", ".").split()[0]) if diametro else None
    except (ValueError, IndexError):
        diam = None
    return gi.componer(foto, sku_base(sku), titulo, diam, vision=vision_de(sku)), modo


def a_webp(im, calidad=88):
    b = io.BytesIO()
    im.save(b, "WEBP", quality=calidad)
    return b.getvalue()


# ------------------------------------------------------------------------------------------
# Servidor + Synology
# ------------------------------------------------------------------------------------------
def _pendientes():
    try:
        return json.load(open(PENDIENTES))
    except (OSError, ValueError):
        return []


def _guardar_pendientes(lista):
    os.makedirs(LOCAL, exist_ok=True)
    json.dump(lista, open(PENDIENTES, "w"), ensure_ascii=False, indent=1)


def _subir_nas(ruta_local, carpeta_nas):
    destino = f"{carpeta_nas}/{os.path.basename(ruta_local)}"
    subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", NAS_SSH,
                    f"mkdir -p {shlex.quote(carpeta_nas)}"], check=True, capture_output=True, timeout=60)
    with open(ruta_local, "rb") as f:
        subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", NAS_SSH,
                        f"cat > {shlex.quote(destino + '.parcial')} && mv -f {shlex.quote(destino + '.parcial')} {shlex.quote(destino)}"],
                       stdin=f, check=True, capture_output=True, timeout=300)
    return destino


def fotos_con_raw(ids):
    """De estas fotos de la web (id de WordPress), las que tienen su RAW registrada en imagenes_raw."""
    from sqlalchemy import text
    from database import engine
    with engine.connect() as c:
        return {r[0] for r in c.execute(text("SELECT wp_media_id FROM imagenes_raw WHERE wp_media_id = ANY(:i)"), {"i": list(ids)})}


def registrar_raw(sku, raw_rel, posicion, wp_media_id, centro=None, zoom=1.0, titulo=None, diametro=None):
    """Anota en imagenes_raw qué RAW (y con qué encuadre/título) generó esta foto de la web."""
    from sqlalchemy import text
    from database import engine
    import registrar_raw as rr
    with engine.begin() as c:
        rr.asegurar_tabla(c)
        c.execute(text("""INSERT INTO imagenes_raw (sku, posicion, raw, centro_x, centro_y, zoom, titulo, wp_media_id, origen)
                          VALUES (:s, :p, :r, :cx, :cy, :z, :t, :m, 'panel')
                          ON CONFLICT (sku, raw) DO UPDATE SET posicion = EXCLUDED.posicion, centro_x = EXCLUDED.centro_x,
                              centro_y = EXCLUDED.centro_y, zoom = EXCLUDED.zoom, titulo = EXCLUDED.titulo,
                              wp_media_id = EXCLUDED.wp_media_id, actualizado = NOW()"""),
                  {"s": sku_base(sku), "p": posicion, "r": raw_rel, "cx": centro[0] if centro else None,
                   "cy": centro[1] if centro else None, "z": zoom, "t": titulo, "m": wp_media_id})


def guardar_archivos(sku, raw_bytes, ext_raw, km_bytes):
    """Guarda RAW y KM en el servidor y los manda al Synology. Devuelve (rutas_locales, mensaje_nas)."""
    base = sku_base(sku)
    carpeta = os.path.join(LOCAL, base)
    os.makedirs(carpeta, exist_ok=True)
    marca = datetime.now().strftime("%Y%m%d_%H%M%S")
    rutas = [os.path.join(carpeta, f"{base}_{marca}_raw{ext_raw}"), os.path.join(carpeta, f"{base}_{marca}_km.webp")]
    for ruta, datos in zip(rutas, (raw_bytes, km_bytes)):
        with open(ruta, "wb") as f:
            f.write(datos)
    pend = _pendientes() + [{"ruta": r, "nas": f"{NAS_IMAGENES}/{base}"} for r in rutas]
    _guardar_pendientes(pend)
    return rutas, subir_pendientes_nas()


def subir_pendientes_nas(log=None):
    """Intenta subir al Synology todo lo pendiente. Devuelve un texto con el resultado."""
    pend = _pendientes()
    if not pend:
        return "☁️ Synology: nada pendiente"
    quedan, error = [], ""
    for i, item in enumerate(pend):
        if not os.path.exists(item["ruta"]):
            continue
        try:
            _subir_nas(item["ruta"], item["nas"])
        except Exception as e:
            err = getattr(e, "stderr", b"") or b""
            error = (err.decode(errors="ignore") if isinstance(err, bytes) else str(err)).strip() or str(e)
            quedan = pend[i:]                     # si falla uno, el resto también fallaría: se reintenta luego
            break
    _guardar_pendientes(quedan)
    subidos = len(pend) - len(quedan)
    msg = (f"☁️ Synology: {subidos} archivo(s) guardado(s)" if not quedan else
           f"⚠️ Synology: {len(quedan)} archivo(s) quedan en el servidor para subir luego ({error[-160:]})")
    if log:
        log(msg)
    return msg


def pendientes_nas():
    return len(_pendientes())


# ------------------------------------------------------------------------------------------
# Todo junto
# ------------------------------------------------------------------------------------------
def publicar_foto(producto, ids_actuales, posicion, km_img, raw_bytes, ext_raw, reemplazar=False, publicar=None,
                  centro=None, zoom=1.0, titulo=None, es_caja=False):
    """Sube la foto generada y la coloca en `posicion` (0 = principal). Con reemplazar=True ocupa el
    lugar de la foto que estaba en esa posición (la quita de la galería, no la borra de la biblioteca)."""
    base = sku_base(producto.get("sku") or "")
    km_bytes = a_webp(km_img)
    n = posicion + 1
    alt = producto["name"] if posicion == 0 else f"{producto['name']} - foto {n}"
    mid, url = subir_a_wordpress(km_bytes, f"{base}_{n}.webp", alt, producto["name"])
    if es_caja:
        marcar_caja(mid, base, url)
    ids = list(ids_actuales)
    if reemplazar and posicion < len(ids):
        ids[posicion] = mid
    else:
        ids.insert(min(posicion, len(ids)), mid)
    nuevo = guardar_orden(producto, ids, publicar=publicar)
    rutas, msg_nas = guardar_archivos(base, raw_bytes, ext_raw, km_bytes)
    try:
        registrar_raw(base, "panel/" + os.path.relpath(rutas[0], LOCAL), posicion + 1, mid, centro, zoom, titulo)
    except Exception as e:
        msg_nas += f" · ⚠️ no se registró la RAW: {e}"
    return nuevo, url, msg_nas
