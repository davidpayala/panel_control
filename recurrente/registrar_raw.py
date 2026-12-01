"""
🗂️ Biblioteca de fotos RAW: sube las RAW del proveedor al Synology y registra qué RAW generó cada
imagen publicada en kmlentes.pe (tabla imagenes_raw), para poder regenerarlas cuando cambie el diseño
(ver regenerar_imagenes.py).

  · RAW del proveedor:  /home/panel-control/catalogo_proveedor/<carpeta>/...  →  Synology  <NAS_IMAGENES>/RAW proveedor/<carpeta>/...
  · imagenes_raw: sku · posición al registrarla (informativa) · raw (ruta relativa "proveedor/..." o "panel/...") ·
                  encuadre (centro_x, centro_y, zoom; vacío = automático) · id de la foto en WordPress
                  (al regenerar, la imagen nueva va donde esté esa foto en la galería, aunque se haya reordenado)

Cómo se sabe qué RAW usó cada imagen ya publicada:
  · foto 1: la "Mejor foto" de la propuesta de códigos (documentos/codigos_propuestos_v2.csv)
  · fotos 2 y 3: se compara la imagen publicada (<SKU>_2/_3.webp) con todas las RAW de la carpeta del
    modelo, recortadas igual que al generarlas; gana la más parecida (si el parecido es bajo no se registra)

Uso:
    .venv/bin/python recurrente/registrar_raw.py --nas         # sube/actualiza las RAW del proveedor en el Synology
    .venv/bin/python recurrente/registrar_raw.py               # simulación del registro
    .venv/bin/python recurrente/registrar_raw.py --aplicar     # guarda el registro
"""
import csv
import glob
import os
import re
import subprocess
import sys

import numpy as np
from PIL import Image

_raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _raiz not in sys.path:
    sys.path.insert(0, _raiz)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from sqlalchemy import text
from database import engine
import generar_imagenes as gi
import imagenes_producto as ip
import seo_woo

RAW_PROVEEDOR = "/home/panel-control/catalogo_proveedor"
GENERADAS = "/home/panel-control/imagenes_km"
PROPUESTA = os.path.join(_raiz, "documentos", "codigos_propuestos_v2.csv")
UMBRAL = 0.012          # error medio máximo (0–1) para aceptar que una RAW es la de la imagen publicada

SQL_TABLA = """
CREATE TABLE IF NOT EXISTS imagenes_raw (
    id SERIAL PRIMARY KEY,
    sku VARCHAR(50) NOT NULL,
    posicion INTEGER NOT NULL,
    raw TEXT NOT NULL,
    centro_x REAL, centro_y REAL, zoom REAL DEFAULT 1.0,
    titulo TEXT,
    wp_media_id INTEGER,
    origen VARCHAR(20),
    actualizado TIMESTAMP DEFAULT NOW(),
    UNIQUE (sku, raw))"""


def asegurar_tabla(c):
    c.execute(text(SQL_TABLA))


def subir_nas():
    """Copia la carpeta del proveedor al Synology (tar por SSH; solo agrega/actualiza)."""
    destino = f"{ip.NAS_IMAGENES}/RAW proveedor"
    q = destino.replace("'", "'\\''")
    tar = subprocess.Popen(["tar", "-C", RAW_PROVEEDOR, "-cf", "-", "."], stdout=subprocess.PIPE)
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", ip.NAS_SSH, f"mkdir -p '{q}' && tar -xf - -C '{q}' && find '{q}' -type f | wc -l"],
                       stdin=tar.stdout, capture_output=True, text=True, timeout=3600)
    tar.wait()
    local = sum(len(f) for _, _, f in os.walk(RAW_PROVEEDOR))
    if r.returncode:
        raise RuntimeError(r.stderr[-400:])
    print(f"☁️ Synology: {r.stdout.strip()} archivos en «{destino}» (en el servidor: {local})")


def _huella(im, lado=96):
    """Zona central de la foto (sin título, código ni marco), en gris y chica, para comparar."""
    w, h = im.size
    zona = im.crop((int(w * .30), int(h * .18), int(w * .92), int(h * .70)))
    return np.asarray(zona.convert("L").resize((lado, lado), Image.BILINEAR), dtype=np.float32) / 255


def _huella_raw(ruta, sku):
    foto, _ = gi.recortar(Image.open(ruta).convert("RGB"), sku)
    lienzo = gi.componer(foto, sku, "x", None)          # mismo marco que la publicada
    return _huella(lienzo)


def mejor_raw(km_ruta, carpeta, sku):
    obj = _huella(Image.open(km_ruta).convert("RGB"))
    mejores = []
    for ruta in sorted(glob.glob(os.path.join(carpeta, "**", "*.*"), recursive=True)):
        if not ruta.lower().endswith((".jpg", ".jpeg", ".png", ".webp")):
            continue
        try:
            err = float(np.abs(_huella_raw(ruta, sku) - obj).mean())
        except Exception:
            continue
        mejores.append((err, ruta))
    mejores.sort()
    return mejores[0] if mejores else (1.0, None)


def galeria_web():
    """{sku: [(media_id, nombre_archivo), ...]} en el orden de la web."""
    w = seo_woo.conectar_woo()
    return {p["sku"]: [(i["id"], os.path.basename(i["src"])) for i in p["images"]]
            for p in seo_woo.descargar_productos(w) if p.get("sku")}


def plan():
    filas = list(csv.DictReader(open(PROPUESTA, encoding="utf-8")))
    gal = galeria_web()
    registros, dudas = [], []
    hechos = set()
    for f in filas:
        sku = f["SKU KM propuesto"].strip()
        if not sku or sku in hechos or f["Fotos aptas"] != "Sí" or not f["Mejor foto"]:
            continue
        hechos.add(sku)
        carpeta = os.path.join(RAW_PROVEEDOR, f["Mejor foto"].split("/")[0])
        web = gal.get(sku, [])
        for n in (1, 2, 3):
            km = os.path.join(GENERADAS, f"{sku}_{n}.webp")
            if not os.path.exists(km):
                continue
            media = next((mid for mid, nom in web if re.match(rf"{re.escape(sku)}_{n}(-\d+)?\.webp$", nom)), None)
            if n == 1:
                raw = os.path.join(RAW_PROVEEDOR, f["Mejor foto"])
                err = float(np.abs(_huella_raw(raw, sku) - _huella(Image.open(km).convert("RGB"))).mean()) \
                    if os.path.exists(raw) else 1.0
            else:
                err, raw = mejor_raw(km, carpeta, sku)
            if raw and err <= UMBRAL:
                registros.append({"sku": sku, "posicion": n, "raw": "proveedor/" + os.path.relpath(raw, RAW_PROVEEDOR),
                                  "wp_media_id": media, "error": round(err, 4)})
            else:
                dudas.append((sku, n, round(err, 4), raw and os.path.relpath(raw, RAW_PROVEEDOR)))
    return registros, dudas


def main():
    if "--nas" in sys.argv:
        subir_nas()
        return
    aplicar = "--aplicar" in sys.argv
    registros, dudas = plan()
    print(f"{'APLICANDO' if aplicar else 'SIMULACIÓN'} · {len(registros)} imágenes con su RAW identificada, "
          f"{len(dudas)} sin identificar")
    for r in registros[:8]:
        print("  ", r)
    for d in dudas:
        print("   ❓", d)
    sin_media = [r for r in registros if not r["wp_media_id"]]
    print(f"   (sin foto en la web todavía: {len(sin_media)})")
    if not aplicar:
        return
    with engine.begin() as c:
        asegurar_tabla(c)
        for r in registros:
            c.execute(text("""INSERT INTO imagenes_raw (sku, posicion, raw, wp_media_id, origen)
                              VALUES (:sku, :posicion, :raw, :wp_media_id, 'proveedor')
                              ON CONFLICT (sku, raw) DO UPDATE SET posicion = EXCLUDED.posicion,
                                  wp_media_id = COALESCE(EXCLUDED.wp_media_id, imagenes_raw.wp_media_id), actualizado = NOW()"""),
                      {k: r[k] for k in ("sku", "posicion", "raw", "wp_media_id")})
    print(f"✅ {len(registros)} registros guardados en imagenes_raw")


if __name__ == "__main__":
    main()
