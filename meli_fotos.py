"""
📷 Fotos para Mercado Libre de los lentes naturales, a partir de las fotos originales (RAW) del panel.

  python meli_fotos.py SKU [SKU ...]   → genera ~/mercadolibre/fotos/<SKU>/01.jpg, 02.jpg, …
  python meli_fotos.py --hoja SKU ...  → además arma una hoja de muestra (hoja.jpg) para revisar

Orden de las fotos (decisión del usuario, 18-dic-2026):
  1. El lente solo sobre fondo blanco puro: se recorta el círculo del lente que traen las fotos del proveedor.
  2. La caja o empaque sobre fondo blanco, si hay alguna foto así.
  3+. Fotos de ojos/modelos SIN texto ni logos encima, de al menos 500 px.
Todas en JPG, 1200×1200 (las de modelo se centran sobre blanco sin deformarlas).

Claude (Haiku) clasifica cada foto y ubica el lente; OpenCV ajusta el círculo exacto.
El análisis queda guardado en la tabla meli_fotos_analisis para no repetirlo.
"""
import json
import os
import re
import subprocess
import sys
import tempfile

import cv2
import numpy as np
from dotenv import load_dotenv
from PIL import Image, ImageDraw, ImageFilter, ImageOps

RAIZ = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(RAIZ, ".env"))
sys.path[:0] = [RAIZ, os.path.join(RAIZ, "recurrente")]

from sqlalchemy import text  # noqa: E402
from database import engine  # noqa: E402

CLAUDE = os.path.expanduser("~/.local/bin/claude")
BIBLIOTECAS = {"proveedor": "/home/panel-control/catalogo_proveedor",
               "presentacion": "/home/panel-control/biblioteca_presentaciones"}
SALIDA = os.path.expanduser("~/mercadolibre/fotos")
LADO = 1200
MAX_FOTOS = 10

# Lentes cuya foto del lente trae marca de agua (Meet/FreshLady/MEETONE): no se usa el lente; la principal es
# el collage solo con el ojo, recortado de una foto con texto evitando el texto. {sku: (fin del raw, (x0, y0, x1, y1))}
# (18-dic-2026, revisado a mano)
RECORTES_SIN_MARCA = {
    "NL066J": ("image11.png", (0, 0, 960, 960)),
    "NL172": ("image59.jpeg", (160, 0, 640, 480)),
    "NL152B": ("image11.jpeg", (90, 0, 630, 540)),
    "NL231B": ("01_regular.jpg", (190, 190, 650, 590)),
    "NL201D": (None, None),          # tiene fotos de ojo limpias: solo se quita el lente
}

PROMPT = """Mira estas fotos de un lente de contacto de color (producto para vender en Mercado Libre):
{lista}

Para CADA foto responde con:
- "tipo": "lente" si muestra el lente de contacto suelto (círculo del lente, aunque sea un recuadro pequeño encima de otra foto),
  "caja" si muestra la caja/empaque/blíster/frasco del producto, "ojo" si es un primer plano de ojo, "modelo" si es una
  persona/rostro, "otro" si no es nada de eso.
- "texto": true si tiene texto, logo, marca de agua, nombre del color, medidas o @usuario agregados ENCIMA de la foto
  (no cuenta lo impreso en la propia caja).
- "fondo_blanco": true solo si el fondo es blanco o casi blanco liso.
- "lente": si en la foto aparece el lente suelto (el círculo con el dibujo del iris, NO un ojo puesto), su recuadro
  [x0, y0, x1, y1] en fracciones de 0 a 1 del ancho y alto de la imagen; si no aparece, null. Si hay dos lentes, el más grande.

Responde SOLO un JSON: {{"fotos": [{{"n": 1, "tipo": "...", "texto": false, "fondo_blanco": false, "lente": null}}, ...]}}"""


def crear_tabla():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS meli_fotos_analisis (
            raw TEXT PRIMARY KEY, tipo TEXT, texto BOOLEAN, fondo_blanco BOOLEAN, lente JSONB,
            ancho INTEGER, alto INTEGER, actualizado TIMESTAMP DEFAULT NOW())"""))


def ruta_raw(rel):
    pre, resto = rel.split("/", 1)
    return os.path.join(BIBLIOTECAS[pre], resto)


def raws_de(sku):
    base = re.sub(r"-\d{4}$", "", sku)
    with engine.connect() as c:
        filas = c.execute(text("SELECT raw FROM imagenes_raw WHERE sku = :s ORDER BY posicion, id"), {"s": base}).fetchall()
    vistos, out = set(), []
    for (r,) in filas:
        if r not in vistos and os.path.exists(ruta_raw(r)):
            vistos.add(r)
            out.append(r)
    return out


def abrir(rel):
    im = Image.open(ruta_raw(rel))
    im = ImageOps.exif_transpose(im)
    if im.mode in ("RGBA", "LA", "P"):
        im = im.convert("RGBA")
        fondo = Image.new("RGB", im.size, "white")
        fondo.paste(im, mask=im.split()[-1])
        return fondo
    return im.convert("RGB")


def analizar(raws):
    """{raw: {tipo, texto, fondo_blanco, lente, ancho, alto}} — usa lo guardado y pide a Haiku lo que falta."""
    with engine.connect() as c:
        hechos = {f.raw: dict(f._mapping) for f in c.execute(
            text("SELECT * FROM meli_fotos_analisis WHERE raw = ANY(:r)"), {"r": raws})}
    falta = [r for r in raws if r not in hechos]
    if falta:
        with tempfile.TemporaryDirectory(prefix="mlfotos_") as tmp:
            rutas, tam = [], []
            for i, r in enumerate(falta, 1):
                im = abrir(r)
                tam.append(im.size)
                im.thumbnail((1000, 1000))
                p = os.path.join(tmp, f"foto{i}.jpg")
                im.save(p, quality=90)
                rutas.append(p)
            lista = "\n".join(f"{i}. {p}" for i, p in enumerate(rutas, 1))
            r = subprocess.run([CLAUDE, "-p", PROMPT.format(lista=lista), "--model", "haiku", "--output-format", "json",
                                "--tools", "Read", "--allowedTools", "Read"],
                               capture_output=True, text=True, timeout=300, cwd=tmp)
        if r.returncode != 0:
            raise RuntimeError(f"claude falló: {(r.stderr or r.stdout)[-300:]}")
        res = json.loads(r.stdout).get("result", "")
        m = re.search(r"\{.*\}", res, re.S)
        datos = {f["n"]: f for f in json.loads(m.group(0))["fotos"]} if m else {}
        with engine.begin() as c:
            for i, rel in enumerate(falta, 1):
                f = datos.get(i, {"tipo": "otro", "texto": True})
                d = {"raw": rel, "tipo": f.get("tipo"), "texto": bool(f.get("texto")),
                     "fondo_blanco": bool(f.get("fondo_blanco")), "lente": json.dumps(f.get("lente")),
                     "ancho": tam[i - 1][0], "alto": tam[i - 1][1]}
                c.execute(text("""INSERT INTO meli_fotos_analisis (raw, tipo, texto, fondo_blanco, lente, ancho, alto)
                                  VALUES (:raw, :tipo, :texto, :fondo_blanco, CAST(:lente AS JSONB), :ancho, :alto)
                                  ON CONFLICT (raw) DO UPDATE SET tipo = :tipo, texto = :texto, fondo_blanco = :fondo_blanco,
                                  lente = CAST(:lente AS JSONB), ancho = :ancho, alto = :alto, actualizado = NOW()"""), d)
                d["lente"] = f.get("lente")
                hechos[rel] = d
    return hechos


# ------------------------------------------------------------------------------------------------
def circulo_lente(im, caja):
    """Círculo (cx, cy, r) en píxeles dentro del recuadro aproximado que dio Haiku."""
    w, h = im.size
    x0, y0, x1, y1 = caja
    x0, x1 = sorted((max(0, x0), min(1, x1)))
    y0, y1 = sorted((max(0, y0), min(1, y1)))
    bw, bh = (x1 - x0) * w, (y1 - y0) * h
    if bw < 40 or bh < 40:
        return None
    cx0, cy0 = (x0 + x1) / 2 * w, (y0 + y1) / 2 * h
    r0 = min(bw, bh) / 2
    # zona de búsqueda un 25 % más grande que el recuadro
    m = r0 * 1.25
    ax, ay = int(max(0, cx0 - m)), int(max(0, cy0 - m))
    bx, by = int(min(w, cx0 + m)), int(min(h, cy0 + m))
    gris = cv2.cvtColor(np.array(im.crop((ax, ay, bx, by))), cv2.COLOR_RGB2GRAY)
    gris = cv2.medianBlur(gris, 5)
    cs = cv2.HoughCircles(gris, cv2.HOUGH_GRADIENT, dp=1.2, minDist=r0, param1=120, param2=30,
                          minRadius=int(r0 * 0.7), maxRadius=int(r0 * 1.3))
    if cs is not None:
        # el más cercano al centro esperado
        mejor = min(cs[0], key=lambda c: (c[0] + ax - cx0) ** 2 + (c[1] + ay - cy0) ** 2)
        cx, cy, r = mejor[0] + ax, mejor[1] + ay, mejor[2]
        if abs(cx - cx0) < r0 * 0.35 and abs(cy - cy0) < r0 * 0.35:
            return float(cx), float(cy), float(r)
    return cx0, cy0, r0


def foto_lente(im, circ):
    cx, cy, r = circ
    r *= 0.97                                            # deja fuera el borde/sombra del recuadro
    caja = (int(cx - r), int(cy - r), int(cx + r), int(cy + r))
    lente = im.crop(caja)
    d = int(LADO * 0.82)
    lente = lente.resize((d, d), Image.LANCZOS)
    mascara = Image.new("L", (d * 4, d * 4), 0)
    ImageDraw.Draw(mascara).ellipse((0, 0, d * 4 - 1, d * 4 - 1), fill=255)
    mascara = mascara.resize((d, d), Image.LANCZOS).filter(ImageFilter.GaussianBlur(1.2))
    lienzo = Image.new("RGB", (LADO, LADO), "white")
    lienzo.paste(lente, ((LADO - d) // 2, (LADO - d) // 2), mascara)
    return lienzo, 2 * r


def _recorte_cubre(im, ancho, alto, centro=None):
    """Recorta im para llenar ancho×alto (como object-fit: cover), centrado en `centro` (0–1)."""
    w, h = im.size
    esc = max(ancho / w, alto / h)
    nw, nh = int(w * esc + 0.5), int(h * esc + 0.5)
    im = im.resize((nw, nh), Image.LANCZOS)
    fx, fy = centro or (0.5, 0.45)
    x = int(min(max(fx * nw - ancho / 2, 0), nw - ancho))
    y = int(min(max(fy * nh - alto / 2, 0), nh - alto))
    return im.crop((x, y, x + ancho, y + alto))


def _redondear(im, radio):
    m = Image.new("L", (im.width * 3, im.height * 3), 0)
    ImageDraw.Draw(m).rounded_rectangle((0, 0, m.width - 1, m.height - 1), radio * 3, fill=255)
    return m.resize(im.size, Image.LANCZOS)


def collage(ojo, lente_im=None, circ=None, tipo_ojo="ojo"):
    """Foto principal (decisión del usuario, 18-dic): fondo blanco, el ojo con el lente puesto en grande
    y el lente suelto en un círculo abajo a la derecha. Sin texto."""
    lienzo = Image.new("RGB", (LADO, LADO), "white")
    m = 40
    centro = None
    if tipo_ojo == "modelo":
        try:
            import generar_imagenes as gi
            centro = gi.centro_ojos(ojo)
        except Exception:
            centro = None
    if lente_im is None:
        foto = _recorte_cubre(ojo, LADO - 2 * m, LADO - 2 * m, centro)
        lienzo.paste(foto, (m, m), _redondear(foto, 28))
        return lienzo
    # el ojo ocupa todo el cuadro y se corre un poco hacia arriba para que el lente no tape los ojos
    foto = _recorte_cubre(ojo, LADO - 2 * m, LADO - 2 * m, (centro[0], centro[1] + 0.08) if centro else (0.5, 0.42))
    lienzo.paste(foto, (m, m), _redondear(foto, 28))
    # lente: círculo con aro blanco y sombra suave en la esquina inferior derecha
    d = 400
    cx, cy, r = circ
    r *= 0.97
    lente = lente_im.crop((int(cx - r), int(cy - r), int(cx + r), int(cy + r))).resize((d, d), Image.LANCZOS)
    mask = Image.new("L", (d * 4, d * 4), 0)
    ImageDraw.Draw(mask).ellipse((0, 0, d * 4 - 1, d * 4 - 1), fill=255)
    mask = mask.resize((d, d), Image.LANCZOS)
    aro = 14
    x, y = LADO - m - d - 36, LADO - m - d - 36
    sombra = Image.new("L", (LADO, LADO), 0)
    ImageDraw.Draw(sombra).ellipse((x - aro, y - aro + 8, x + d + aro, y + d + aro + 8), fill=70)
    lienzo.paste((0, 0, 0), (0, 0), sombra.filter(ImageFilter.GaussianBlur(14)))
    ImageDraw.Draw(lienzo).ellipse((x - aro, y - aro, x + d + aro, y + d + aro), fill="white")
    lienzo.paste(lente, (x, y), mask)
    return lienzo


def recortar_blanco(im, umbral=235):
    a = np.array(im.convert("L"))
    ys, xs = np.where(a < umbral)
    if len(xs) < 50:
        return im
    pad = 10
    return im.crop((max(0, xs.min() - pad), max(0, ys.min() - pad),
                    min(im.width, xs.max() + pad), min(im.height, ys.max() + pad)))


def cuadrada(im, ocupacion=0.92):
    lado = LADO
    im = im.copy()
    esc = (lado * ocupacion) / max(im.size)
    im = im.resize((max(1, int(im.width * esc)), max(1, int(im.height * esc))), Image.LANCZOS)
    lienzo = Image.new("RGB", (lado, lado), "white")
    lienzo.paste(im, ((lado - im.width) // 2, (lado - im.height) // 2))
    return lienzo


def generar(sku):
    """Devuelve (lista de rutas jpg, notas)."""
    raws = raws_de(sku)
    notas = []
    if not raws:
        return [], ["sin fotos originales"]
    info = analizar(raws)
    salidas = []

    # lente suelto: el recorte más grande disponible
    cands = []
    for rel in raws:
        f = info[rel]
        if f.get("lente"):
            im = abrir(rel)
            circ = circulo_lente(im, f["lente"])
            if circ:
                cands.append((circ[2], rel, im, circ))
    lente = None
    base = re.sub(r"-\d{4}$", "", sku)
    if base in RECORTES_SIN_MARCA:
        cands = []
        notas.append("lente con marca de agua: no se usa")
    if cands:
        cands.sort(key=lambda c: -c[0])
        lente = cands[0]
        if 2 * lente[0] < 300:
            notas.append(f"lente recortado pequeño ({int(2 * lente[0])} px): puede verse borroso")
    else:
        notas.append("no se encontró el lente suelto en ninguna foto")

    # fotos de ojo/modelo sin texto (primero los primeros planos de ojo)
    limpias = [rel for rel in raws if info[rel]["tipo"] in ("ojo", "modelo") and not info[rel]["texto"]
               and min(info[rel]["ancho"], info[rel]["alto"]) >= 500]
    limpias.sort(key=lambda r: info[r]["tipo"] != "ojo")
    recorte = None
    fin, caja = RECORTES_SIN_MARCA.get(base, (None, None))
    if fin and not limpias:
        rel = next((r for r in raws if r.endswith(fin)), None)
        if rel:
            recorte = abrir(rel).crop(caja)

    # 1) principal: collage ojo + lente sobre blanco; sin ojo, el lente solo; sin lente, el ojo solo
    if limpias:
        rel_ojo = limpias[0]
        if lente:
            salidas.append(("collage", collage(abrir(rel_ojo), lente[2], lente[3], info[rel_ojo]["tipo"]), rel_ojo))
        else:
            salidas.append(("collage", collage(abrir(rel_ojo), tipo_ojo=info[rel_ojo]["tipo"]), rel_ojo))
    elif recorte is not None:
        salidas.append(("collage", collage(recorte, tipo_ojo="ojo"), fin))
    elif lente:
        salidas.append(("lente", foto_lente(lente[2], lente[3])[0], lente[1]))

    # 2) caja sobre fondo blanco
    for rel in raws:
        f = info[rel]
        if f["tipo"] == "caja" and f["fondo_blanco"] and min(f["ancho"], f["alto"]) >= 400:
            salidas.append(("caja", cuadrada(recortar_blanco(abrir(rel))), rel))
            break

    # 3) el lente solo en grande (si la principal fue el collage)
    if lente and salidas and salidas[0][0] == "collage":
        salidas.append(("lente", foto_lente(lente[2], lente[3])[0], lente[1]))

    # 4+) ojos/modelos sin texto
    for rel in limpias:
        salidas.append(("modelo", cuadrada(abrir(rel), 1.0), rel))
    descartes = [r for r in raws if info[r]["texto"] and info[r]["tipo"] in ("ojo", "modelo")]
    if descartes:
        notas.append(f"{len(descartes)} foto(s) de modelo descartadas por tener texto/logo")

    carpeta = os.path.join(SALIDA, sku)
    os.makedirs(carpeta, exist_ok=True)
    for f in os.listdir(carpeta):
        if re.fullmatch(r"\d\d\.jpg", f):
            os.remove(os.path.join(carpeta, f))
    rutas = []
    for i, (tipo, im, rel) in enumerate(salidas[:MAX_FOTOS], 1):
        p = os.path.join(carpeta, f"{i:02d}.jpg")
        im.save(p, "JPEG", quality=92)
        rutas.append(p)
    with open(os.path.join(carpeta, "origen.json"), "w") as fh:
        json.dump([{"foto": f"{i:02d}.jpg", "tipo": t, "raw": r} for i, (t, _, r) in enumerate(salidas[:MAX_FOTOS], 1)],
                  fh, indent=1, ensure_ascii=False)
    return rutas, notas


def hoja(skus, destino):
    filas = []
    for s in skus:
        fotos = sorted(os.path.join(SALIDA, s, f) for f in os.listdir(os.path.join(SALIDA, s)) if f.endswith(".jpg"))
        filas.append((s, fotos))
    T, cols = 260, max([len(f) for _, f in filas] + [1])
    img = Image.new("RGB", (cols * T + 120, len(filas) * (T + 6)), (235, 235, 235))
    d = ImageDraw.Draw(img)
    for y, (s, fotos) in enumerate(filas):
        d.text((6, y * (T + 6) + T // 2), s, fill="black")
        for x, p in enumerate(fotos):
            im = Image.open(p)
            im.thumbnail((T - 6, T - 6))
            img.paste(im, (120 + x * T, y * (T + 6)))
    img.save(destino, quality=88)


if __name__ == "__main__":
    crear_tabla()
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    for s in args:
        try:
            rutas, notas = generar(s)
            print(f"{s}: {len(rutas)} fotos" + (f" · {'; '.join(notas)}" if notas else ""))
        except Exception as e:
            print(f"{s}: ERROR {e}")
    if "--hoja" in sys.argv:
        hoja([s for s in args if os.path.isdir(os.path.join(SALIDA, s))], os.path.join(SALIDA, "hoja.jpg"))
        print("hoja:", os.path.join(SALIDA, "hoja.jpg"))
