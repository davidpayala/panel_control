"""
🔎 Búsqueda diaria de fotos RAW (cron 00:30): completa poco a poco la biblioteca de RAW de las fotos de
kmlentes.pe que todavía no la tienen, para poder regenerarlas con un diseño nuevo (regenerar_imagenes.py).

Cada noche:
  1. Elige al azar N fotos publicadas (por defecto 5) sin RAW registrada en imagenes_raw y que no se
     buscaron sin éxito en los últimos 30 días.
  2. Las busca en la biblioteca local (las RAW del proveedor: /home/panel-control/catalogo_proveedor).
  3. Si no aparece (o es de baja resolución), búsqueda inversa en Yandex (gratis). Opcional (--con-claude,
     apagado por decisión del usuario 1-dic-2026): le pide a Claude (claude -p con búsqueda web) direcciones de
     fotos de ese producto en internet; prueba también la versión "original" de cada enlace (sin el
     sufijo de miniatura) y las imágenes de las páginas que devuelve.
  4. Cada candidata se VERIFICA en dos pasos y solo se acepta si pasa ambos:
       · misma foto (puntos ORB + homografía: mismo encuadre, pose y fondo)
       · MISMO COLOR: se alinea sobre la foto publicada y se compara el color del iris de cada ojo
         (ΔE Lab ≤ MAX_DE_OJOS) y el de toda la foto (ΔE ≤ MAX_DE_FOTO). Las marcas usan la misma foto de
         modelo para varios colores de lente: sin esta revisión se colaría otro color.
     Se queda la de mayor resolución.
  5. Guarda la RAW en el servidor y en el Synology (Imagenes/RAW encontradas/<SKU>/), la registra en
     imagenes_raw con el encuadre calculado (centro y zoom) y anota el intento en busqueda_raw.

Uso:
    .venv/bin/python recurrente/buscar_raw.py                 # 5 fotos al azar
    .venv/bin/python recurrente/buscar_raw.py --n 2 --sku NL019B [--sin-web] [--simular]
"""
import hashlib
import html
import io
import json
import os
import pickle
import random
import re
import shlex
import subprocess
import sys
import time
from datetime import datetime
from urllib.parse import urljoin

import cv2
import numpy as np
import requests
from PIL import Image

_raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _raiz not in sys.path:
    sys.path.insert(0, _raiz)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from sqlalchemy import text
from database import engine
import imagenes_producto as ip
import registrar_raw as rr
import seo_woo

CLAUDE = os.path.expanduser("~/.local/bin/claude")
RAW_PROVEEDOR = "/home/panel-control/catalogo_proveedor"
BIB_PRESENTACIONES = "/home/panel-control/biblioteca_presentaciones"   # importar_presentaciones.py
BIBLIOTECAS = [("proveedor", RAW_PROVEEDOR), ("presentacion", BIB_PRESENTACIONES)]
ENCONTRADAS = "/home/panel-control/imagenes_km/raw_encontradas"
CACHE_ORB = "/home/panel-control/imagenes_km/cache_orb_proveedor.pkl"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}
MIN_INLIERS = 35
MAX_DE_OJOS = 5.0           # color medio del iris (ΔE Lab): mismo color de lente
MAX_DE_IRIS_PX = 7.0        # diferencia píxel a píxel dentro del iris (mediana ΔE): mismo dibujo y color
MIN_CORR_IRIS = 0.80        # parecido del dibujo del iris (correlación de luminosidad, 1 = idéntico)
MAX_DE_FOTO = 5.0           # diferencia de color típica (mediana) en toda la foto
MIN_FRAC_COLOR = 0.80       # fracción de TODA la foto alineada con el mismo color (ΔE < 10): descarta collages,
                            # coincidencias parciales y la misma foto con otro color de lente
MIN_COBERTURA = 0.70        # la RAW debe cubrir al menos este tanto de nuestra foto (no solo un recorte)
# calibrado el 1-dic-2026 con 23 casos revisados a ojo: las 5 malas quedan ≤0.70 / cobertura 0.62; las buenas ≥0.80
MIN_PUNTOS_OK = 60          # puntos en común mínimos para aceptar
BUENA_RES = 1200            # lado menor a partir del cual una RAW local ya se considera suficiente

SQL = """CREATE TABLE IF NOT EXISTS busqueda_raw (
    id SERIAL PRIMARY KEY, fecha TIMESTAMP DEFAULT NOW(), sku VARCHAR(50), wp_media_id INTEGER, img_src TEXT,
    resultado VARCHAR(20), raw TEXT, ancho INTEGER, alto INTEGER, inliers INTEGER, detalle TEXT)"""


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


# ------------------------------------------------------------------------------------------
# Comparación de imágenes
# ------------------------------------------------------------------------------------------
ORB = cv2.ORB_create(nfeatures=2500)


def _gris(im, lado=1000):
    w, h = im.size
    esc = min(1.0, lado / max(w, h))
    g = cv2.cvtColor(np.asarray(im.convert("RGB").resize((max(1, int(w * esc)), max(1, int(h * esc))))), cv2.COLOR_RGB2GRAY)
    return g, esc


def rasgos_objetivo(im_web):
    """Puntos de la foto publicada, solo dentro de la foto (sin marco, título ni recuadro del código)."""
    g, esc = _gris(im_web, 1000)
    h, w = g.shape
    mascara = np.zeros_like(g)
    b = int(w * 0.03)
    mascara[b:h - b, b:w - b] = 255
    mascara[: int(h * 0.12), int(w * 0.2): int(w * 0.8)] = 0          # título
    mascara[int(h * 0.90):, : int(w * 0.35)] = 0                      # código
    kp, des = ORB.detectAndCompute(g, mascara)
    return {"pts": np.float32([k.pt for k in kp]) / esc if kp else None, "des": des, "tam": im_web.size}


def rasgos(im, lado=1000):
    g, esc = _gris(im, lado)
    kp, des = ORB.detectAndCompute(g, None)
    return {"pts": np.float32([k.pt for k in kp]) / esc if kp else None, "des": des, "tam": im.size}


def comparar(obj, cand):
    """(inliers, homografía obj→cand) o (0, None)."""
    if obj["des"] is None or cand["des"] is None or len(obj["des"]) < 10 or len(cand["des"]) < 10:
        return 0, None
    pares = cv2.BFMatcher(cv2.NORM_HAMMING).knnMatch(obj["des"], cand["des"], k=2)
    buenos = [m for m, *n in pares if n and m.distance < 0.75 * n[0].distance]
    if len(buenos) < max(MIN_INLIERS, MIN_PUNTOS_OK):
        return 0, None
    a = np.float32([obj["pts"][m.queryIdx] for m in buenos])
    b = np.float32([cand["pts"][m.trainIdx] for m in buenos])
    H, inl = cv2.findHomography(a, b, cv2.RANSAC, 6.0)
    if H is None:
        return 0, None
    n = int(inl.sum())
    if n < MIN_PUNTOS_OK:
        return 0, None
    # descarta deformaciones absurdas (la foto publicada es un recorte escalado de la RAW)
    sx, sy = np.hypot(H[0, 0], H[1, 0]), np.hypot(H[0, 1], H[1, 1])
    if not (0.1 < sx < 20 and 0.1 < sy < 20 and 0.7 < sx / sy < 1.4) or abs(H[2, 0]) > 1e-3 or abs(H[2, 1]) > 1e-3:
        return 0, None
    return n, H


def _ojos(im):
    """Cajas (x, y, w, h) de los ojos en la foto publicada (Haar); si no hay, None."""
    import generar_imagenes as gi
    g = cv2.equalizeHist(cv2.cvtColor(np.asarray(im), cv2.COLOR_RGB2GRAY))
    W = im.size[0]
    ojos = cv2.CascadeClassifier(os.path.join(gi.MODELOS, "haarcascade_eye.xml")).detectMultiScale(
        g, 1.1, 8, minSize=(int(W * 0.04), int(W * 0.04)))
    if len(ojos):
        return sorted(ojos, key=lambda o: -o[2] * o[3])[:2]
    caras = cv2.CascadeClassifier(os.path.join(gi.MODELOS, "haarcascade_frontalface_default.xml")).detectMultiScale(
        g, 1.1, 6, minSize=(int(W * 0.15), int(W * 0.15)))
    if len(caras):
        x, y, w, h = max(caras, key=lambda c: c[2] * c[3])
        return [(int(x + w * 0.18), int(y + h * 0.28), int(w * 0.28), int(h * 0.2)),
                (int(x + w * 0.54), int(y + h * 0.28), int(w * 0.28), int(h * 0.2))]
    return None


def verificar_color(im_web, im_cand, H):
    """La candidata, alineada sobre la foto publicada, debe tener el MISMO color de ojos (iris) y de foto.
    Devuelve (ok, ΔE ojos, ΔE foto, motivo)."""
    W, Hh = im_web.size
    alineada = cv2.warpPerspective(np.asarray(im_cand.convert("RGB")), np.linalg.inv(H), (W, Hh),
                                   flags=cv2.INTER_AREA, borderValue=(0, 0, 0))
    web = np.asarray(im_web.convert("RGB"))
    valida = cv2.warpPerspective(np.full(im_cand.size[::-1], 255, np.uint8), np.linalg.inv(H), (W, Hh)) > 0
    b = int(W * 0.03)
    zona = np.zeros((Hh, W), bool)
    zona[b:Hh - b, b:W - b] = True
    zona[: int(Hh * 0.12), int(W * 0.2): int(W * 0.8)] = False      # título
    zona[int(Hh * 0.90):, : int(W * 0.35)] = False                  # código
    zona_total = zona.copy()
    zona &= valida
    cobertura = float(zona.sum() / max(zona_total.sum(), 1))
    if cobertura < MIN_COBERTURA:
        return False, None, None, f"la RAW solo cubre el {cobertura:.0%} de la foto (recorte de un collage)"
    lab_w = cv2.cvtColor(web, cv2.COLOR_RGB2LAB).astype(np.float32)
    lab_c = cv2.cvtColor(alineada, cv2.COLOR_RGB2LAB).astype(np.float32)
    lab_w[..., 0] *= 100 / 255
    lab_c[..., 0] *= 100 / 255
    de = np.sqrt(((lab_w - lab_c) ** 2).sum(axis=2))
    de_foto = float(np.median(de[zona]))
    # toda la foto debe coincidir en color (no solo un elemento de un collage ni otro color de lente)
    frac_color = float((de[zona] < 10).mean())
    if frac_color < MIN_FRAC_COLOR:
        return False, None, round(de_foto, 2), (f"solo el {frac_color:.0%} de la foto coincide en color: "
                                                 "collage, otra foto u otro color")
    ojos = _ojos(im_web)
    if not ojos:
        return False, None, de_foto, "no se ubicaron los ojos para comparar el color"
    des_ojos, px_ojos, corr_ojos = [], [], []
    for x, y, w, h in ojos:
        # iris: círculo central de la caja del ojo
        yy, xx = np.ogrid[:Hh, :W]
        iris = ((xx - (x + w / 2)) ** 2 + (yy - (y + h / 2)) ** 2 <= (min(w, h) * 0.30) ** 2) & valida
        if iris.sum() < 30:
            continue
        # 1) color medio del iris  2) diferencia píxel a píxel  3) mismo dibujo (correlación de luminosidad)
        mw, mc = lab_w[iris].mean(axis=0), lab_c[iris].mean(axis=0)
        des_ojos.append(float(np.sqrt(((mw - mc) ** 2).sum())))
        px_ojos.append(float(np.median(de[iris])))
        a = cv2.GaussianBlur(lab_w[..., 0], (3, 3), 0)[iris]
        b = cv2.GaussianBlur(lab_c[..., 0], (3, 3), 0)[iris]
        corr_ojos.append(float(np.corrcoef(a, b)[0, 1]) if a.std() > 1 and b.std() > 1 else 1.0)
    if not des_ojos:
        return False, None, de_foto, "ojos fuera de la candidata"
    de_ojos, de_px, corr = max(des_ojos), max(px_ojos), min(corr_ojos)
    if de_ojos > MAX_DE_OJOS:
        motivo = f"color de ojos distinto (ΔE {de_ojos:.1f})"
    elif de_px > MAX_DE_IRIS_PX:
        motivo = f"el iris no coincide píxel a píxel (ΔE {de_px:.1f}): otro lente u otro color"
    elif corr < MIN_CORR_IRIS:
        motivo = f"el dibujo del lente es distinto (correlación {corr:.2f})"
    elif de_foto > MAX_DE_FOTO:
        motivo = f"colores de la foto distintos (ΔE {de_foto:.1f})"
    else:
        motivo = ""
    return not motivo, f"{de_ojos:.1f}/px {de_px:.1f}/corr {corr:.2f}", round(de_foto, 2), motivo


def encuadre(obj_tam, H, cand_tam):
    """Centro (0–1) y zoom de recortar() que reproducen el encuadre de la foto publicada."""
    W = obj_tam[0]
    k = W / 800
    m = 12 * k                                                    # marco del formato KM
    esquinas = np.float32([[m, m], [W - m, m], [W - m, W - m], [m, W - m]]).reshape(-1, 1, 2)
    p = cv2.perspectiveTransform(esquinas, H).reshape(-1, 2)
    cx, cy = p[:, 0].mean(), p[:, 1].mean()
    lado = (np.linalg.norm(p[1] - p[0]) + np.linalg.norm(p[2] - p[1])) / 2
    w, h = cand_tam
    zoom = max(1.0, min(w, h) / max(lado, 1))
    return round(float(cx / w), 4), round(float(cy / h), 4), round(float(zoom), 3)


# ------------------------------------------------------------------------------------------
# Biblioteca local (RAW del proveedor)
# ------------------------------------------------------------------------------------------
def cache_local():
    cache = {}
    if os.path.exists(CACHE_ORB):
        try:
            cache = pickle.load(open(CACHE_ORB, "rb"))
        except Exception:
            cache = {}
    cambios = False
    for _, base in BIBLIOTECAS:
      for raiz, _, archivos in os.walk(base):
        for a in archivos:
            if not a.lower().endswith((".jpg", ".jpeg", ".png", ".webp")):
                continue
            ruta = os.path.join(raiz, a)
            if ruta in cache:
                continue
            try:
                im = Image.open(ruta)
                cache[ruta] = rasgos(im)
                cambios = True
            except Exception:
                pass
    if cambios:
        pickle.dump(cache, open(CACHE_ORB, "wb"))
    return cache


def raw_rel(ruta):
    """Ruta absoluta de la biblioteca → 'proveedor/...' o 'presentacion/...'."""
    for prefijo, base in BIBLIOTECAS:
        if ruta.startswith(base + os.sep):
            return f"{prefijo}/{os.path.relpath(ruta, base)}"
    raise ValueError(ruta)


_INDICE = {}


def _indice(cache, por_imagen=400):
    """Índice único con una muestra de puntos de cada RAW, para preseleccionar rápido."""
    if _INDICE.get("n") == len(cache):
        return _INDICE
    des, dueno, rutas = [], [], []
    for i, (ruta, c) in enumerate(cache.items()):
        rutas.append(ruta)
        if c["des"] is not None and len(c["des"]):
            d = c["des"][:por_imagen]
            des.append(d)
            dueno.append(np.full(len(d), i, np.int32))
    _INDICE.update(n=len(cache), des=np.vstack(des), dueno=np.concatenate(dueno), rutas=rutas)
    return _INDICE


def preseleccion(obj, cache, cuantos=15):
    """Las RAW con más puntos parecidos a la foto (votación en el índice único)."""
    idx = _indice(cache)
    if obj["des"] is None:
        return []
    votos = np.zeros(len(idx["rutas"]), np.int32)
    bf = cv2.BFMatcher(cv2.NORM_HAMMING)
    bloque = 250000                                 # OpenCV no acepta más de 2^18 filas por vez
    for ini in range(0, len(idx["des"]), bloque):
        for ms in bf.knnMatch(obj["des"], idx["des"][ini:ini + bloque], k=3):
            vistos = set()
            for m in ms:
                if m.distance < 48:
                    d = idx["dueno"][ini + m.trainIdx]
                    if d not in vistos:
                        votos[d] += 1
                        vistos.add(d)
    mejores = np.argsort(-votos)[:cuantos]
    return [idx["rutas"][i] for i in mejores if votos[i] >= 4]


def buscar_local(obj, cache, im_web):
    """Mejor RAW local que coincide en forma Y en color (mismo color de ojos)."""
    coinciden = []
    rutas = preseleccion(obj, cache) if len(cache) > 1500 else list(cache)
    for ruta in rutas:
        n, H = comparar(obj, cache[ruta])
        if n:
            coinciden.append((n, ruta, H))
    for n, ruta, H in sorted(coinciden, key=lambda x: -x[0]):
        ok, de_o, de_f, motivo = verificar_color(im_web, Image.open(ruta), H)
        log(f"   biblioteca: {raw_rel(ruta)} misma foto ({n} puntos) · "
            f"color ojos ΔE {de_o} · foto ΔE {de_f} → {'✅' if ok else '❌ ' + motivo}")
        if ok:
            return n, ruta, H
    return 0, None, None


# ------------------------------------------------------------------------------------------
# Internet
# ------------------------------------------------------------------------------------------
def variantes_url(u):
    """La URL tal cual y su versión 'original' sin sufijos de miniatura (AliExpress, Shopify, WordPress…)."""
    vs = [u]
    for pat, rep in [(r"(\.(?:jpe?g|png|webp))_\d+x\d+[^/]*$", r"\1"),         # AliExpress  .jpg_640x640.jpg
                     (r"_(?:\d+x\d*|\d*x\d+)(?:_crop_\w+)?(\.\w+)(\?.*)?$", r"\1"),  # Shopify _600x.jpg
                     (r"-\d+x\d+(\.\w+)$", r"\1"),                                # WordPress -300x300.jpg
                     (r"/(?:thumb|thumbnail|small|medium)/", "/")]:
        n = re.sub(pat, rep, u)
        if n != u and n not in vs:
            vs.insert(0, n)
    return vs


def imagenes_de_pagina(url):
    try:
        r = requests.get(url, headers=UA, timeout=25)
        if "image" in r.headers.get("content-type", ""):
            return [url]
        t = r.text
    except Exception:
        return []
    srcs = re.findall(r'(?:property="og:image"\s+content|content)="([^"]+\.(?:jpe?g|png|webp)[^"]*)"', t)
    srcs += re.findall(r'(?:src|data-src|data-zoom-image|data-large_image|href)="([^"]+\.(?:jpe?g|png|webp)[^"]*)"', t)
    return list(dict.fromkeys(urljoin(url, html.unescape(s)) for s in srcs))[:40]


def pedir_urls(prod, img_src, ruta_img):
    marca = ", ".join(b["name"] for b in prod.get("brands", [])) or ""
    prompt = f"""Necesito encontrar en internet la foto ORIGINAL de la imagen que está en {ruta_img}
(míralo con la herramienta Read). Es nuestra foto de un lente de contacto de color: le pusimos encima un marco
azul, un título blanco con el nombre y un recuadro con nuestro código. La foto original NO tiene eso, y la
quiero en la MAYOR resolución posible.

Producto: {html.unescape(prod['name'])} · Marca: {marca}

Pasos:
1. Mira la imagen: anota marcas de agua, logos, códigos (ej. "D13"), caja del producto, estilo de la modelo.
2. Haz AL MENOS 8 búsquedas distintas: marca + modelo + color, códigos o textos de la marca de agua,
   nombre en inglés y en chino (美瞳 + marca/modelo), y en tiendas: web oficial de la marca, AliExpress,
   Shopee, Lazada, Amazon, Taobao, Instagram, Pinterest, tiendas de lentes de Latinoamérica.
3. Abre las páginas que parezcan tener esa misma foto y saca las URL directas de las imágenes (jpg/png/webp),
   preferentemente la versión grande (sin sufijos de miniatura).
Importante: tiene que ser EXACTAMENTE la misma foto y el mismo color de lente; otras fotos no sirven
(igual dame las candidatas dudosas, yo las verifico comparando las imágenes).

Responde al final SOLO con un JSON:
{{"imagenes": ["url directa de imagen", ...], "paginas": ["url de página con la foto", ...], "busquedas": ["lo que buscaste", ...]}}
Máximo 30 imágenes y 10 páginas."""
    r = subprocess.run([CLAUDE, "-p", "--model", "sonnet", "--output-format", "json",
                        "--tools", "Read,WebSearch,WebFetch", "--allowedTools", "Read,WebSearch,WebFetch",
                        "--add-dir", os.path.dirname(ruta_img)],
                       input=prompt, capture_output=True, text=True, timeout=1200, cwd=os.path.dirname(ruta_img))
    salida = json.loads(r.stdout or "{}")
    res = salida.get("result", "")
    m = re.search(r"\{.*\}", res, re.S)
    try:
        datos = json.loads(m.group(0)) if m else {}
    except ValueError:
        datos = {}
    if datos.get("busquedas"):
        log("   búsquedas: " + " | ".join(datos["busquedas"])[:600])
    return datos.get("imagenes", []), datos.get("paginas", []), salida.get("total_cost_usd", 0)


def buscar_yandex(img_src):
    """Búsqueda inversa por imagen en Yandex (misma foto en otros sitios/tamaños). [(url, ancho, alto)], mayor primero."""
    from urllib.parse import quote
    try:
        r = requests.get(f"https://yandex.com/images/search?rpt=imageview&url={quote(img_src, safe='')}",
                         headers=UA, timeout=40)
        t = html.unescape(r.text)
    except Exception:
        return []
    if "captcha" in r.url.lower():
        log("   Yandex pidió captcha; se omite")
        return []
    res = {}
    for u, h, w in re.findall(r'"originalImage":\{"url":"([^"]+)","height":(\d+),"width":(\d+)', t):
        u = u.replace("\\/", "/")
        if u.startswith("//"):
            u = "https:" + u
        res[u] = (int(w), int(h))
    return sorted(((u, w, h) for u, (w, h) in res.items()), key=lambda x: -x[1] * x[2])


def probar_urls(urls, obj, im_web, mejor, vistos):
    """Baja cada URL (y su versión original), verifica forma + color y guarda la de mayor resolución."""
    for u in urls:
        for v in variantes_url(u):
            if v in vistos:
                continue
            vistos.add(v)
            try:
                r = requests.get(v, headers=UA, timeout=25)
                if r.status_code != 200 or len(r.content) < 8000:
                    continue
                im = Image.open(io.BytesIO(r.content))
                im.load()
            except Exception:
                continue
            if mejor[3] is not None and im.size[0] * im.size[1] <= mejor[3].size[0] * mejor[3].size[1]:
                continue                                   # no mejora la resolución de la que ya tenemos
            n, H = comparar(obj, rasgos(im))
            if not n:
                continue
            ok, de_o, de_f, motivo = verificar_color(im_web, im, H)
            log(f"   internet: {v[:80]} misma foto ({im.size[0]}×{im.size[1]}, {n} puntos) · color ojos ΔE {de_o}"
                f" · foto ΔE {de_f} → {'✅' if ok else '❌ ' + motivo}")
            if ok:
                mejor = (n, v, H, im, r.content)
                break                                      # esta variante sirve: no probar la miniatura
    return mejor


def buscar_web(obj, prod, img_src, im_web, con_claude=False):
    """1) Yandex (búsqueda inversa, gratis)  2) solo con --con-claude: Claude busca por texto mirando la foto."""
    vistos, mejor, costo = set(), (0, None, None, None, None), 0.0
    yx = buscar_yandex(img_src)
    log(f"   Yandex: {len(yx)} imágenes parecidas")
    mejor = probar_urls([u for u, w, h in yx][:150], obj, im_web, mejor, vistos)
    if mejor[1] or not con_claude:
        return mejor, costo, len(vistos)
    tmp = os.path.join("/tmp", f"buscar_raw_{os.getpid()}")
    os.makedirs(tmp, exist_ok=True)
    ruta_img = os.path.join(tmp, "nuestra_foto.jpg")
    im_web.save(ruta_img, quality=92)
    imgs, paginas, costo = pedir_urls(prod, img_src, ruta_img)
    log(f"   Claude propuso {len(imgs)} imágenes y {len(paginas)} páginas")
    for p in paginas:
        imgs += imagenes_de_pagina(p)
    mejor = probar_urls(list(dict.fromkeys(imgs))[:120], obj, im_web, mejor, vistos)
    return mejor, costo, len(vistos)


# ------------------------------------------------------------------------------------------
# Selección y guardado
# ------------------------------------------------------------------------------------------
def candidatas(n, solo_sku=None):
    w = seo_woo.conectar_woo()
    with engine.begin() as c:
        c.execute(text(SQL))
        rr.asegurar_tabla(c)
        con_raw = {r[0] for r in c.execute(text("SELECT wp_media_id FROM imagenes_raw WHERE wp_media_id IS NOT NULL"))}
        recientes = {r[0] for r in c.execute(text(
            "SELECT wp_media_id FROM busqueda_raw WHERE resultado = 'no' AND fecha > NOW() - INTERVAL '30 days'"))}
    lista = []
    for p in seo_woo.descargar_productos(w):
        cats = " ".join(c["slug"] for c in p["categories"])
        if p["status"] != "publish" or not ("natural" in cats or "fantasia" in cats) or not p.get("sku"):
            continue
        if solo_sku and p["sku"] not in solo_sku:
            continue
        for pos, img in enumerate(p["images"]):
            if img["id"] not in con_raw and img["id"] not in recientes:
                lista.append((p, pos, img))
    random.shuffle(lista)
    elegidas, productos = [], set()
    for p, pos, img in lista:                     # una foto por producto, para repartir
        if p["id"] in productos:
            continue
        productos.add(p["id"])
        elegidas.append((p, pos, img))
        if len(elegidas) == n:
            break
    return elegidas


def guardar(prod, pos, img, raw_rel, centro, zoom, n_inl, tam, resultado, detalle, simular):
    sku = ip.sku_base(prod["sku"])
    log(f"   ✅ {sku} foto {pos + 1}: RAW {tam[0]}×{tam[1]} ({resultado}, {n_inl} puntos) → {raw_rel}")
    if simular:
        return
    ip.registrar_raw(sku, raw_rel, pos + 1, img["id"], centro=centro, zoom=zoom)
    with engine.begin() as c:
        c.execute(text("""INSERT INTO busqueda_raw (sku, wp_media_id, img_src, resultado, raw, ancho, alto, inliers, detalle)
                          VALUES (:s, :m, :u, :r, :raw, :w, :h, :i, :d)"""),
                  {"s": sku, "m": img["id"], "u": img["src"], "r": resultado, "raw": raw_rel,
                   "w": tam[0], "h": tam[1], "i": n_inl, "d": detalle})


SQL_ESTADO = """CREATE TABLE IF NOT EXISTS fotos_web_estado (
    wp_media_id INTEGER PRIMARY KEY, sku VARCHAR(50), producto TEXT, categoria VARCHAR(30),
    posicion INTEGER, src TEXT, actualizado TIMESTAMP DEFAULT NOW())"""


def actualizar_estado_fotos():
    """Copia en el panel la lista de fotos publicadas de lentes (para ver qué falta sin consultar la web)."""
    w = seo_woo.conectar_woo()
    filas = []
    for p in seo_woo.descargar_productos(w):
        cats = " ".join(c["slug"] for c in p["categories"])
        if p["status"] != "publish" or not ("natural" in cats or "fantasia" in cats) or not p.get("sku"):
            continue
        cat = "Fantasía" if "fantasia" in cats else "Natural"
        for pos, img in enumerate(p["images"]):
            filas.append({"m": img["id"], "s": ip.sku_base(p["sku"]), "n": html.unescape(p["name"]), "c": cat,
                          "p": pos + 1, "u": img["src"]})
    with engine.begin() as c:
        c.execute(text(SQL_ESTADO))
        c.execute(text("DELETE FROM fotos_web_estado"))
        if filas:
            c.execute(text("""INSERT INTO fotos_web_estado (wp_media_id, sku, producto, categoria, posicion, src)
                              VALUES (:m, :s, :n, :c, :p, :u) ON CONFLICT (wp_media_id) DO NOTHING"""), filas)
    return len(filas)


def main():
    args = sys.argv[1:]
    n = int(args[args.index("--n") + 1]) if "--n" in args else 5
    solo = set(args[args.index("--sku") + 1].split(",")) if "--sku" in args else None
    sin_web, simular = "--sin-web" in args, "--simular" in args
    log(f"🔎 Búsqueda de RAW · {n} fotos{' (simulación)' if simular else ''}")
    cache = cache_local()
    log(f"   biblioteca local: {len(cache)} RAW (proveedor + presentaciones)")
    resumen, costo_total = {"local": 0, "web": 0, "no": 0}, 0.0
    for prod, pos, img in candidatas(n, solo):
        sku = ip.sku_base(prod["sku"])
        log(f"• {sku} foto {pos + 1}: {img['src'].split('/')[-1]}")
        try:
            im_web = Image.open(io.BytesIO(requests.get(img["src"], headers=UA, timeout=60).content)).convert("RGB")
        except Exception as e:
            log(f"   ⚠️ no se pudo bajar la foto: {e}")
            continue
        obj = rasgos_objetivo(im_web)

        n_loc, ruta_loc, H_loc = buscar_local(obj, cache, im_web)
        tam_loc = Image.open(ruta_loc).size if ruta_loc else (0, 0)

        web = (0, None, None, None, None)
        if not sin_web and (not ruta_loc or min(tam_loc) < BUENA_RES):
            try:
                web, costo, probadas = buscar_web(obj, prod, img["src"], im_web, "--con-claude" in args)
                costo_total += costo
                log(f"   internet: {probadas} imágenes probadas (US$ {costo:.2f})"
                    + (f" → coincide {web[1][:90]} ({web[3].size[0]}×{web[3].size[1]})" if web[1] else " → sin coincidencias"))
            except Exception as e:
                log(f"   ⚠️ búsqueda en internet falló: {str(e)[:150]}")

        if web[1] and (not ruta_loc or web[3].size[0] * web[3].size[1] > tam_loc[0] * tam_loc[1]):
            n_inl, url, H, im, datos = web
            ext = os.path.splitext(url.split("?")[0])[1].lower()
            ext = ext if ext in (".jpg", ".jpeg", ".png", ".webp") else ".jpg"
            nombre = f"{sku}_{img['id']}_{hashlib.md5(url.encode()).hexdigest()[:6]}{ext}"
            local = os.path.join(ENCONTRADAS, sku, nombre)
            if not simular:
                os.makedirs(os.path.dirname(local), exist_ok=True)
                open(local, "wb").write(datos)
                ip._guardar_pendientes(ip._pendientes() + [{"ruta": local, "nas": f"{ip.NAS_IMAGENES}/RAW encontradas/{sku}"}])
            cx, cy, z = encuadre(im_web.size, H, im.size)
            guardar(prod, pos, img, f"encontrada/{sku}/{nombre}", (cx, cy), z, n_inl, im.size, "web", url, simular)
            resumen["web"] += 1
        elif ruta_loc:
            cx, cy, z = encuadre(im_web.size, H_loc, tam_loc)
            guardar(prod, pos, img, raw_rel(ruta_loc), (cx, cy), z, n_loc,
                    tam_loc, "local", "", simular)
            resumen["local"] += 1
        else:
            log("   ❌ no se encontró la RAW")
            resumen["no"] += 1
            if not simular and not sin_web:
                with engine.begin() as c:
                    c.execute(text("INSERT INTO busqueda_raw (sku, wp_media_id, img_src, resultado) VALUES (:s, :m, :u, 'no')"),
                              {"s": sku, "m": img["id"], "u": img["src"]})
    if not simular:
        log(ip.subir_pendientes_nas())
    try:
        actualizar_estado_fotos()
    except Exception as e:
        log(f"⚠️ no se pudo actualizar el estado de fotos del panel: {e}")
    with engine.connect() as c:
        total = c.execute(text("SELECT COUNT(*) FROM imagenes_raw WHERE wp_media_id IS NOT NULL")).scalar()
    log(f"🏁 Encontradas: {resumen['local']} en la biblioteca, {resumen['web']} en internet · sin encontrar: "
        f"{resumen['no']} · costo búsqueda web US$ {costo_total:.2f} · fotos de la web con RAW: {total}")


if __name__ == "__main__":
    main()
