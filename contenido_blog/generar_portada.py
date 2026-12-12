"""Imagen destacada de artículos del blog (1200x630), estilo de las portadas existentes.

Uso (desde Python):  generar(titulo_lineas, etiqueta, fotos, salida, color_etiqueta=None)
  - titulo_lineas: lista de 2–4 líneas del título.
  - fotos: 4 rutas de imágenes (se recortan al centro).
"""
import os

from PIL import Image, ImageDraw, ImageFont, ImageOps

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FUENTE = os.path.join(RAIZ, "videos/assets/fonts/Montserrat-VF.ttf")
FONDO, TURQUESA, LINEA, OSCURO = (13, 39, 56), (78, 196, 184), (29, 154, 160), (8, 38, 48)
W, H = 1200, 630


def _fuente(tam, peso):
    f = ImageFont.truetype(FUENTE, tam)
    try:
        f.set_variation_by_name(peso)
    except Exception:
        pass
    return f


def _redondear(im, r):
    m = Image.new("L", im.size, 0)
    ImageDraw.Draw(m).rounded_rectangle((0, 0, im.width, im.height), r, fill=255)
    out = Image.new("RGBA", im.size)
    out.paste(im, (0, 0), m)
    return out


def generar(titulo_lineas, etiqueta, fotos, salida, logo, color_etiqueta=None):
    lienzo = Image.new("RGB", (W, H), FONDO)
    d = ImageDraw.Draw(lienzo)
    # Etiqueta
    fe = _fuente(22, "Bold")
    tw = d.textlength(etiqueta, font=fe)
    d.rounded_rectangle((60, 70, 60 + tw + 44, 112), 21, fill=color_etiqueta or TURQUESA)
    d.text((82, 91), etiqueta, font=fe, fill=OSCURO if not color_etiqueta else (255, 255, 255), anchor="lm")
    # Título
    ft = _fuente(52, "Bold")
    y = 150
    for linea in titulo_lineas:
        d.text((60, y), linea, font=ft, fill=(255, 255, 255))
        y += 64
    d.rectangle((60, y + 18, 140, y + 24), fill=LINEA)
    # Logo y marca
    caja = Image.new("RGB", (84, 84), (242, 255, 255))
    lg = Image.open(logo).convert("RGBA")
    lg.thumbnail((74, 74))
    caja.paste(lg, ((84 - lg.width) // 2, (84 - lg.height) // 2), lg)
    lienzo.paste(_redondear(caja, 12), (60, 510), _redondear(caja, 12))
    d.text((160, 540), "KM Lentes", font=_fuente(28, "Bold"), fill=(255, 255, 255), anchor="lm")
    d.text((160, 574), "kmlentes.pe · Envíos a todo el Perú", font=_fuente(20, "Medium"), fill=(200, 222, 228), anchor="lm")
    # Grilla de 4 fotos
    tw_, th_, gap, x0, y0 = 262, 288, 18, 640, 18
    for i, f in enumerate(fotos[:4]):
        im = ImageOps.fit(Image.open(f).convert("RGB"), (tw_, th_), Image.LANCZOS, centering=(0.5, 0.42))
        im = _redondear(im, 18)
        x = x0 + (i % 2) * (tw_ + gap)
        yy = y0 + (i // 2) * (th_ + gap)
        lienzo.paste(im, (x, yy), im)
    lienzo.save(salida, quality=88, optimize=True, progressive=True)
    return salida
