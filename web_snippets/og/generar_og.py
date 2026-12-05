"""Imagen para compartir la portada (og:image 1200x630) a partir de un banner de temporada.

Uso:  .venv/bin/python web_snippets/og/generar_og.py BANNER.webp salida.jpg
Luego subirla a WordPress (Medios) y poner su ID en km_tema_og_imagen() de web_snippets/km_temas.php.
Diseño: franja de bastón de caramelo arriba, el banner a lo ancho, y abajo "kmlentes.pe · Envío gratis
de lentes a todo el Perú" sobre el azul del banner (Navidad 2026, 5-dic). Para otra temporada, cambiar
los colores de la franja superior y la línea verde.
"""
import os
import sys

from PIL import Image, ImageDraw, ImageFont

RAIZ = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
FUENTE_TITULO = os.path.join(RAIZ, "videos/assets/fonts/BerkshireSwash-Regular.ttf")
FUENTE_TEXTO = os.path.join(RAIZ, "videos/assets/fonts/Montserrat-VF.ttf")
W, H = 1200, 630


def generar(banner, salida, texto="Envío gratis de lentes a todo el Perú"):
    b = Image.open(banner).convert("RGB")
    fondo = b.getpixel((int(b.width * 0.6), b.height - 24))  # color de fondo del banner
    lienzo = Image.new("RGB", (W, H), fondo)
    d = ImageDraw.Draw(lienzo)
    d.rectangle((0, 0, W, 30), fill=(196, 30, 45))
    for x in range(-40, W + 40, 28):
        d.polygon([(x, 30), (x + 10, 30), (x + 40, 0), (x + 30, 0)], fill=(236, 236, 236))
    bh, y = int(b.height * W / b.width), 30
    lienzo.paste(b.resize((W, bh), Image.LANCZOS), (0, y))
    d.line((0, y + bh, W, y + bh), fill=(32, 120, 60), width=4)
    f1 = ImageFont.truetype(FUENTE_TITULO, 54)
    f2 = ImageFont.truetype(FUENTE_TEXTO, 31)
    try:
        f2.set_variation_by_name("SemiBold")
    except Exception:
        pass
    t1 = "kmlentes.pe"
    zona = y + bh + 4
    yc = zona + (H - zona) / 2
    w1, w2, sep = d.textlength(t1, font=f1), d.textlength(texto, font=f2), 44
    x = (W - (w1 + sep + w2)) / 2
    d.text((x, yc), t1, font=f1, fill=(255, 255, 255), anchor="lm")
    d.ellipse((x + w1 + sep / 2 - 6, yc - 6, x + w1 + sep / 2 + 6, yc + 6), fill=(220, 40, 40))
    d.text((x + w1 + sep, yc + 3), texto, font=f2, fill=(255, 236, 200), anchor="lm")
    lienzo.save(salida, quality=86, optimize=True, progressive=True)
    return salida


if __name__ == "__main__":
    print(generar(sys.argv[1], sys.argv[2]))
