"""Versión navideña de las fichas de categoría (km-cat-*, km-col-*, km-marca-*, km-sub-*).
Toma la imagen publicada, cambia la franja azul marino por roja (manteniendo el texto), pone un borde
nevado, copos y una ramita de acebo. Mismo tamaño que la original -> WordPress genera los mismos
tamaños responsive. Uso: python navidad.py <carpeta_origen> <carpeta_destino>"""
import glob, math, os, random, sys
from PIL import Image, ImageDraw, ImageFilter

NAVY = (13, 43, 69); TEAL = (43, 179, 163)
ROJO_A, ROJO_B = (150, 20, 32), (110, 12, 22)
ORO = (224, 178, 90); VERDE = (23, 96, 63); BLANCO = (255, 255, 255)


def cerca(c, ref, tol=40):
    return sum(abs(a - b) for a, b in zip(c, ref)) < tol


def franja(im):
    """Fila donde empieza la franja (línea turquesa) buscando desde abajo."""
    W, H = im.size
    px = im.load()
    for y in range(H - 1, int(H * .6), -1):
        fila = [px[x, y] for x in range(0, W, max(1, W // 60))]
        if sum(cerca(c, TEAL, 70) for c in fila) > len(fila) * .8:
            while y > 0 and sum(cerca(px[x, y - 1], TEAL, 70) for x in range(0, W, max(1, W // 60))) > len(fila) * .8:
                y -= 1
            return y
    return None


def copo(d, cx, cy, r, color, w):
    for k in range(3):
        a = math.pi / 3 * k
        dx, dy = math.cos(a) * r, math.sin(a) * r
        d.line((cx - dx, cy - dy, cx + dx, cy + dy), fill=color, width=w)
        for s in (-1, 1):  # ramitas
            bx, by = cx + s * dx * .55, cy + s * dy * .55
            for t in (-1, 1):
                b = a + t * math.pi / 4
                d.line((bx, by, bx + s * math.cos(b) * r * .32, by + s * math.sin(b) * r * .32), fill=color, width=max(1, w - 1))


def acebo(d, x, y, s):
    for ang in (-25, 205):
        a = math.radians(ang)
        cx, cy = x + math.cos(a) * s * .9, y + math.sin(a) * s * .55
        hoja = [(cx + math.cos(a) * s * t + math.cos(a + math.pi / 2) * s * .32 * math.sin(math.pi * t) * (1 if i == 0 else -1),
                 cy + math.sin(a) * s * t + math.sin(a + math.pi / 2) * s * .32 * math.sin(math.pi * t) * (1 if i == 0 else -1))
                for i in (0, 1) for t in ([j / 10 for j in range(11)] if i == 0 else [j / 10 for j in range(10, -1, -1)])]
        hoja = [(px - math.cos(a) * s * .5, py - math.sin(a) * s * .5) for px, py in hoja]
        d.polygon(hoja, fill=VERDE, outline=(14, 70, 45))
    r = s * .2
    for dx, dy in ((-r * 1.1, 0), (r * 1.1, 0), (0, -r * 1.2)):
        d.ellipse((x + dx - r, y + dy - r, x + dx + r, y + dy + r), fill=(200, 24, 36), outline=(120, 10, 20))
        d.ellipse((x + dx - r * .45, y + dy - r * .55, x + dx - r * .05, y + dy - r * .15), fill=(255, 140, 140))


def navidad(src, dst, semilla=7):
    im = Image.open(src).convert('RGB')
    W, H = im.size
    y0 = franja(im)
    if y0 is None:
        print('sin franja:', src); return False
    px = im.load()
    # 1) franja: azul marino -> degradado rojo, conservando el texto (mezcla con blanco según su "alfa")
    for y in range(y0, H):
        t = (y - y0) / max(1, H - y0)
        fondo = tuple(int(a + (b - a) * t) for a, b in zip(ROJO_A, ROJO_B))
        for x in range(W):
            c = px[x, y]
            al = max(0.0, min(1.0, sum((c[i] - NAVY[i]) / (255 - NAVY[i]) for i in range(3)) / 3))
            if cerca(c, TEAL, 90):
                al = 0.0  # la línea turquesa se cubre abajo
            px[x, y] = tuple(int(fondo[i] * (1 - al) + 255 * al) for i in range(3))
    d = ImageDraw.Draw(im)
    # 2) línea dorada fina + borde nevado sobre la franja
    lw = max(3, W // 220)
    d.rectangle((0, y0, W, y0 + lw), fill=ORO)
    r = max(8, W // 70)
    for x in range(-r, W + r, int(r * 1.6)):
        d.ellipse((x - r, y0 - r * .9, x + r, y0 + r * .7), fill=BLANCO)
    d.rectangle((0, y0 - 2, W, y0 + int(r * .25)), fill=BLANCO)
    # 3) copos suaves en la franja, lejos del texto (márgenes laterales)
    # zona libre a los lados del texto (columnas sin píxeles blancos dentro de la franja)
    pxr = im.load()
    cols = [x for x in range(W) if any(sum(pxr[x, y]) > 600 for y in range(y0 + int((H - y0) * .2), H, 2))]
    tx0, tx1 = (min(cols), max(cols)) if cols else (W * .3, W * .7)
    rnd = random.Random(semilla)
    capa = Image.new('RGBA', im.size, (0, 0, 0, 0)); dc = ImageDraw.Draw(capa)
    bh = H - y0
    for _ in range(10):
        rr = rnd.uniform(bh * .05, bh * .1)
        izq, der = (rr * 1.2, tx0 - rr * 1.6), (tx1 + rr * 1.6, W - rr * 1.2)
        zonas = [z for z in (izq, der) if z[1] - z[0] > rr]
        if not zonas:
            continue
        z = rnd.choice(zonas)
        cx = rnd.uniform(*z)
        cy = rnd.uniform(y0 + bh * .3, H - bh * .12)
        copo(dc, cx, cy, rr, (255, 255, 255, rnd.randint(110, 190)), max(1, W // 400))
    im = Image.alpha_composite(im.convert('RGBA'), capa).convert('RGB')
    # 4) ramita de acebo en la esquina superior derecha de la franja
    d = ImageDraw.Draw(im)
    acebo(d, W - W * .075, y0 + r * .2, W * .045)
    im.save(dst, 'WEBP', quality=80, method=6)
    return True


if __name__ == '__main__':
    o, dst = sys.argv[1], sys.argv[2]
    os.makedirs(dst, exist_ok=True)
    for f in sorted(glob.glob(os.path.join(o, '*km-*.webp'))):
        nombre = os.path.basename(f).split('_')[-1].replace('.webp', '')
        if any(k in nombre for k in ('banner',)):
            continue
        out = os.path.join(dst, f'{nombre}-navidad.webp')
        if navidad(f, out):
            print(nombre, os.path.getsize(f) // 1024, '->', os.path.getsize(out) // 1024, 'KB')
