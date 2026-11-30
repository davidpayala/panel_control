"""Fichas navideñas de la portada (Naturales, Fantasía, Accesorios): fotos reales de producto dentro de
esferas de Navidad colgantes, fondo rojo con luces y nieve, título en Berkshire Swash (la del banner).
Mismo tamaño que las fichas normales (736x900) para no mover el diseño. Uso:
    python portada_navidad.py <carpeta_fotos> <carpeta_fuentes> <carpeta_salida>
Las fotos se bajan de la web con el SKU: {SKU}_{n}.webp (n = número de foto del producto)."""
import math, os, random, sys
from PIL import Image, ImageDraw, ImageFilter, ImageFont

W, H = 736, 900
ROJO1, ROJO2 = (92, 8, 16), (170, 26, 38)
ORO, ORO_OSC, CREMA = (232, 190, 105), (160, 112, 40), (255, 240, 214)

FICHAS = {
    'km-cat-naturales-navidad2': {
        'titulo': 'Lentes Naturales', 'sub': 'Azul · Gris · Marrón · Verde · Miel',
        'grande': ('NL034A_0', .50, .42), 'chicas': [('NL039A_0', .52, .45), ('NL188_1', .50, .48)]},
    'km-cat-fantasia-navidad2': {
        'titulo': 'Lentes de Fantasía', 'sub': 'Cosplay · Halloween · Anime',
        'grande': ('FL009A_0', .50, .40), 'chicas': [('FL027D_0', .50, .45), ('FL027F_0', .52, .45)]},
    'km-cat-accesorios-navidad2': {
        'titulo': 'Accesorios', 'sub': 'Estuches · Lavadores · Kits',
        'grande': ('EL055_1', .50, .55), 'chicas': [('EL048_0', .50, .55), ('EL052_0', .50, .55)]},
}


def fondo(rnd):
    im = Image.new('RGB', (W, H))
    px = im.load()
    for y in range(H):
        for x in range(W):
            # degradado radial: más claro arriba al centro
            d = math.hypot((x - W * .5) / W, (y - H * .28) / H) * 1.6
            t = min(1, d)
            px[x, y] = tuple(int(ROJO2[i] * (1 - t) + ROJO1[i] * t) for i in range(3))
    # luces desenfocadas (bokeh) doradas y blancas
    capa = Image.new('RGBA', (W, H), (0, 0, 0, 0))
    d = ImageDraw.Draw(capa)
    for _ in range(26):
        r = rnd.uniform(10, 38)
        x, y = rnd.uniform(0, W), rnd.uniform(0, H * .75)
        c = rnd.choice([ORO, (255, 255, 255), (255, 200, 150)])
        d.ellipse((x - r, y - r, x + r, y + r), fill=c + (rnd.randint(25, 60),))
    capa = capa.filter(ImageFilter.GaussianBlur(6))
    return Image.alpha_composite(im.convert('RGBA'), capa)


def recorte_cuadrado(ruta, fx, fy, zoom=1.0):
    im = Image.open(ruta).convert('RGB')
    w, h = im.size
    im = im.crop((int(w * .03), int(h * .1), int(w * .97), int(h * .97)))  # sin la franja del nombre
    w, h = im.size
    lado = int(min(w, h) / zoom)
    x = int(max(0, min(w - lado, fx * w - lado / 2)))
    y = int(max(0, min(h - lado, fy * h - lado / 2)))
    return im.crop((x, y, x + lado, y + lado))


def esfera(base, foto, cx, cy, r, hilo_y=0):
    """Pega la foto en un círculo con aro dorado, brillo y tapita de esfera navideña colgando de un hilo."""
    d = ImageDraw.Draw(base)
    tapa_h, tapa_w = r * .22, r * .42
    # hilo
    d.line((cx, hilo_y, cx, cy - r - tapa_h), fill=ORO + (255,), width=3)
    # sombra
    sombra = Image.new('RGBA', base.size, (0, 0, 0, 0))
    ImageDraw.Draw(sombra).ellipse((cx - r + 8, cy - r + 14, cx + r + 8, cy + r + 14), fill=(30, 0, 5, 120))
    base.alpha_composite(sombra.filter(ImageFilter.GaussianBlur(14)))
    # foto circular
    s = int(r * 2)
    f = foto.resize((s, s), Image.LANCZOS).convert('RGBA')
    m = Image.new('L', (s * 4, s * 4), 0)
    ImageDraw.Draw(m).ellipse((0, 0, s * 4 - 1, s * 4 - 1), fill=255)
    f.putalpha(m.resize((s, s), Image.LANCZOS))
    base.alpha_composite(f, (int(cx - r), int(cy - r)))
    d = ImageDraw.Draw(base)
    # aro dorado doble
    aro = max(6, int(r * .07))
    d.ellipse((cx - r, cy - r, cx + r, cy + r), outline=ORO + (255,), width=aro)
    d.ellipse((cx - r + aro, cy - r + aro, cx + r - aro, cy + r - aro), outline=ORO_OSC + (200,), width=2)
    # tapita
    x0, y0 = cx - tapa_w / 2, cy - r - tapa_h + aro * .5
    d.rounded_rectangle((x0, y0, x0 + tapa_w, y0 + tapa_h), radius=4, fill=ORO + (255,), outline=ORO_OSC + (255,), width=2)
    for i in range(1, 4):
        xx = x0 + tapa_w * i / 4
        d.line((xx, y0 + 3, xx, y0 + tapa_h - 3), fill=ORO_OSC + (255,), width=2)
    rr = tapa_h * .45
    d.ellipse((cx - rr, y0 - rr * 1.6, cx + rr, y0 + rr * .2), outline=ORO + (255,), width=3)


def copo(d, cx, cy, r, a=200):
    for k in range(3):
        ang = math.pi / 3 * k
        dx, dy = math.cos(ang) * r, math.sin(ang) * r
        d.line((cx - dx, cy - dy, cx + dx, cy + dy), fill=(255, 255, 255, a), width=2)
        for sgn in (-1, 1):
            bx, by = cx + sgn * dx * .55, cy + sgn * dy * .55
            for t in (-1, 1):
                b = ang + t * math.pi / 4
                d.line((bx, by, bx + sgn * math.cos(b) * r * .35, by + sgn * math.sin(b) * r * .35), fill=(255, 255, 255, a), width=2)


def ficha(nombre, cfg, fotos, fuentes, salida, semilla=3):
    rnd = random.Random(semilla)
    im = fondo(rnd)
    d = ImageDraw.Draw(im)
    libre = lambda x, y: not (615 < y < 830 and 40 < x < W - 40)
    for _ in range(16):
        x, y = rnd.uniform(20, W - 20), rnd.uniform(40, 820)
        if libre(x, y):
            copo(d, x, y, rnd.uniform(7, 15), rnd.randint(120, 210))
    for _ in range(90):
        x, y, r = rnd.uniform(0, W), rnd.uniform(0, 830), rnd.uniform(1.2, 3)
        if libre(x, y):
            d.ellipse((x - r, y - r, x + r, y + r), fill=(255, 255, 255, rnd.randint(90, 200)))
    g, (c1, c2) = cfg['grande'], cfg['chicas']
    # esferas: dos chicas atrás a los lados, la grande al centro
    esfera(im, recorte_cuadrado(os.path.join(fotos, c1[0] + '.webp'), c1[1], c1[2]), W * .19, 205, 98, 0)
    esfera(im, recorte_cuadrado(os.path.join(fotos, c2[0] + '.webp'), c2[1], c2[2]), W * .81, 255, 98, 0)
    esfera(im, recorte_cuadrado(os.path.join(fotos, g[0] + '.webp'), g[1], g[2]), W * .5, 370, 205, 0)
    # nieve abajo (lomas)
    nieve = Image.new('RGBA', (W, H), (0, 0, 0, 0))
    dn = ImageDraw.Draw(nieve)
    pts = [(0, H)] + [(x, 838 + 16 * math.sin(x / 70) + 8 * math.sin(x / 23)) for x in range(0, W + 1, 8)] + [(W, H)]
    dn.polygon(pts, fill=(255, 255, 255, 255))
    pts2 = [(0, H)] + [(x, 862 + 10 * math.sin(x / 45 + 1)) for x in range(0, W + 1, 8)] + [(W, H)]
    dn.polygon(pts2, fill=(225, 236, 246, 255))
    im.alpha_composite(nieve)
    d = ImageDraw.Draw(im)
    # título y subtítulo
    tam = 82
    ft = ImageFont.truetype(os.path.join(fuentes, 'BerkshireSwash-Regular.ttf'), tam)
    while d.textlength(cfg['titulo'], font=ft) > W * .9:
        tam -= 2; ft = ImageFont.truetype(os.path.join(fuentes, 'BerkshireSwash-Regular.ttf'), tam)
    sombra = Image.new('RGBA', (W, H), (0, 0, 0, 0))
    ImageDraw.Draw(sombra).text((W / 2 + 3, 668 + 4), cfg['titulo'], font=ft, fill=(40, 0, 5, 170), anchor='mm')
    im.alpha_composite(sombra.filter(ImageFilter.GaussianBlur(4)))
    d = ImageDraw.Draw(im)
    d.text((W / 2, 668), cfg['titulo'], font=ft, fill=(255, 255, 255, 255), anchor='mm')
    fs = ImageFont.truetype(os.path.join(fuentes, 'Poppins-Medium.ttf'), 25)
    d.text((W / 2, 730), cfg['sub'], font=fs, fill=CREMA + (255,), anchor='mm')
    # botón dorado
    fb = ImageFont.truetype(os.path.join(fuentes, 'Poppins-SemiBold.ttf'), 22)
    txt = 'Ver colección'
    tl = d.textlength(txt, font=fb)
    tw = tl + 34  # + espacio y flecha
    bx0, by0, bh = W / 2 - tw / 2 - 26, 768, 48
    d.rounded_rectangle((bx0, by0, W - bx0, by0 + bh), radius=bh / 2, fill=ORO + (255,))
    tx = W / 2 - tw / 2
    d.text((tx, by0 + bh / 2 + 1), txt, font=fb, fill=(92, 8, 16, 255), anchor='lm')
    ax, ay = tx + tl + 30, by0 + bh / 2
    d.line((ax - 14, ay, ax, ay), fill=(92, 8, 16, 255), width=3)
    d.line((ax - 7, ay - 7, ax, ay, ax - 7, ay + 7), fill=(92, 8, 16, 255), width=3, joint='curve')
    out = os.path.join(salida, nombre + '.webp')
    im.convert('RGB').save(out, 'WEBP', quality=80, method=6)
    return out


if __name__ == '__main__':
    fotos, fuentes, salida = sys.argv[1:4]
    os.makedirs(salida, exist_ok=True)
    for n, c in FICHAS.items():
        o = ficha(n, c, fotos, fuentes, salida)
        print(o, os.path.getsize(o) // 1024, 'KB')
