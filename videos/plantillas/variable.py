"""🎲 Plantilla «Variable» — cada video combina un valor de cada dimensión (para medir qué funciona en TikTok).

La usan TikTok/Reels y, desde el 26-dic-2026, también los estados de WhatsApp (CASOS_ESTADO), con diferencias:
  - TikTok: NUNCA WhatsApp, teléfono ni página web en el video (TikTok penaliza mandar a otra plataforma); solo «Escríbenos».
  - Estados: siempre nombre y precio de cada lente, packs si hay promo, y cierre con el WhatsApp. Sin «comenta»
    (en un estado se responde). «Top N» permitido por el usuario desde el 25-dic-2026.

Dimensiones (DIMENSIONES): gancho de apertura, transición, fondo, precio, estilo de foto, texto,
ritmo y cierre. La combinación elegida se guarda en videos_generados.variante y el análisis de
TikTok (recurrente/tiktok_metricas.py) promedia las vistas por cada valor.

`elegir_variante()` reparte los valores de forma pareja (prefiere los menos usados en los últimos
30 días) respetando las reglas de compatibilidad.
"""
import datetime
import math
import os
import random

from PIL import Image, ImageDraw, ImageFilter

from videos import musica as musica_mod
from videos.motor import FORMATOS, Nieve, ajustar_fuente, ease, mont, pastilla, renderizar, script, texto_c

NOMBRE = 'Variable'
DESCRIPCION = ('Diseños variados: cada video combina otro gancho, transición, fondo, precio, estilo de foto, texto, ritmo y '
               'cierre, sin repetir hasta usar todos. En TikTok además sirve para medir qué rinde más.')

DIMENSIONES = {
    'gancho': ['ninguno', 'cual_te_quedas', 'pov', 'elige', 'top', 'cuenta_regresiva', 'pregunta'],
    'transicion': ['deslizar', 'subir', 'fundido', 'zoom', 'cortina', 'flash', 'rebote'],
    'fondo': ['navidad', 'rosa', 'neon', 'negro', 'hielo', 'crema', 'foto_desenfocada', 'bokeh'],
    'precio': ['cada_foto', 'sin_precio', 'al_inicio', 'al_final', 'etiqueta'],
    'foto': ['cuadrada', 'circulo', 'completa', 'polaroid', 'dupla'],
    'texto': ['nombre_color', 'solo_color', 'numerado', 'sin_texto'],
    'ritmo': ['rapido', 'medio', 'lento'],
    'cierre': ['escribenos', 'comenta', 'packs'],
}
CASOS_ESTADO = ('naturales', 'grupo', 'mixto')
# Valores permitidos en los estados de WhatsApp (las dimensiones que no están aquí usan todos los de DIMENSIONES)
DIMENSIONES_ESTADO = {
    'precio': ['cada_foto', 'etiqueta'],
    'texto': ['nombre_color', 'numerado'],
    'ritmo': ['medio', 'lento'],
    'cierre': ['whatsapp', 'responde'],
}
ETIQUETAS = {
    'gancho': {'ninguno': 'sin gancho', 'cual_te_quedas': '¿Cuál te quedas?', 'pov': 'POV', 'elige': 'Elige tu favorito',
               'top': 'Top N', 'cuenta_regresiva': 'Cuenta regresiva', 'pregunta': 'Pregunta'},
    'precio': {'cada_foto': 'precio en cada foto', 'sin_precio': 'sin precio', 'al_inicio': 'precio al inicio',
               'al_final': 'precio al final', 'etiqueta': 'etiqueta de precio'},
}
SEG_FOTO = {'rapido': 0.9, 'medio': 1.5, 'lento': 2.2}
T_GANCHO, T_PRECIO, T_CIERRE, T_PACKS = 1.8, 1.6, 2.8, 3.2

PALETAS = {   # c1, c2 (degradado), acento, texto, texto2, claro?
    'navidad': ((150, 16, 32), (70, 6, 16), (244, 200, 90), (255, 255, 255), (255, 225, 225), False),
    'rosa': ((255, 214, 230), (246, 160, 196), (196, 30, 104), (70, 16, 44), (120, 40, 80), True),
    'neon': ((40, 6, 70), (8, 2, 24), (255, 60, 200), (255, 255, 255), (190, 160, 255), False),
    'negro': ((28, 28, 30), (4, 4, 6), (222, 184, 100), (255, 255, 255), (200, 200, 200), False),
    'hielo': ((214, 236, 255), (140, 190, 235), (20, 90, 170), (12, 40, 80), (40, 80, 130), True),
    'crema': ((248, 240, 228), (232, 218, 198), (150, 90, 50), (50, 36, 26), (110, 86, 66), True),
    'foto_desenfocada': ((0, 0, 0), (0, 0, 0), (255, 214, 90), (255, 255, 255), (230, 230, 230), False),
    'bokeh': ((8, 50, 60), (2, 14, 20), (90, 230, 210), (255, 255, 255), (180, 240, 235), False),
}


def vigente(hoy=None):
    return True


def es_navidad(hoy=None):
    """Fondo rojo y nieve solo del 15-nov al 25-dic."""
    hoy = hoy or datetime.date.today()
    return (11, 15) <= (hoy.month, hoy.day) <= (12, 25)


def promo_vigente(promo, hoy=None):
    if not promo or not promo.get('activo'):
        return False
    hoy = (hoy or datetime.date.today()).isoformat()
    return (promo.get('desde') or '0000') <= hoy <= (promo.get('hasta') or '9999')


def soles(x):
    x = float(x)
    return f'S/{x:.0f}' if x == int(x) else f'S/{x:.2f}'


# ---------------------------------------------------------------- elección de la combinación
def elegir_variante(rnd, usos=None, hoy=None, promo=None, caso=None):
    """usos: {dimension: {valor: veces}} de los últimos días. Elige entre los menos usados."""
    estado = caso in CASOS_ESTADO
    hoy = hoy or datetime.date.today()
    usos = usos or {}
    v = {}
    for dim, valores in DIMENSIONES.items():
        ops = list(DIMENSIONES_ESTADO.get(dim, valores) if estado else valores)
        if dim == 'fondo' and not es_navidad(hoy):
            ops.remove('navidad')
        if dim == 'cierre' and 'packs' in ops and not promo_vigente(promo, hoy):
            ops.remove('packs')
        m = min(usos.get(dim, {}).get(o, 0) for o in ops)
        v[dim] = rnd.choice([o for o in ops if usos.get(dim, {}).get(o, 0) == m])
    # compatibilidades
    if v['gancho'] == 'cuenta_regresiva':
        v['texto'] = 'numerado'
    if v['foto'] == 'dupla' and v['ritmo'] == 'rapido':
        v['ritmo'] = 'medio'                  # dos fotos a la vez necesitan un poco más de tiempo
    if v['foto'] == 'polaroid' and v['transicion'] == 'rebote':
        v['ritmo'] = 'lento'                  # pedido del usuario (3-dic-2026)
    if v['foto'] == 'completa' and v['fondo'] == 'foto_desenfocada':
        v['fondo'] = rnd.choice(['negro', 'neon', 'bokeh'])
    if estado and v['foto'] == 'completa' and v['texto'] == 'numerado':
        v['precio'] = 'etiqueta'              # número, nombre y precio no entran juntos en la banda de abajo
    return v


# ---------------------------------------------------------------- piezas de dibujo
def _degradado(W, H, c1, c2):
    base = Image.new('RGB', (1, 256))
    for y in range(256):
        k = y / 255
        base.putpixel((0, y), tuple(int(c1[i] * (1 - k) + c2[i] * k) for i in range(3)))
    img = base.resize((W, H), Image.BILINEAR)
    glow = Image.new('L', (W, H), 0)
    ImageDraw.Draw(glow).ellipse([W * .05, H * .22, W * .95, H * .72], fill=60)
    glow = glow.filter(ImageFilter.GaussianBlur(W * .14))
    claro = tuple(min(255, int(c * 1.25 + 25)) for c in c1)
    return Image.composite(Image.new('RGB', (W, H), claro), img, glow)


def _desenfocado(W, H, foto):
    f = foto.resize((H, H), Image.BILINEAR).crop(((H - W) // 2, 0, (H - W) // 2 + W, H))
    f = f.filter(ImageFilter.GaussianBlur(40))
    return Image.blend(f, Image.new('RGB', (W, H), (0, 0, 0)), .45)


class Particulas:
    """brillos (estrellitas que titilan) o bokeh (círculos suaves que suben)."""
    def __init__(self, W, H, tipo, color, semilla=7):
        self.W, self.H, self.tipo, self.color = W, H, tipo, color
        rnd = random.Random(semilla)
        S = W / 1080
        n = 40 if tipo == 'brillos' else 22
        self.p = [(rnd.random() * W, rnd.random() * H, rnd.uniform(3, 8) * S if tipo == 'brillos' else rnd.uniform(30, 90) * S,
                   rnd.uniform(0, 6.28), rnd.uniform(20, 60) * S) for _ in range(n)]

    def dibujar(self, img, t):
        capa = Image.new('RGBA', (self.W, self.H), (0, 0, 0, 0))
        dd = ImageDraw.Draw(capa)
        for x, y, r, f, v in self.p:
            if self.tipo == 'brillos':
                a = int(60 + 190 * (0.5 + 0.5 * math.sin(t * 4 + f)))
                c = (*self.color, a)
                dd.line([x - r * 2, y, x + r * 2, y], fill=c, width=2)
                dd.line([x, y - r * 2, x, y + r * 2], fill=c, width=2)
                dd.ellipse([x - r / 2, y - r / 2, x + r / 2, y + r / 2], fill=c)
            else:
                yy = (y - v * t) % (self.H + 2 * r) - r
                a = int(25 + 25 * (0.5 + 0.5 * math.sin(t + f)))
                dd.ellipse([x - r, yy - r, x + r, yy + r], fill=(*self.color, a))
        if self.tipo == 'bokeh':
            capa = capa.filter(ImageFilter.GaussianBlur(6))
        img.alpha_composite(capa)


# ---------------------------------------------------------------- plantilla
def generar(productos, salida, formato='vertical', segundos_foto=None, texto_modelos='', promo=None, capturas=None,
            ruta_audio=None, musica=None, variante=None, caso=None, rnd=None):
    """productos: [{imagen, nombre, color, precio, encabezado}]. variante: dict de DIMENSIONES (None = al azar).
    Devuelve {'duracion', 'musica', 'variante'}."""
    rnd = rnd or random.Random()
    v = dict(variante or elegir_variante(rnd, promo=promo, caso=caso))
    estado = caso in CASOS_ESTADO
    W, H = FORMATOS[formato]
    S = W / 1080
    con_fantasia = [('fantas' in (p.get('encabezado') or '').lower()) for p in productos]
    mixto = any(con_fantasia) and not all(con_fantasia)
    fantasia = not mixto and ((caso or '').endswith('fantasia') or any(con_fantasia))
    linea = 'ideales' if mixto else ('de fantasía' if fantasia else 'naturales')
    c1, c2, ACC, TXT, TXT2, claro = PALETAS[v['fondo']]
    sombra_txt = not claro
    seg = SEG_FOTO[v['ritmo']]           # el ritmo es parte de lo que se mide (se ignora segundos_foto)
    T_TR = 0.22 if v['ritmo'] == 'rapido' else 0.32

    precios = sorted({float(p['precio']) for p in productos if p.get('precio')})
    texto_precio = (f'Todos a {soles(precios[0])}' if len(precios) == 1 else f'Desde {soles(precios[0])}') if precios else ''
    if not precios and v['precio'] != 'sin_precio':
        v['precio'] = 'sin_precio'

    # escenas de producto: una por foto, o de a dos en 'dupla'
    grupos = [productos[i:i + 2] for i in range(0, len(productos), 2)] if v['foto'] == 'dupla' else [[p] for p in productos]
    # con cantidad impar, el último va solo en su escena
    n_esc = len(grupos)
    n_total = len(productos)

    escenas = []                         # (tipo, duración, dato)
    if v['gancho'] != 'ninguno':
        escenas.append(('gancho', T_GANCHO, None))
    if v['precio'] == 'al_inicio':
        escenas.append(('precio', T_PRECIO, None))
    for k, g in enumerate(grupos):
        escenas.append(('producto', seg * (1.5 if len(g) == 2 else 1), k))
    if (v['cierre'] == 'packs' or estado) and promo_vigente(promo):
        escenas.append(('packs', T_PACKS, None))
    escenas.append(('cierre', T_CIERRE, None))
    inicios, t = [], 0.0
    for e in escenas:
        inicios.append(t)
        t += e[1]
    duracion = t

    # ---------- fondo base y partículas
    base_fondo = None if v['fondo'] == 'foto_desenfocada' else _degradado(W, H, c1, c2).convert('RGBA')
    if v['fondo'] in ('navidad', 'hielo') and es_navidad():
        part = Nieve(W, H, n=70)
    elif v['fondo'] in ('rosa', 'negro', 'neon', 'hielo', 'navidad'):
        part = Particulas(W, H, 'brillos', ACC if v['fondo'] not in ('rosa', 'hielo') else (255, 255, 255))
    elif v['fondo'] == 'bokeh':
        part = Particulas(W, H, 'bokeh', ACC)
    else:
        part = None

    def fondo_de(prods):
        if base_fondo is not None:
            return base_fondo.copy()
        return _desenfocado(W, H, prods[0]['imagen']).convert('RGBA')

    def nota(dd):
        texto_c(dd, W, H - 60 * S, '*Consulta condiciones y cobertura', mont(24 * S, 'Medium'), fill=TXT2, sombra=False)

    def numero(i):
        return n_total - i if v['gancho'] == 'cuenta_regresiva' else i + 1

    # ---------- foto con estilo
    def foto_estilizada(p, lado, rot=0):
        im = p['imagen'].resize((lado, lado), Image.LANCZOS)
        if v['foto'] == 'circulo':
            m = Image.new('L', (lado, lado), 0)
            ImageDraw.Draw(m).ellipse([0, 0, lado - 1, lado - 1], fill=255)
            capa = Image.new('RGBA', (lado + 24, lado + 24), (0, 0, 0, 0))
            ImageDraw.Draw(capa).ellipse([0, 0, lado + 23, lado + 23], fill=(*ACC, 255))
            f = im.convert('RGBA')
            f.putalpha(m)
            capa.alpha_composite(f, (12, 12))
            return capa
        if v['foto'] == 'polaroid':
            mb, mabajo = int(26 * S), int(120 * S)
            capa = Image.new('RGBA', (lado + 2 * mb, lado + mb + mabajo), (255, 255, 255, 255))
            capa.paste(im, (mb, mb))
            if v['texto'] in ('nombre_color', 'solo_color') and p.get('color'):
                d = ImageDraw.Draw(capa)
                d.text((capa.width / 2, lado + mb + mabajo / 2), p['color'], anchor='mm', fill=(40, 40, 40),
                       font=ajustar_fuente(d, p['color'], script, int(64 * S), capa.width * .86))
            return capa.rotate(rot, resample=Image.BICUBIC, expand=True)
        r = int(36 * S)
        m = Image.new('L', (lado, lado), 0)
        ImageDraw.Draw(m).rounded_rectangle([0, 0, lado - 1, lado - 1], radius=r, fill=255)
        borde = int(8 * S)
        capa = Image.new('RGBA', (lado + 2 * borde, lado + 2 * borde), (0, 0, 0, 0))
        ImageDraw.Draw(capa).rounded_rectangle([0, 0, capa.width - 1, capa.height - 1], radius=r + borde,
                                               fill=(255, 255, 255, 255) if not claro else (*ACC, 255))
        f = im.convert('RGBA')
        f.putalpha(m)
        capa.alpha_composite(f, (borde, borde))
        return capa

    def sombra_de(capa):
        sh = Image.new('RGBA', (capa.width + 80, capa.height + 80), (0, 0, 0, 0))
        a = capa.split()[3].point(lambda x: 120 if x > 0 else 0)
        sh.paste(Image.new('RGBA', capa.size, (0, 0, 0, 255)), (40, 50), a)
        return sh.filter(ImageFilter.GaussianBlur(20))

    def etiqueta(img, cx, cy, txt):
        f = mont(58 * S, 'Black')
        d = ImageDraw.Draw(img)
        b = d.textbbox((0, 0), txt, font=f)
        w, h = b[2] - b[0] + 70 * S, b[3] - b[1] + 44 * S
        e = Image.new('RGBA', (int(w), int(h)), (0, 0, 0, 0))
        de = ImageDraw.Draw(e)
        de.rounded_rectangle([0, 0, w - 1, h - 1], radius=int(18 * S), fill=(*ACC, 255))
        de.text((w / 2, h / 2), txt, font=f, fill=(255, 255, 255) if sum(ACC) < 500 else (20, 20, 20), anchor='mm')
        e = e.rotate(-12, resample=Image.BICUBIC, expand=True)
        img.alpha_composite(e, (int(cx - e.width / 2), int(cy - e.height / 2)))

    def insignia(dd, cx, cy, i):
        """Número del lente (#n) en la esquina de la foto: el mismo que muestra la página kmlentes.pe/videos."""
        pastilla(dd, cx, cy, f'#{numero(i)}', mont(54 * S, 'Black'), ACC, (255, 255, 255) if sum(ACC) < 500 else (20, 20, 20), 30, 8, S)

    def nombre_y_color(p):
        return ' · '.join(x for x in (p.get('nombre'), p.get('color')) if x)

    def textos_producto(dd, p, i, y):
        """Textos bajo la foto según la dimensión 'texto' y 'precio'."""
        if v['texto'] == 'numerado':
            pastilla(dd, W / 2, y, f'#{numero(i)}', mont(70 * S, 'Black'), ACC, (255, 255, 255) if sum(ACC) < 500 else (20, 20, 20), 50, 10, S)
            y += 120 * S
            detalle = nombre_y_color(p) if estado else p.get('color')
            if detalle:
                texto_c(dd, W, y, detalle, ajustar_fuente(dd, detalle, lambda s: mont(s, 'Bold'), int(52 * S), W * .86),
                        fill=TXT, sombra=sombra_txt)
                y += 90 * S
        elif v['texto'] == 'nombre_color' and (v['foto'] != 'polaroid' or estado):
            nombre = p.get('nombre') or ''
            texto_c(dd, W, y, nombre, ajustar_fuente(dd, nombre, lambda s: mont(s, 'ExtraBold'), int(56 * S), W * .86),
                    fill=TXT, sombra=sombra_txt)
            y += 74 * S
            if p.get('color') and v['foto'] != 'polaroid':     # la polaroid ya lleva el color escrito
                texto_c(dd, W, y, p['color'], ajustar_fuente(dd, p['color'], lambda s: mont(s, 'Medium'), int(46 * S), W * .86),
                        fill=TXT2, sombra=sombra_txt)
                y += 90 * S
        elif v['texto'] == 'solo_color' and v['foto'] != 'polaroid' and p.get('color'):
            texto_c(dd, W, y + 10 * S, p['color'], ajustar_fuente(dd, p['color'], script, int(96 * S), W * .86), fill=ACC,
                    sombra=sombra_txt)
            y += 130 * S
        if v['precio'] == 'cada_foto':
            pastilla(dd, W / 2, y + 40 * S, soles(p['precio']), mont(70 * S, 'Black'), ACC,
                     (255, 255, 255) if sum(ACC) < 500 else (20, 20, 20), 56, 12, S)

    # ---------- escenas estáticas (se dibujan una vez; luego se animan con zoom suave y partículas)
    def lienzo():
        return Image.new('RGBA', (W, H), (0, 0, 0, 0))

    completas = {}                        # escena de producto → foto H×H (estilo 'completa')
    LADO_COMPLETA = int(W * 1.15)         # tamaño final: un poco más que el ancho → bandas arriba y abajo
    CY_COMPLETA = int(H * .44)

    def escena_producto(k):
        g = grupos[k]
        fondo, img = fondo_de(g), lienzo()
        if len(g) == 2:
            lado = int(640 * S)
            for j, p in enumerate(g):
                capa = foto_estilizada(p, lado, rot=(-4 if j == 0 else 4) if v['foto'] == 'polaroid' else 0)
                x = (W - capa.width) // 2
                y = int(200 * S) if j == 0 else int(980 * S)
                img.alpha_composite(sombra_de(capa), (x - 40, y - 40))
                img.alpha_composite(capa, (x, y))
                dd = ImageDraw.Draw(img)
                i = productos.index(p)
                lab = f'#{numero(i)}'          # siempre el número: con él se busca el lente en kmlentes.pe/videos
                pastilla(dd, x + 80 * S, y + capa.height - 70 * S, lab, mont(54 * S, 'Black'), ACC, (255, 255, 255) if sum(ACC) < 500 else (20, 20, 20), 30, 8, S)
                detalle = nombre_y_color(p) if estado else p.get('color')
                if (estado or v['texto'] in ('nombre_color', 'solo_color')) and detalle and v['foto'] != 'polaroid':
                    texto_c(dd, W, y + capa.height + 46 * S, detalle,
                            ajustar_fuente(dd, detalle, lambda s: mont(s, 'Bold'), int(44 * S), W * .8), fill=TXT, sombra=sombra_txt)
                if v['precio'] in ('cada_foto', 'etiqueta'):
                    etiqueta(img, x + capa.width - 60 * S, y + 60 * S, soles(p['precio']))
            dd = ImageDraw.Draw(img)
            texto_c(dd, W, int(110 * S), '¿Cuál prefieres?', mont(64 * S, 'ExtraBold'), fill=TXT, sombra=sombra_txt)
            return fondo, img
        p = g[0]
        i = productos.index(p)
        if v['foto'] == 'completa':
            # Arranca a pantalla completa y se aleja hasta quedar un poco más chica, con bandas arriba y abajo
            # (la foto se dibuja en vivo(); aquí solo van los textos en la banda inferior).
            completas[k] = p['imagen'].resize((H, H), Image.LANCZOS).convert('RGBA')
            dd = ImageDraw.Draw(img)
            if v['texto'] != 'sin_texto' or v['precio'] == 'cada_foto':
                textos_producto(dd, p, i, CY_COMPLETA + LADO_COMPLETA / 2 + 70 * S)
            if v['precio'] == 'etiqueta':
                etiqueta(img, W - 150 * S, CY_COMPLETA - LADO_COMPLETA / 2 + 110 * S, soles(p['precio']))
            if v['texto'] != 'numerado':
                insignia(dd, 130 * S, CY_COMPLETA + LADO_COMPLETA / 2 - 110 * S, i)
            return fondo, img
        lado = int(800 * S) if v['foto'] != 'polaroid' else int(720 * S)
        capa = foto_estilizada(p, lado, rot=rnd_rot[i])
        x = (W - capa.width) // 2
        y0 = int(400 * S)
        img.alpha_composite(sombra_de(capa), (x - 40, y0 - 40))
        img.alpha_composite(capa, (x, y0))
        dd = ImageDraw.Draw(img)
        enc = p.get('encabezado') or ''
        if enc and v['texto'] != 'sin_texto':
            texto_c(dd, W, int(270 * S), enc, ajustar_fuente(dd, enc, script, int(80 * S), W * .84), fill=ACC, sombra=sombra_txt)
        textos_producto(dd, p, i, y0 + capa.height + 80 * S)
        if v['precio'] == 'etiqueta':
            etiqueta(img, x + capa.width - 40 * S, y0 + 40 * S, soles(p['precio']))
        if v['texto'] != 'numerado':
            insignia(ImageDraw.Draw(img), x + 80 * S, y0 + capa.height - 70 * S, i)
        return fondo, img

    rr = random.Random(len(productos))
    rnd_rot = [rr.uniform(-5, 5) for _ in productos]

    def escena_gancho():
        fondo, img = fondo_de(productos[:1]), lienzo()
        dd = ImageDraw.Draw(img)
        g = v['gancho']
        if g == 'cual_te_quedas':
            l1, l2 = '¿Cuál te', 'quedas?'
        elif g == 'pov':
            l1, l2 = 'POV:', f'encontraste tus lentes {linea}'
        elif g == 'elige':
            l1, l2 = 'Elige tu', 'favorito'
        elif g == 'top':
            l1, l2 = f'Top {n_total}', f'lentes {linea}'
        elif g == 'cuenta_regresiva':
            l1, l2 = f'Del {n_total} al 1', '¿cuál gana?'
        elif mixto:
            l1, l2 = '¿Naturales', 'o de fantasía?'
        else:
            l1, l2 = ('¿Te atreves', 'a usarlos?') if fantasia else ('¿Lentes que sí', 'parecen naturales?')
        f1 = ajustar_fuente(dd, l1, lambda s: mont(s, 'Black'), int(150 * S), W * .86)
        texto_c(dd, W, H * .40, l1, f1, fill=TXT, sombra=sombra_txt)
        f2 = mont(96 * S, 'ExtraBold')
        b = dd.textbbox((0, 0), l2, font=f2)
        if b[2] - b[0] > W * .86 and ' ' in l2:       # frase larga: dos renglones en vez de letra chica
            pal = l2.split(' ')
            corte = min(range(1, len(pal)), key=lambda k: abs(len(' '.join(pal[:k])) - len(' '.join(pal[k:]))))
            renglones = [' '.join(pal[:corte]), ' '.join(pal[corte:])]
        else:
            renglones = [l2]
        for k, r in enumerate(renglones):
            texto_c(dd, W, H * .40 + (150 + 115 * k) * S, r,
                    ajustar_fuente(dd, r, lambda s: mont(s, 'ExtraBold'), int(96 * S), W * .86), fill=ACC, sombra=sombra_txt)
        if g == 'elige':
            for k in range(3):     # flechas
                x = W / 2 - 90 * S + k * 90 * S
                y = H * .40 + 360 * S
                dd.polygon([(x - 25 * S, y - 35 * S), (x + 25 * S, y), (x - 25 * S, y + 35 * S)], fill=TXT)
        return fondo, img

    def escena_precio():
        fondo, img = fondo_de(productos[:1]), lienzo()
        dd = ImageDraw.Draw(img)
        texto_c(dd, W, H * .36, f'Lentes {linea}', mont(70 * S, 'ExtraBold'), fill=TXT, sombra=sombra_txt)
        f = ajustar_fuente(dd, texto_precio, lambda s: mont(s, 'Black'), int(160 * S), W * .9)
        texto_c(dd, W, H * .47, texto_precio, f, fill=ACC, sombra=sombra_txt)
        texto_c(dd, W, H * .58, 'Envío gratis*  ·  Contraentrega*', mont(44 * S, 'Bold'), fill=TXT, sombra=sombra_txt)
        nota(dd)
        return fondo, img

    def escena_packs():
        fondo, img = fondo_de(productos[:1]), lienzo()
        dd = ImageDraw.Draw(img)
        texto_c(dd, W, H * .18, 'Arma tu pack', script(120 * S), fill=ACC, sombra=sombra_txt)
        if estado and texto_modelos:
            texto_c(dd, W, H * .18 + 120 * S, texto_modelos,
                    ajustar_fuente(dd, texto_modelos, lambda s: mont(s, 'ExtraBold'), int(44 * S), W * .86), fill=TXT, sombra=sombra_txt)
        filas = [('1 par', soles(promo.get('precio_base', 55)))] + [(f"{pk['n']} pares", soles(pk['precio'])) for pk in promo.get('packs', [])]
        alto, y = 210 * S, H * .30
        for k, (a, pr) in enumerate(filas):
            yy = y + k * (alto + 36 * S)
            dd.rounded_rectangle([W * .12, yy, W * .88, yy + alto], radius=int(34 * S), fill=(255, 255, 255), outline=ACC, width=5)
            dd.text((W * .12 + 56 * S, yy + alto / 2), a, font=mont(62 * S, 'ExtraBold'), fill=(40, 30, 30), anchor='lm')
            dd.text((W * .88 - 56 * S, yy + alto / 2), pr, font=mont(92 * S, 'Black'), fill=ACC if sum(ACC) < 480 else (40, 30, 30), anchor='rm')
        nota(dd)
        return fondo, img

    def escena_cierre():
        fondo, img = fondo_de(productos[-1:]), lienzo()
        dd = ImageDraw.Draw(img)
        y = H * .26
        if v['cierre'] == 'comenta':
            texto_c(dd, W, y, 'Comenta tu', mont(110 * S, 'Black'), fill=TXT, sombra=sombra_txt)
            texto_c(dd, W, y + 130 * S, 'favorito', script(150 * S), fill=ACC, sombra=sombra_txt)
            texto_c(dd, W, y + 300 * S, f'#1 al #{n_total}' if v['texto'] == 'numerado' else 'y te lo enviamos',
                    mont(54 * S, 'Bold'), fill=TXT2, sombra=sombra_txt)
            y += 470 * S
        elif v['cierre'] == 'responde':
            texto_c(dd, W, y, 'Responde con', mont(100 * S, 'Black'), fill=TXT, sombra=sombra_txt)
            texto_c(dd, W, y + 130 * S, 'tu favorito', script(140 * S), fill=ACC, sombra=sombra_txt)
            texto_c(dd, W, y + 270 * S, 'y te lo enviamos', mont(54 * S, 'Bold'), fill=TXT2, sombra=sombra_txt)
            y += 420 * S
        else:
            texto_c(dd, W, y, 'KM Lentes', script(140 * S), fill=ACC, sombra=sombra_txt)
            y += 200 * S
        if v['precio'] == 'al_final' and texto_precio:
            f = ajustar_fuente(dd, texto_precio, lambda s: mont(s, 'Black'), int(120 * S), W * .9)
            texto_c(dd, W, y, texto_precio, f, fill=TXT, sombra=sombra_txt)
            y += 150 * S
        texto_c(dd, W, y, 'Envío gratis a todo el Perú*', mont(48 * S, 'Bold'), fill=TXT, sombra=sombra_txt)
        if estado:
            texto_c(dd, W, y + 80 * S, 'Contraentrega: pagas al recibir*', mont(48 * S, 'Bold'), fill=TXT, sombra=sombra_txt)
            y += 230 * S
            pastilla(dd, W / 2, y, 'Pide por WhatsApp', mont(50 * S, 'ExtraBold'), (37, 211, 102), (255, 255, 255), S=S)
            texto_c(dd, W, y + 120 * S, '936 041 531', mont(78 * S, 'Black'), fill=TXT, sombra=sombra_txt)
            texto_c(dd, W, y + 205 * S, 'kmlentes.pe', mont(46 * S, 'SemiBold'), fill=ACC, sombra=sombra_txt)
        else:
            # TikTok/Reels: sin WhatsApp, teléfono ni web (pedido del usuario, 25-dic-2026: TikTok lo penaliza)
            y += 170 * S
            pastilla(dd, W / 2, y, 'Escríbenos y pide el tuyo', mont(54 * S, 'ExtraBold'), ACC,
                     (255, 255, 255) if sum(ACC) < 500 else (20, 20, 20), S=S)
            texto_c(dd, W, y + 130 * S, 'Dinos el número de tu lente', mont(42 * S, 'Medium'), fill=TXT2, sombra=sombra_txt)
        nota(dd)
        return fondo, img

    estaticas = []
    for tipo, _, dato in escenas:
        estaticas.append({'gancho': escena_gancho, 'precio': escena_precio, 'packs': escena_packs,
                          'cierre': escena_cierre}[tipo]() if tipo != 'producto' else escena_producto(dato))

    # ---------- animación
    def zoom(img, k):
        if k <= 1.001:
            return img
        w, h = int(W * k), int(H * k)
        z = img.resize((w, h), Image.BILINEAR)
        return z.crop(((w - W) // 2, (h - H) // 2, (w - W) // 2 + W, (h - H) // 2 + H))

    def vivo(idx, lt):
        """Escena idx en su tiempo local lt: fondo + partículas detrás, fotos y textos delante, zoom suave."""
        fondo, capa = estaticas[idx]
        im = fondo.copy()
        if part is not None:
            part.dibujar(im, inicios[idx] + lt)
        tipo, dur, dato = escenas[idx]
        if tipo == 'producto' and dato in completas:
            # se aleja de pantalla completa (lado H) al tamaño final en el primer 60 % de la escena
            e = ease(min(1, lt / (dur * .6)))
            lado = int(H + (LADO_COMPLETA - H) * e)
            cy = int(H / 2 + (CY_COMPLETA - H / 2) * e)
            f = completas[dato].resize((lado, lado), Image.BILINEAR)
            im.alpha_composite(f, ((W - lado) // 2, cy - lado // 2)) if lado <= W else \
                im.alpha_composite(f.crop(((lado - W) // 2, 0, (lado - W) // 2 + W, lado)), (0, cy - lado // 2))
            if e >= .999:
                im.alpha_composite(capa)
            elif e > .6:                       # el texto entra con fundido cuando la foto ya casi se acomodó
                c = capa.copy()
                k = (e - .6) / .4
                c.putalpha(c.split()[3].point(lambda a: int(a * k)))
                im.alpha_composite(c)
            return im
        im.alpha_composite(capa)
        return zoom(im, 1 + .035 * min(1, lt / dur))

    def mezclar(a, b, x):
        tr = v['transicion']
        e = ease(x)
        if tr == 'fundido':
            return Image.blend(a.convert('RGB'), b.convert('RGB'), e)
        if tr == 'flash':
            out = b.convert('RGB') if x >= .5 else a.convert('RGB')
            blanco = 1 - abs(x - .5) * 2
            return Image.blend(out, Image.new('RGB', (W, H), (255, 255, 255)), blanco * .85)
        if tr == 'zoom':
            bz = zoom(b, 1.35 - .35 * e).convert('RGB')
            return Image.blend(a.convert('RGB'), bz, e)
        if tr == 'rebote':
            k = max(.4, min(1.08, .6 + .48 * math.sin(e * math.pi * .75) / math.sin(math.pi * .75)))
            fondo = a.convert('RGB').filter(ImageFilter.GaussianBlur(8 * e))
            bb = b.convert('RGB').resize((int(W * k), int(H * k)), Image.BILINEAR)
            fondo.paste(bb, ((W - bb.width) // 2, (H - bb.height) // 2))
            return fondo
        lienzo = Image.new('RGB', (W, H))
        if tr == 'deslizar':
            dx = int(W * e)
            lienzo.paste(a.convert('RGB'), (-dx, 0))
            lienzo.paste(b.convert('RGB'), (W - dx, 0))
            return lienzo
        if tr == 'subir':
            dy = int(H * e)
            lienzo.paste(a.convert('RGB'), (0, -dy))
            lienzo.paste(b.convert('RGB'), (0, H - dy))
            return lienzo
        # cortina: b se revela de izquierda a derecha con borde de acento
        lienzo = a.convert('RGB')
        xw = int(W * e)
        if xw > 0:
            lienzo.paste(b.convert('RGB').crop((0, 0, xw, H)), (0, 0))
            ImageDraw.Draw(lienzo).rectangle([xw - int(10 * S), 0, xw, H], fill=ACC)
        return lienzo

    def cuadro(t):
        idx = max(i for i, s0 in enumerate(inicios) if s0 <= t + 1e-9)
        lt = t - inicios[idx]
        actual = vivo(idx, lt)
        if idx > 0 and lt < T_TR:
            previo = vivo(idx - 1, escenas[idx - 1][1] + lt)
            return mezclar(previo, actual, lt / T_TR)
        return actual

    audio = ruta_audio or salida.rsplit('.', 1)[0] + '.wav'
    musica = musica or musica_mod.aleatoria(rnd, estilo="estandar")
    musica_mod.sintetizar(musica, duracion, audio)
    try:
        renderizar(cuadro, duracion, W, H, salida, audio=audio, capturas=capturas)
    finally:
        if not ruta_audio:
            try:
                os.remove(audio)
            except OSError:
                pass
    return {'duracion': duracion, 'musica': musica, 'variante': v}
