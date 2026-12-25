"""🎁 Video «Recap del año» para clientes de lentes (Navidad 2026, pedido del usuario el 16-dic-2026).

Un video por cliente con los lentes que compró en el año, agradecimiento, saludo de Navidad y Año Nuevo
y cierre «te esperamos el próximo año». Sin precios ni promos (no es publicidad de venta).

Escenas (vertical 1080x1920):
  1. Portada (3.2 s): ¡Gracias, {Nombre}! + frase
  2. Una foto por modelo (2.2 s c/u, máx. 6): encabezado, foto, modelo y color
  3. Saludo (3.5 s): ¡Feliz Navidad! y próspero Año Nuevo
  4. Cierre (3.5 s): Te esperamos el próximo año + KM Lentes + web
Variante `fiestas=True`: «¡Felices fiestas!» (después de Navidad).
Variante `revendedor=True`: textos de proveedor/aliado en vez de «tus lentes».
"""
from PIL import Image, ImageDraw, ImageFilter

from videos import musica as musica_mod
from videos.motor import (Nieve, ajustar_fuente, ease, fondo_degradado, mont, pastilla, renderizar,
                          script, texto_c)

ROJO1, ROJO2 = (150, 16, 32), (70, 6, 16)
ORO = (244, 200, 90)
BLANCO = (255, 255, 255)
ROSA = (255, 225, 225)
VERDE = (37, 211, 102)

T_INTRO, T_FOTO, T_SALUDO, T_CIERRE = 3.2, 2.2, 3.5, 3.5
MAX_MODELOS = 6


def generar(productos, salida, nombre='', anio=2026, revendedor=False, musica=None, capturas=None, fiestas=False):
    """productos: [{imagen: PIL.Image, titulo, subtitulo}] (ya recortados a MAX_MODELOS).
    fiestas=True: «¡Felices fiestas!» en vez de «¡Feliz Navidad!» (envíos desde el 26-dic).
    Devuelve {'duracion', 'musica'}."""
    W, H = 1080, 1920
    n = len(productos)
    t_fotos_fin = T_INTRO + T_FOTO * n
    t_cierre = t_fotos_fin + T_SALUDO
    duracion = t_cierre + T_CIERRE

    fondo = fondo_degradado(W, H, ROJO1, ROJO2, marco=ORO).convert('RGBA')
    nieve = Nieve(W, H)

    LADO = 800
    fotos = [p['imagen'].resize((int(LADO * 1.08),) * 2, Image.LANCZOS) for p in productos]
    mascara = Image.new('L', (LADO, LADO), 0)
    ImageDraw.Draw(mascara).rounded_rectangle([0, 0, LADO - 1, LADO - 1], radius=36, fill=255)
    sombra = Image.new('RGBA', (LADO + 80, LADO + 80), (0, 0, 0, 0))
    ImageDraw.Draw(sombra).rounded_rectangle([40, 50, LADO + 40, LADO + 50], radius=40, fill=(0, 0, 0, 140))
    sombra = sombra.filter(ImageFilter.GaussianBlur(22))

    saludo = f'¡Gracias, {nombre}!' if nombre else '¡Gracias!'
    if revendedor:
        frase1, frase2 = 'por crecer con nosotros', f'este {anio}'
        encabezado = f'Tus favoritos del {anio}'
    else:
        frase1, frase2 = 'por elegirnos', f'este {anio}'
        encabezado = 'Tus lentes de este año' if n > 1 else 'Tu lente de este año'

    def lienzo(t):
        img = fondo.copy()
        nieve.dibujar(img, t)
        return img, ImageDraw.Draw(img)

    def intro(t):
        img, dd = lienzo(t)
        a = ease(t / .8)
        cy = H * .40
        texto_c(dd, W, cy - 40 * (1 - a), saludo, ajustar_fuente(dd, saludo, script, 124, W * .86), fill=ORO)
        if t > .6:
            b = ease((t - .6) / .7)
            texto_c(dd, W, cy + 170 + 30 * (1 - b), frase1, mont(60))
            texto_c(dd, W, cy + 245 + 30 * (1 - b), frase2, mont(60, 'ExtraBold'), fill=ORO)
        texto_c(dd, W, H - 150, 'KM Lentes', script(64), fill=BLANCO)
        return img

    def foto(t, i):
        img, dd = lienzo(t + 10)
        p = productos[i]
        lt = t - (T_INTRO + i * T_FOTO)
        texto_c(dd, W, 220, encabezado, ajustar_fuente(dd, encabezado, script, 80, W * .84), fill=ORO)
        z = 1.0 + .06 * (lt / T_FOTO)
        c = int(LADO * z)
        f = fotos[i].resize((c, c), Image.BILINEAR)
        off = (c - LADO) // 2
        f = f.crop((off, off, off + LADO, off + LADO))
        dx = int((1 - ease(lt / .35)) * W * .6)
        x0, y0 = (W - LADO) // 2 + dx, 360
        img.alpha_composite(sombra, (x0 - 40, y0 - 40))
        capa = Image.new('RGBA', (LADO, LADO))
        capa.paste(f, (0, 0))
        capa.putalpha(mascara)
        img.alpha_composite(capa, (x0, y0))
        dd = ImageDraw.Draw(img)
        dd.rounded_rectangle([x0 - 4, y0 - 4, x0 + LADO + 4, y0 + LADO + 4], radius=38, outline=BLANCO, width=6)
        yb = y0 + LADO + 120
        tit, sub = p.get('titulo') or '', p.get('subtitulo') or ''
        texto_c(dd, W, yb, tit, ajustar_fuente(dd, tit, lambda s: mont(s, 'ExtraBold'), 60, W * .86))
        if sub:
            texto_c(dd, W, yb + 80, sub, ajustar_fuente(dd, sub, lambda s: mont(s, 'Medium'), 48, W * .86), fill=ROSA)
        if n > 1:
            pastilla(dd, W / 2, yb + 230, f'{i + 1} de {n}', mont(36, 'Bold'), ORO, ROJO2, 30, 10)
        return img

    def felicitacion(t):
        img, dd = lienzo(t + 30)
        lt = t - t_fotos_fin
        a = ease(lt / .8)
        cy = H * .36
        t1 = '¡Felices fiestas!' if fiestas else '¡Feliz Navidad!'
        texto_c(dd, W, cy - 40 * (1 - a), t1, ajustar_fuente(dd, t1, script, 130, W * .88), fill=ORO)
        if lt > .7:
            b = ease((lt - .7) / .7)
            texto_c(dd, W, cy + 190 + 30 * (1 - b), 'y un próspero', mont(58))
            texto_c(dd, W, cy + 290 + 30 * (1 - b), f'Año Nuevo {anio + 1}', mont(84, 'Black'), fill=BLANCO)
        if lt > 1.4:
            c2 = ease((lt - 1.4) / .6)
            texto_c(dd, W, cy + 450 + 20 * (1 - c2), 'Que tu mirada siga brillando', mont(44, 'SemiBold'), fill=ROSA)
        return img

    def cierre(t):
        img, dd = lienzo(t + 50)
        lt = t - t_cierre
        y = H * .30
        if revendedor:
            l1, l2 = 'Seguimos contigo', f'en el {anio + 1}'
        else:
            l1, l2 = 'Te esperamos', 'el próximo año'
        e = ease(lt / .6)
        texto_c(dd, W, y + 30 * (1 - e), l1, mont(78, 'ExtraBold'))
        texto_c(dd, W, y + 110 + 30 * (1 - e), l2, mont(78, 'ExtraBold'), fill=ORO)
        if lt > .7:
            b = ease((lt - .7) / .6)
            texto_c(dd, W, y + 330 + 20 * (1 - b), 'KM Lentes', script(130), fill=ORO)
            texto_c(dd, W, y + 470, 'kmlentes.pe', mont(50, 'SemiBold'))
        if lt > 1.2:
            pastilla(dd, W / 2, y + 640, 'WhatsApp 936 041 531', mont(46, 'ExtraBold'), VERDE, BLANCO, 40, 16)
        return img

    def cuadro(t):
        if t < T_INTRO:
            return intro(t)
        if t < t_fotos_fin:
            return foto(t, min(n - 1, int((t - T_INTRO) // T_FOTO)))
        if t < t_cierre:
            return felicitacion(t)
        return cierre(t)

    audio = salida.rsplit('.', 1)[0] + '.wav'
    musica = musica or musica_mod.aleatoria(estilo="navidad")
    musica_mod.sintetizar(musica, duracion, audio)
    try:
        renderizar(cuadro, duracion, W, H, salida, audio=audio, capturas=capturas)
    finally:
        import os
        try:
            os.remove(audio)
        except OSError:
            pass
    return {'duracion': duracion, 'musica': musica}
