"""Campaña de Búsqueda de Google Ads (29-dic-2026 al 6-ene-2027): valida límites y genera el CSV de Google Ads Editor + imágenes.
Uso: .venv/bin/python google_ads/campana.py   (las imágenes van sin texto: Google rechaza las que lo llevan)"""
import csv, json, os
from PIL import Image
AQUI = os.path.dirname(os.path.abspath(__file__)); FOTOS = os.path.join(AQUI, '..', 'web_snippets', 'imagenes_paginas')
W = 'https://kmlentes.pe'
# Montos en DÓLARES: la cuenta nueva se creó en USD (29-dic-2026; 1 USD ≈ S/ 3.50)
CAMP = dict(nombre='KM | Búsqueda | Lentes fin de mes', presupuesto='4.70', cpc='0.14', inicio='2026-12-29', fin='2027-01-06')
SUFIJO = 'utm_source=google&utm_medium=cpc&utm_campaign=lentes-fin-de-mes&utm_term={keyword}'
COMUN_T = ['Envío Gratis a Todo el Perú', 'En Lima Pagas al Recibir', 'Estuche de Regalo', 'Asesoría por WhatsApp', 'KM Lentes Perú']
PACK_T = ['1 Par S/55 - 2 Pares S/100', '3 Pares por S/150']
GRUPOS = [
 dict(nombre='FreshLady', url='/lentes-de-contacto-freshlady/', ruta=('freshlady', 'lentes'),
  claves=['[freshlady lentes de contacto]', '[fresh lady lentes de contacto]', '[lentes de contacto freshlady]', '"lentes freshlady"', '"lentes de contacto fresh lady"'],
  titulos=['Lentes FreshLady en Perú', 'Lentes de Contacto FreshLady', 'FreshLady: Todos los Tonos', 'Con Registro Sanitario'] + PACK_T + COMUN_T,
  desc=['Lentes FreshLady de color natural. Un par S/55, dos S/100. Envío gratis a todo el Perú.',
        'Verdes, grises, azules, miel y marrones. Registro sanitario DM23897E. Estuche de regalo.',
        'En Lima pagas al recibir. A provincia, envío gratis por agencia. Escríbenos por WhatsApp.',
        '¿No sabes qué tono elegir? Te asesoramos por WhatsApp antes de comprar.']),
 dict(nombre='Lentes de color', url='/lentes-naturales/', ruta=('lentes', 'de-color'),
  claves=['[lentes de contacto de color]', '[lentes de contacto de colores]', '[lentes de contacto naturales]', '"comprar lentes de contacto de color"', '"lentes de contacto de color precio"', '"pupilentes de color"'],
  titulos=['Lentes de Contacto de Color', 'Lentes de Color Naturales', 'Más de 250 Modelos', 'Verdes, Grises, Azules y Miel'] + PACK_T + COMUN_T,
  desc=['Más de 250 modelos de lentes de color natural. Un par S/55, dos pares S/100. Envío gratis.',
        'Verdes, grises, azules, miel y marrones, con o sin contorno. Estuche de regalo.',
        'En Lima pagas al recibir. A provincia, envío gratis por agencia. Escríbenos por WhatsApp.',
        '¿No sabes qué tono elegir? Te asesoramos por WhatsApp antes de comprar.']),
 dict(nombre='Por color', url='/lentes-naturales/', ruta=('lentes', 'naturales'),
  claves=['[lentes de contacto verdes]', '[lentes de contacto azules]', '[lentes de contacto grises]', '[lentes de contacto color miel]', '[lentes de contacto marrones]'],
  urls={'verdes': '/lentes-naturales/lentes-de-contacto-verdes/', 'azules': '/lentes-naturales/lentes-de-contacto-azules/', 'grises': '/gris/', 'miel': '/lentes-naturales/lentes-de-contacto-de-color-miel/', 'marrones': '/marron-chocolate/'},
  titulos=['Lentes Verdes, Grises y Azules', 'Lentes Color Miel y Marrón', 'Lentes de Contacto de Color', 'Con o Sin Contorno'] + PACK_T + COMUN_T,
  desc=['Elige tu tono: verde, gris, azul, miel o marrón. Un par S/55, dos S/100. Envío gratis.',
        'Lentes de color natural, con o sin contorno. Estuche de regalo con cada par.',
        'En Lima pagas al recibir. A provincia, envío gratis por agencia. Escríbenos por WhatsApp.',
        'Mándanos una foto por WhatsApp y te ayudamos a elegir el tono.']),
 dict(nombre='Con medida', url='/lentes-para-miopia/', ruta=('lentes', 'con-medida'),
  claves=['"lentes de contacto de color con medida"', '"lentes de contacto con medida de color"', '"lentes de contacto de color con aumento"', '"lentes de contacto de color para miopia"', '"pupilentes con medida"'],
  titulos=['Lentes de Color con Medida', 'Para Miopía: -0.50 a -8.00', 'S/100 el Par con Medida', 'Consulta tu Medida', 'FreshLady con Medida'] + COMUN_T,
  desc=['Lentes de color con medida para miopía. S/100 el par, con envío gratis a todo el Perú.',
        'Escríbenos tu medida por WhatsApp y te decimos qué modelos hay disponibles.',
        'En Lima pagas al recibir. A provincia, envío gratis por agencia. Estuche de regalo.',
        'FreshLady con registro sanitario DM23897E. Verdes, grises, azules, miel y marrones.']),
]
NEGATIVAS = '''gratis|cosplay|halloween|disfraz|anime|sharingan|naruto|fantasia|esclera|acuvue|air optix|freshlook|solotica|bausch|biofinity|lentes de sol|monturas|optica|opticas|astigmatismo|hipermetropia|progresivos|multifocales|liquido|solucion|estuche|trabajo|empleo|curso|como poner|como ponerse|como quitar|como limpiar|que son|son malos|riesgos|filtro|dibujo|photoshop|operacion|mercado libre|falabella|aliexpress|shein|temu|segunda mano'''.split('|')
ENLACES = [('Promociones', '2 pares S/100 y 3 pares S/150', 'Precios sin medida', '/promociones/'),
           ('Lentes con Medida', 'Para miopía: -0.50 a -8.00', 'S/100 el par', '/lentes-para-miopia/'),
           ('Lentes FreshLady', 'Con registro sanitario', 'Verdes, grises, miel y más', '/lentes-de-contacto-freshlady/'),
           ('Envíos y Pagos', 'Gratis a todo el Perú', 'En Lima pagas al recibir', '/envios/')]
DESTACADOS = ['Envío gratis', 'Paga al recibir en Lima', 'Estuche de regalo', 'Más de 250 modelos', 'Yape y tarjeta', 'Asesoría por WhatsApp']
IMAGENES = {'sub-todos': 'rostro-ojos-verdes', 'marca-otras': 'rostro-natural', 'marca-meetone': 'rostro-gris', 'sub-miopia': 'rostro-miel',
            'col-verde': 'ojo-verde', 'col-azul': 'ojo-azul', 'col-gris': 'ojo-gris', 'col-miel': 'ojo-miel'}

def validar():
    mal = []
    def v(t, n, que):
        if len(t) > n: mal.append(f'{que} {len(t)}>{n}: {t}')
    for g in GRUPOS:
        assert 3 <= len(g['titulos']) <= 15 and len(set(g['titulos'])) == len(g['titulos']) and 2 <= len(g['desc']) <= 4, g['nombre']
        [v(t, 30, 'título') for t in g['titulos']]; [v(t, 90, 'descripción') for t in g['desc']]; [v(t, 15, 'ruta') for t in g['ruta']]
    for t, a, b, _ in ENLACES: v(t, 25, 'enlace'); v(a, 35, 'enlace'); v(b, 35, 'enlace')
    [v(t, 25, 'destacado') for t in DESTACADOS]
    claves = [k for g in GRUPOS for k in g['claves']]; assert len(claves) == len(set(claves))
    for k in claves:
        for n in NEGATIVAS:
            if f' {n} ' in f" {k.strip(chr(34) + '[]')} ": mal.append(f'la negativa «{n}» bloquea {k}')
    if mal: raise SystemExit('\n'.join(mal))

def url_clave(g, k):
    return next((u for c, u in g.get('urls', {}).items() if c in k), None)

def escribir_csv():
    filas = [{'Campaign': CAMP['nombre'], 'Campaign Type': 'Search', 'Networks': 'Google search', 'Campaign Daily Budget': CAMP['presupuesto'],
              'Languages': 'es', 'Bid Strategy Type': 'Maximize clicks', 'Maximum CPC bid limit': CAMP['cpc'], 'Start Date': CAMP['inicio'],
              'End Date': CAMP['fin'], 'Final URL suffix': SUFIJO, 'Campaign Status': 'Paused'},
             {'Campaign': CAMP['nombre'], 'Location': 'Peru', 'ID': '2604'}]
    filas += [{'Campaign': CAMP['nombre'], 'Keyword': n, 'Criterion Type': 'Campaign Negative Phrase'} for n in NEGATIVAS]
    for g in GRUPOS:
        b = {'Campaign': CAMP['nombre'], 'Ad Group': g['nombre']}
        filas.append({**b, 'Max CPC': CAMP['cpc'], 'Ad Group Status': 'Enabled'})
        for k in g['claves']:
            u = url_clave(g, k)
            filas.append({**b, 'Keyword': k.strip('"[]'), 'Criterion Type': 'Exact' if k[0] == '[' else 'Phrase', **({'Final URL': W + u} if u else {})})
        filas.append({**b, 'Ad type': 'Responsive search ad', 'Final URL': W + g['url'], 'Path 1': g['ruta'][0], 'Path 2': g['ruta'][1],
                      **{f'Headline {i}': t for i, t in enumerate(g['titulos'], 1)}, **{f'Description {i}': t for i, t in enumerate(g['desc'], 1)}})
    filas += [{'Campaign': CAMP['nombre'], 'Link Text': t, 'Description Line 1': a, 'Description Line 2': b, 'Final URL': W + u} for t, a, b, u in ENLACES]
    filas += [{'Campaign': CAMP['nombre'], 'Callout text': t} for t in DESTACADOS]
    cols = list(dict.fromkeys(c for f in filas for c in f))
    with open(os.path.join(AQUI, 'campana_lentes.csv'), 'w', newline='', encoding='utf-8-sig') as h:
        w = csv.DictWriter(h, cols); w.writeheader(); w.writerows(filas)
    return len(filas)

def imagenes():
    for origen, nombre in IMAGENES.items():
        im = Image.open(os.path.join(FOTOS, f'lentes-{origen}.webp')).convert('RGB'); a, b = im.size
        alto = round(a / 1.91); y = round((b - alto) * .42); lado = min(a, b); x = (a - lado) // 2
        im.crop((0, y, a, y + alto)).save(os.path.join(AQUI, 'imagenes', f'{nombre}-horizontal.jpg'), quality=92)
        im.crop((x, 0, x + lado, lado)).save(os.path.join(AQUI, 'imagenes', f'{nombre}-cuadrada.jpg'), quality=92)

if __name__ == '__main__':
    validar(); print('filas CSV', escribir_csv()); imagenes()
