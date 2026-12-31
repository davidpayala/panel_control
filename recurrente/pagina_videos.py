"""🎬 Página kmlentes.pe/videos: los lentes de los videos de TikTok (y Reels) con su número.

Cada video automático de TikTok muestra un número (#1…#10) en cada lente (videos/plantillas/variable.py) y
el texto de los Reels de FB/IG enlaza aquí (en TikTok no, desde el 25-dic-2026). Esta página lista los videos de los últimos DIAS días, del más nuevo al
más viejo, con cada lente numerado igual que en el video: foto, nombre, precio y botón a su ficha en la web
(o a WhatsApp si el lente no está publicado). Si el video ya está en TikTok, enlaza al video.

Cron diario 07:05 (después de videos_diarios 05:35 y tiktok_metricas 06:55, que vincula el post de TikTok).
Uso: python recurrente/pagina_videos.py [--seco] [--desde=AAAA-MM-DD] (--seco guarda el HTML en /tmp/pagina_videos.html sin subir)
"""
import datetime
import html
import json
import os
import sys
import urllib.parse

import requests
from dotenv import load_dotenv
from sqlalchemy import text

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)
load_dotenv(os.path.join(RAIZ, '.env'))
from database import engine  # noqa: E402

DIAS = 14
DESDE = datetime.date(2026, 12, 21)     # primer día con el número (#n) en cada lente del video
SLUG = 'videos'
TITULO = 'Los lentes de nuestros videos'
CASOS = {'tiktok_naturales': 'Lentes naturales', 'tiktok_fantasia': 'Lentes de fantasía'}
WSP = '51936041531'
TIKTOK = 'https://www.tiktok.com/@km.lentes'
MESES = ['enero', 'febrero', 'marzo', 'abril', 'mayo', 'junio', 'julio', 'agosto', 'septiembre', 'octubre',
         'noviembre', 'diciembre']


def videos(desde=DESDE):
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT v.id, v.fecha, v.caso, v.skus, v.variante, t.post_id
            FROM videos_generados v LEFT JOIN tiktok_publicaciones t ON t.id_video = v.id
            WHERE v.caso = ANY(:casos) AND v.fecha >= CURRENT_DATE - :d AND v.fecha >= :desde AND v.fecha <= CURRENT_DATE
            ORDER BY v.fecha DESC, v.caso DESC"""), {'casos': list(CASOS), 'd': DIAS, 'desde': desde}).mappings().all()
    return [dict(f) for f in filas]


def numeros(v):
    """Mismo número que muestra el video (cuenta regresiva: del último al primero)."""
    var = v['variante'] if isinstance(v['variante'], dict) else json.loads(v['variante'] or '{}')
    n = len(v['skus'] or [])
    return [(n - i if var.get('gancho') == 'cuenta_regresiva' else i + 1) for i in range(n)]


def productos_web(skus):
    u = os.getenv('WOO_LENTES_URL').rstrip('/') + '/wp-json/wc/v3/products'
    a = (os.getenv('WOO_LENTES_KEY'), os.getenv('WOO_LENTES_SECRET'))
    res, lista = {}, sorted(set(skus))
    for i in range(0, len(lista), 50):
        r = requests.get(u, params={'sku': ','.join(lista[i:i + 50]), 'per_page': 100, 'status': 'publish',
                                    '_fields': 'sku,name,permalink,price,images,stock_status'}, auth=a, timeout=90)
        r.raise_for_status()
        for p in r.json():
            res[p['sku'].upper()] = p
    return res


def fecha_txt(f):
    return f'{f.day} de {MESES[f.month - 1]}'


def tarjeta(num, sku, p, v):
    e = html.escape
    if p:
        import imagenes_producto as ip
        img = ip.foto_publicidad(p) or ''   # nunca la foto de la caja
        nombre = e(html.unescape(p['name']))
        precio = f"S/ {float(p['price']):.0f}" if p.get('price') else ''
        agotado = p.get('stock_status') == 'outofstock'
        boton = (f'<a class="km-v-btn" href="{e(p["permalink"])}">{"Ver (agotado)" if agotado else "Ver y comprar"}</a>')
        foto = f'<img src="{e(img)}" alt="{nombre}" loading="lazy" width="300" height="300">' if img else ''
    else:
        nombre, precio, foto = e(sku), '', ''
        boton = ''
    msg = f'Hola, quiero el lente #{num} del video del {fecha_txt(v["fecha"])} ({sku})'
    wsp = f'https://wa.me/{WSP}?text={urllib.parse.quote(msg)}'
    return (f'<div class="km-v-card"><span class="km-v-num">#{num}</span>{foto}'
            f'<p class="km-v-nombre">{nombre}</p><p class="km-v-precio">{precio}</p>'
            f'{boton}<a class="km-v-wsp" href="{e(wsp)}" target="_blank" rel="noopener">Pedir por WhatsApp</a></div>')


CSS = """<style>
.km-v-intro{text-align:center;max-width:680px;margin:0 auto 1.5em}
.km-v-video{margin:2.2em 0 1em}
.km-v-video h2{font-size:1.35em;margin:0 0 .2em}
.km-v-sub{margin:0 0 1em;opacity:.8;font-size:.95em}
.km-v-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(160px,1fr));gap:14px}
.km-v-card{position:relative;border:1px solid #e6e6e6;border-radius:14px;padding:10px;text-align:center;background:#fff}
.km-v-card img{width:100%;height:auto;aspect-ratio:1;object-fit:cover;border-radius:10px}
.km-v-num{position:absolute;top:8px;left:8px;background:#1d1d1f;color:#fff;font-weight:800;border-radius:999px;padding:3px 11px;font-size:1.05em;z-index:1}
.km-v-nombre{font-weight:600;font-size:.92em;margin:.5em 0 .1em;line-height:1.25}
.km-v-precio{font-weight:800;margin:0 0 .5em}
.km-v-btn,.km-v-wsp{display:block;border-radius:999px;padding:7px 10px;font-size:.85em;font-weight:700;text-decoration:none;margin-top:6px}
.km-v-btn{background:#1d1d1f;color:#fff!important}
.km-v-wsp{background:#25d366;color:#fff!important}
.km-v-dias{display:flex;flex-wrap:wrap;gap:8px;justify-content:center;margin:0 0 1em}
.km-v-dias a{border:1px solid #ccc;border-radius:999px;padding:4px 12px;font-size:.85em;text-decoration:none}
</style>"""


def construir(vids, web):
    e = html.escape
    partes = [CSS, '<div class="km-v-intro"><p>¿Viste un lente en nuestros videos de '
              f'<a href="{TIKTOK}" target="_blank" rel="noopener">TikTok</a>? Busca el video por su fecha y el '
              '<strong>número</strong> que aparece en la foto del lente.</p></div>']
    anclas = []
    secciones = []
    for v in vids:
        if not v['skus']:
            continue
        ancla = f'v{v["fecha"]:%Y%m%d}-{"nat" if v["caso"] == "tiktok_naturales" else "fan"}'
        etiqueta = f'{fecha_txt(v["fecha"])} · {CASOS[v["caso"]].replace("Lentes ", "")}'
        anclas.append(f'<a href="#{ancla}">{e(etiqueta)}</a>')
        sub = f'{len(v["skus"])} lentes'
        if v.get('post_id'):
            sub += f' · <a href="{TIKTOK}/video/{e(str(v["post_id"]))}" target="_blank" rel="noopener">ver el video en TikTok</a>'
        pares = sorted(zip(numeros(v), v['skus']))
        tarjetas = ''.join(tarjeta(n, s, web.get(s.upper()), v) for n, s in pares)
        secciones.append(f'<section class="km-v-video" id="{ancla}"><h2>Video del {fecha_txt(v["fecha"])}: '
                         f'{CASOS[v["caso"]].lower()}</h2><p class="km-v-sub">{sub}</p>'
                         f'<div class="km-v-grid">{tarjetas}</div></section>')
    if not secciones:
        secciones.append('<p style="text-align:center">Pronto verás aquí los lentes de nuestros próximos videos.</p>')
    partes.append(f'<nav class="km-v-dias">{"".join(anclas[:20])}</nav>')
    partes += secciones
    cuerpo = '\n'.join(partes)
    return f'<!-- wp:html -->\n{cuerpo}\n<!-- /wp:html -->'


def subir(contenido):
    s = requests.Session()
    s.auth = (os.getenv('WP_USER'), os.getenv('WP_APP_PASSWORD'))
    B = 'https://kmlentes.pe/wp-json/wp/v2/pages'
    r = s.get(B, params={'slug': SLUG, 'status': 'publish,draft,private', 'context': 'edit'}, timeout=60)
    r.raise_for_status()
    previas = r.json()
    datos = {'title': TITULO, 'content': contenido, 'status': 'publish', 'slug': SLUG,
             'excerpt': 'Todos los lentes de contacto de nuestros videos de TikTok, con su número, precio y enlace de compra.'}
    if previas:
        p = previas[0]
        if p['content']['raw'].strip() == contenido.strip():
            print('sin cambios:', p['link'])
            return p['link']
        r = s.post(f"{B}/{p['id']}", json=datos, timeout=90)
    else:
        r = s.post(B, json=datos, timeout=90)
    r.raise_for_status()
    print('publicada:', r.json()['link'])
    return r.json()['link']


def main():
    desde = next((datetime.date.fromisoformat(a.split('=', 1)[1]) for a in sys.argv if a.startswith('--desde=')), DESDE)
    vids = videos(desde)
    web = productos_web([s for v in vids for s in (v['skus'] or [])])
    contenido = construir(vids, web)
    faltan = sorted({s for v in vids for s in (v['skus'] or []) if s.upper() not in web})
    print(datetime.datetime.now().isoformat(timespec='minutes'), f'{len(vids)} videos, {len(web)} lentes en la web',
          f'(sin ficha web, solo WhatsApp: {", ".join(faltan)})' if faltan else '')
    if '--seco' in sys.argv:
        open('/tmp/pagina_videos.html', 'w').write(contenido)
        print('HTML en /tmp/pagina_videos.html')
        return
    subir(contenido)


if __name__ == '__main__':
    main()
