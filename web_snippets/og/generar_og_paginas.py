"""Imágenes para compartir (og:image 1200x630) de Circle Lens, Grises, Marrones, Con medida y Accesorios, con el estilo de og-kmlentes.jpg.
Uso: .venv/bin/python web_snippets/og/generar_og_paginas.py   (luego subirlas a Medios y ponerlas en Rank Math)"""
import base64, io, os
from PIL import Image
from playwright.sync_api import sync_playwright
AQUI = os.path.dirname(os.path.abspath(__file__))
CAT = os.path.join(AQUI, '..', 'imagenes_categorias')
PAGINAS = {'circle-lens': ('km-sub-circle', 'Pupilentes grandes', 'Circle lens de 14.5 mm:<br>una mirada más grande.'),
           'gris': ('km-col-gris', 'Lentes de contacto grises', 'Naturales, con o sin contorno.'),
           'marron': ('km-col-marron', 'Lentes marrones y chocolate', 'Naturales, con o sin contorno.'),
           'con-medida': ('km-sub-miopia', 'Lentes de contacto con medida', 'Para miopía, de -0.50 a -8.00.'),
           'accesorios': ('km-cat-accesorios', 'Estuches y accesorios', 'Kits, líquidos y lavadores para cuidar tus lentes.')}
CSS = """*{margin:0;box-sizing:border-box}body{width:1200px;height:630px;display:flex;align-items:center;gap:44px;padding:0 48px;
background:linear-gradient(135deg,#0d2b45,#0b4a66 60%,#096385);color:#fff;font-family:Roboto,Montserrat,Arial,sans-serif}
div{flex:1}b{font-size:30px;color:#8fe0d5}h1{font-size:58px;line-height:1.1;margin:18px 0 24px;letter-spacing:-1px}
p{font-size:28px;line-height:1.4;color:#d9e8f0}img{width:600px;height:480px;object-fit:cover;border-radius:16px}"""
with sync_playwright() as p:
    b = p.chromium.launch(); g = b.new_page(viewport={'width': 1200, 'height': 630})
    for n, (img, t, sub) in PAGINAS.items():
        im = Image.open(os.path.join(CAT, img + '.webp')).convert('RGB')
        im = im.crop((0, 0, im.width, int(im.height * .795)))  # sin la franja con el nombre
        x = io.BytesIO(); im.save(x, 'PNG'); d = base64.b64encode(x.getvalue()).decode()
        g.set_content(f'<style>{CSS}</style><div><b>kmlentes.pe</b><h1>{t}</h1><p>{sub}</p></div><img src="data:image/png;base64,{d}">')
        g.wait_for_timeout(300)
        Image.open(io.BytesIO(g.screenshot())).convert('RGB').save(os.path.join(AQUI, f'og-{n}.jpg'), quality=86, optimize=True, progressive=True)
    b.close()
