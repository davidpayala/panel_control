"""Imagen para compartir la portada (og:image 1200x630) cuando no hay temporada.
Uso: .venv/bin/python web_snippets/og/generar_og_normal.py"""
import base64, io, os
from PIL import Image
from playwright.sync_api import sync_playwright
AQUI = os.path.dirname(os.path.abspath(__file__))
hero = os.path.join(AQUI, '..', 'imagenes_banner', 'hero-lentes-de-contacto-colores.webp')
d = base64.b64encode(open(hero, 'rb').read()).decode()
html = f"""<style>*{{margin:0;box-sizing:border-box}}body{{width:1200px;height:630px;display:flex;align-items:center;gap:44px;padding:0 48px;
background:linear-gradient(135deg,#0d2b45,#0b4a66 60%,#096385);color:#fff;font-family:Roboto,Montserrat,Arial,sans-serif}}
div{{flex:1}}b{{font-size:30px;color:#8fe0d5}}h1{{font-size:58px;line-height:1.1;margin:18px 0 24px;letter-spacing:-1px}}p{{font-size:28px;line-height:1.4;color:#d9e8f0}}img{{width:610px}}</style>
<div><b>kmlentes.pe</b><h1>Lentes de contacto en Perú</h1><p>Naturales y de fantasía.<br>Envío gratis en lentes a todo el Perú.</p></div><img src="data:image/webp;base64,{d}">"""
with sync_playwright() as p:
    b = p.chromium.launch(); g = b.new_page(viewport={'width': 1200, 'height': 630})
    g.set_content(html); g.wait_for_timeout(500); x = g.screenshot(); b.close()
Image.open(io.BytesIO(x)).convert('RGB').save(os.path.join(AQUI, 'og-kmlentes.jpg'), quality=86, optimize=True, progressive=True)
