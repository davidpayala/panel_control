"""Tarjetas de la portada (26-dic-2026): una sola foto recortada por categoría, sin texto (el título va debajo en la página).
Uso: .venv/bin/python web_snippets/imagenes_categorias/tarjetas_portada.py"""
import glob, io, os, re
import requests
from PIL import Image
AQUI = os.path.dirname(os.path.abspath(__file__))


def web(sku):
    p = requests.get('https://kmlentes.pe/wp-json/wc/store/v1/products', params={'sku': sku}, timeout=40).json()[0]
    u = re.sub(r'-\d+x\d+(\.\w+)$', r'\1', p['images'][0]['src'])
    return Image.open(io.BytesIO(requests.get(u, timeout=40).content))


def tarjeta(nombre, im, x0, y0, x1):  # recorte 736:640, en fracciones de la foto
    im = im.convert('RGB'); W, H = im.size; w = (x1 - x0) * W
    im.resize((1104, 960), Image.LANCZOS, box=(x0 * W, y0 * H, x1 * W, y0 * H + w * 640 / 736)).save(
        os.path.join(AQUI, f'km-tarjeta-{nombre}.webp'), quality=82, method=6)


tarjeta('naturales', Image.open(glob.glob(os.path.expanduser('~/catalogo_proveedor/004*/1_alto_valor/01_alto.*'))[0]), .1, 0, .9)
tarjeta('fantasia', web('FL027F'), .17, .12, .85)
tarjeta('accesorios', web('EL034'), .1, .08, .98)
