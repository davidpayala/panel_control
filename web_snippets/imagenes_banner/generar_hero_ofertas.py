"""Imagen del encabezado de /lentes-de-contacto-en-oferta/ (26-dic-2026): NL154 natural, FL081B fantasía y SL001 esclera, solo recortadas.
Uso: .venv/bin/python web_snippets/imagenes_banner/generar_hero_ofertas.py"""
import re,os,io,requests
from PIL import Image,ImageDraw
os.chdir(os.path.dirname(os.path.abspath(__file__)))
def web(k,i):
    p=requests.get('https://kmlentes.pe/wp-json/wc/store/v1/products',params={'sku':k},timeout=40).json()[0]
    return Image.open(io.BytesIO(requests.get(re.sub(r'-\d+x\d+(\.\w+)$',r'\1',p['images'][i]['src']),timeout=40).content)).convert('RGB')
def rec(im,w,h,x0,y0,x1):
    W,H=im.size;return im.resize((w,h),Image.LANCZOS,box=(x0*W,y0*H,x1*W,y0*H+(x1-x0)*W*h/w))
def red(im,r):
    m=Image.new('L',(im.width*4,im.height*4),0);ImageDraw.Draw(m).rounded_rectangle((0,0,m.width-1,m.height-1),r*4,fill=255);im=im.convert('RGBA');im.putalpha(m.resize(im.size,Image.LANCZOS));return im
A=Image.new('RGBA',(1290,1032),(0,0,0,0))
A.paste(red(rec(web('NL154',1),1290,620,.2,.12,.98),36),(0,0));A.paste(red(rec(web('FL081B',0),635,392,.17,.2,.83),28),(0,640));A.paste(red(rec(web('SL001',1),635,392,.42,.17,.86),28),(655,640))
A.save('hero-ofertas.webp',quality=84,method=6)
