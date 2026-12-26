"""Fotos de las secciones de la portada (26-dic-2026): catálogo, cajas y liquidación. Fotos del proveedor y del catálogo, solo recortadas.
Uso: .venv/bin/python web_snippets/imagenes_banner/generar_secciones.py"""
import re,io,glob,os,requests
from PIL import Image
os.chdir(os.path.dirname(os.path.abspath(__file__)))
R=os.path.expanduser('~/catalogo_proveedor/')
def web(sku):
    p=requests.get('https://kmlentes.pe/wp-json/wc/store/v1/products',params={'sku':sku},timeout=40).json()[0]
    return Image.open(io.BytesIO(requests.get(re.sub(r'-\d+x\d+(\.\w+)$',r'\1',p['images'][0]['src']),timeout=40).content))
def rec(im,w,h,x0,y0,x1):
    im=im.convert('RGB');W,H=im.size;y1=y0*H+(x1-x0)*W*h/w;assert y1<=H,(y1,H)
    return im.resize((w,h),Image.LANCZOS,box=(x0*W,y0*H,x1*W,y1))
f=lambda n:Image.open(glob.glob(R+n+'*/1_alto_valor/01_alto.*')[0])
g=16;cw,ch=632,430;m=Image.new('RGB',(cw*2+g,ch*2+g),'white')
for i,(n,x0,y0,x1) in enumerate([('154',.05,.02,.95),('002',.08,.05,.98),('169',.05,.08,.95),('008',.08,.08,.98)]): m.paste(rec(f(n),cw,ch,x0,y0,x1),(i%2*(cw+g),i//2*(ch+g)))
m.save('km-portada-catalogo.webp',quality=82,method=6)
caja=Image.open(glob.glob(R+'137*/*/01_regular.jpg')[0])
rec(caja,1280,960,0,.12,1).save('km-portada-cajas.webp',quality=82,method=6)
rec(web('NL153'),1280,960,.1,.115,.86).save('km-portada-oferta.webp',quality=82,method=6)
