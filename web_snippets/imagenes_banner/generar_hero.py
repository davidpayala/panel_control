"""Imagen de inicio de kmlentes.pe (26-dic-2026): serie FreshLady Najia, fotos del proveedor solo recortadas.
Uso: .venv/bin/python web_snippets/imagenes_banner/generar_hero.py"""
import glob,os
from PIL import Image,ImageDraw
R=os.path.expanduser('~/catalogo_proveedor/')
F=lambda n,f:Image.open(glob.glob(R+n+'*/1_alto_valor/'+f+'.*')[0]).convert('RGB')
az,ve,ma,gr=F('157','02_alto'),F('156','01_alto'),F('155','01_alto'),F('158','02_alto')
def crop(im,w,h,cx,cy,z):  # z = ancho del recorte (fracción)
    W,H=im.size;cw=W*z;ch=cw*h/w
    if ch>H: ch=H;cw=ch*w/h
    x=min(max(W*cx-cw/2,0),W-cw);y=min(max(H*cy-ch/2,0),H-ch)
    return im.resize((w,h),Image.LANCZOS,box=(x,y,x+cw,y+ch))
def red(im,r):
    m=Image.new('L',(im.width*4,im.height*4),0);ImageDraw.Draw(m).rounded_rectangle((0,0,m.width-1,m.height-1),r*4,fill=255)
    im=im.convert('RGBA');im.putalpha(m.resize(im.size,Image.LANCZOS));return im
W,H,g=1290,1032,20
A=Image.new('RGBA',(W,H),(0,0,0,0));hb=640;t=(W-2*g)//3;hs=H-hb-g
A.paste(red(crop(az,W,hb,.55,.47,1),36),(0,0))
for i,(im,cx,cy) in enumerate([(ve,.53,.51),(ma,.53,.51),(gr,.48,.49)]):
    A.paste(red(crop(im,t,hs,cx,cy,.68),28),(i*(t+g),hb+g))
A.save(os.path.join(os.path.dirname(os.path.abspath(__file__)),'hero-lentes-de-contacto-colores.webp'),quality=84,method=6)
