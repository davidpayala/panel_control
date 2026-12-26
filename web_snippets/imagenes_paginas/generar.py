"""Fotos de Naturales y Fantasía (26-dic-2026), solo recortadas del catálogo web. Salen en nf/ y se suben como lentes-<nombre>.webp.
Requiere src/SKU_n.png (foto n del producto, tamaño original) y km-portada-cajas.webp junto al script."""
import os
from PIL import Image,ImageDraw
O=lambda f:Image.open('src/'+f+'.png').convert('RGB')
def rec(im,w,h,x0,y0,x1):
    W,H=im.size;y1=y0*H+(x1-x0)*W*h/w;assert y1<=H,(y1/H);return im.resize((w,h),Image.LANCZOS,box=(x0*W,y0*H,x1*W,y1))
def red(im,r):
    m=Image.new('L',(im.width*4,im.height*4),0);ImageDraw.Draw(m).rounded_rectangle((0,0,m.width-1,m.height-1),r*4,fill=255);im=im.convert('RGBA');im.putalpha(m.resize(im.size,Image.LANCZOS));return im
os.makedirs('nf',exist_ok=True)
def hero(n,a,b,c):
    A=Image.new('RGBA',(1290,1032),(0,0,0,0))
    for (f,x0,y0,x1),(w,h,r,p) in zip((a,b,c),((1290,620,36,(0,0)),(635,392,28,(0,640)),(635,392,28,(655,640)))): A.paste(red(rec(O(f),w,h,x0,y0,x1),r),p)
    A.save(f'nf/hero-{n}.webp',quality=84,method=6)
hero('naturales',('NL201A_0',.08,.13,.95),('NL228A_0',.1,.1,.9),('NL201C_0',.1,.12,.9))
hero('fantasia',('FL027D_1',.2,.12,.95),('FL081D_0',.2,.28,.8),('FL027E_1',.2,.17,.8))
for n,f in dict(miel='NL226A_1',azul='NL201A_1',gris='NL201C_1',marron='NL228A_1',verde='NL244B_1').items(): rec(O(f),800,700,.17,.28,.87).save(f'nf/col-{n}.webp',quality=82,method=6)
def t(n,f,x0,y0,x1,w=1104,h=828): rec(O(f),w,h,x0,y0,x1).save(f'nf/{n}.webp',quality=82,method=6)
t('sub-todos','NL226A_0',.1,.1,.9);t('sub-circle','KL098_2',.22,.17,.76);t('sub-miopia','NL192A_0',.1,.12,.95)
Image.open('km-portada-cajas.webp').save('nf/marca-freshlady.webp',quality=82,method=6)
t('marca-meetone','NL018L_2',.1,.12,.95);t('marca-otras','NL030A_0',.12,.09,.92)
for n,f,x0,y0,x1 in [('fan-estandar','FL027D_0',.18,.28,.94),('fan-escleras','SL009_0',.2,.12,.95),('fan-naruto','FL002B_1',.1,.27,.9),('fan-kimetsu','FL016B_0',.1,.13,.95)]: t(n,f,x0,y0,x1,1240,700)
fs=sorted(os.listdir('nf'));s=Image.new('RGB',(6*310,-(-len(fs)//6)*300),'#0b4a66');d=ImageDraw.Draw(s)
for i,f in enumerate(fs):
    m=Image.open('nf/'+f).convert('RGBA');m.thumbnail((300,280));s.paste(m,(i%6*310,i//6*300),m);d.text((i%6*310,i//6*300+282),f+f' {os.path.getsize("nf/"+f)//1024}KB',fill='white')
s.save('nf_hoja.png')
