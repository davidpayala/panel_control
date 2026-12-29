"""Página con la campaña lista para copiar + instrucciones para Claude en Chrome. Uso: .venv/bin/python google_ads/pagina.py"""
import base64, html, io, os, zipfile
from PIL import Image
from campana import *
validar()
e = html.escape
def bloque(titulo, cuerpo, i=[0]):
    i[0] += 1
    return f'<section class="copia"><header><h3>{e(titulo)}</h3><button type="button" data-c="t{i[0]}">Copiar</button></header><pre id="t{i[0]}">{e(cuerpo)}</pre></section>'
def grupo(g):
    claves = '\n'.join(k + (f'   → {W}{url_clave(g, k)}' if url_clave(g, k) else '') for k in g['claves'])
    return (f"Página de destino: {W}{g['url']}\nRuta visible: {' / '.join(g['ruta'])}\n\nPalabras clave:\n{claves}\n\nTítulos:\n" + '\n'.join(g['titulos'])
            + '\n\nDescripciones:\n' + '\n'.join(g['desc']))
enl = '\n'.join(f'{t} | {a} | {b} | {W}{u}' for t, a, b, u in ENLACES)
PROMPT = f"""Ayúdame a crear una campaña en Google Ads (ads.google.com) con mi cuenta ya abierta. Usa mi cuenta NUEVA, la que está en dólares (USD), no la antigua 982-947-9027. Antes de empezar, dime el número de la cuenta y confirma que su moneda es USD y su zona horaria Lima. Todos los montos de abajo están en dólares.
REGLAS: no ingreses datos de pago ni aceptes cobros, eso lo hago yo. No aceptes recomendaciones automáticas ni campañas «inteligentes» o Máximo rendimiento. Antes de publicar, muéstrame el resumen y espera mi «sí». Con mi «sí», publícala y déjala ACTIVA. Si Analytics tarda en mostrar «clic_whatsapp», no frenes la campaña por eso.

1. Medición: vincula Google Analytics (propiedad 481796346) con Google Ads. En Analytics marca «clic_whatsapp» como evento clave (si todavía no aparece, avísame y sigue). En Google Ads impórtalo como conversión principal, recuento «Una».
2. Comprueba que el etiquetado automático esté activado.
3. Campaña nueva → sin objetivo → Búsqueda. Nombre: {CAMP['nombre']}
4. Oferta: Maximizar clics, con límite de CPC máximo de US$ {CAMP['cpc']}.
5. Redes: SOLO Búsqueda de Google. Desmarca socios de búsqueda y Red de Display.
6. Ubicación: Perú, opción «Presencia: personas que están en Perú». Idioma: español.
7. Desactiva la concordancia amplia, la IA Max y los textos creados automáticamente.
8. Fechas: desde hoy hasta el 6 de enero de 2027 inclusive (pon la fecha de fin). Horario: todos los días de 8:00 a 22:00.
9. Presupuesto: si aparece «presupuesto total de la campaña», US$ 42 en total. Si no, US$ {CAMP['presupuesto']} diarios.
   Es para 9 días contando el 29 de diciembre. Si se activa el 30, pon US$ 5.25 diarios; si es el 31, US$ 6.
10. Opciones de URL → sufijo de URL final: {SUFIJO}
11. Crea estos {len(GRUPOS)} grupos, cada uno con un anuncio de búsqueda adaptable. Los corchetes son concordancia exacta y las comillas, de frase. Si una palabra lleva «→», esa es su URL final propia.

""" + '\n\n'.join(f"=== GRUPO: {g['nombre']} ===\n{grupo(g)}" for g in GRUPOS) + f"""

12. Palabras negativas de la campaña (concordancia de frase):
{', '.join(NEGATIVAS)}

13. Enlaces de sitio (texto | descripción 1 | descripción 2 | URL):
{enl}

14. Textos destacados: {', '.join(DESTACADOS)}
15. Imágenes: las subo yo desde el ZIP. Dime cuándo.
Al final, dime qué quedó hecho, qué rechazó Google y qué falta."""
def mini(n):
    im = Image.open(os.path.join(AQUI, 'imagenes', n + '-horizontal.jpg')); im.thumbnail((520, 300)); b = io.BytesIO(); im.save(b, 'JPEG', quality=80)
    return f'<img alt="{n.replace("-", " ")}" src="data:image/jpeg;base64,{base64.b64encode(b.getvalue()).decode()}">'
g0 = GRUPOS[0]
P = f'''<!DOCTYPE html><html lang="es"><head><meta charset="utf-8"><title>Campaña Google lentes</title>
<meta name="claude:search" content="Campaña de Google Ads lista para copiar: palabras clave, textos de anuncios, negativas, enlaces e imágenes de lentes de contacto. Trae los pasos, el presupuesto y la regla para pausar, con botones para copiar.">
<meta name="viewport" content="width=device-width,initial-scale=1">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Roboto:wght@400;500;800&display=swap"><style>
:root{{color-scheme:light dark;--bg:light-dark(#fff,#0b1f30);--ink:light-dark(#0d2b45,#e8f2f6);--b:light-dark(#0b4a66,#0a3a52);--l:light-dark(#c9d9e1,#2c4a60);--a:light-dark(#096385,#8fe0d5)}}
:root[data-theme=light]{{color-scheme:light}}:root[data-theme=dark]{{color-scheme:dark}}
*{{box-sizing:border-box;min-width:0}}body{{margin:0;background:var(--bg);color:var(--ink);font:16px/1.55 Roboto,Arial,sans-serif;overflow-x:clip}}
.band{{padding:clamp(28px,4vw,56px) max(5vw,16px)}}.band>*{{max-width:1160px;margin-inline:auto}}
.top{{background:var(--b);color:#fff}}.top>div{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,320px),1fr));gap:32px;align-items:center}}
h1{{font-size:clamp(32px,5vw,50px);line-height:1.05;margin:0 0 14px}}h2{{font-size:28px;line-height:1.15;margin:0 0 16px}}h3{{margin:0;font-size:18px}}p{{max-width:68ch}}
.ad{{background:#fff;color:#202124;border-radius:12px;padding:20px;font-family:Arial,sans-serif}}.ad small{{font-size:13px;color:#4d5156}}.ad b{{display:block;color:#1a0dab;font-size:20px;font-weight:400;line-height:1.3;margin:6px 0}}.ad p{{margin:0;font-size:14px;color:#4d5156}}
ol{{padding-left:22px;margin:0}}li{{margin-bottom:12px;max-width:72ch}}
.num{{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:20px}}.num b{{display:block;font-size:34px;line-height:1.1;color:var(--a)}}
.copia{{border-top:1px solid var(--l);padding:18px 0}}.copia header{{display:flex;justify-content:space-between;align-items:center;gap:12px}}
button{{min-height:44px;padding:0 20px;border:0;border-radius:8px;background:#096385;color:#fff;font:500 16px Roboto,Arial,sans-serif;cursor:pointer}}button:focus-visible{{outline:3px solid #8fe0d5;outline-offset:2px}}
pre{{white-space:pre-wrap;overflow-wrap:anywhere;font:15px/1.55 Roboto,Arial,sans-serif;margin:12px 0 0;max-height:360px;overflow:auto}}
.fotos{{display:grid;grid-template-columns:repeat(auto-fill,minmax(min(100%,230px),1fr));gap:12px}}img{{width:100%;display:block;border-radius:8px}}
</style></head><body>
<div class="band top"><div><div><h1>Campaña de Google para vender lentes</h1><p>US$50 en Búsqueda, desde hoy hasta el 6 de enero, para aprovechar el pago de fin de mes. Todo está escrito: solo falta activar la cuenta, pagar y publicar.</p></div>
<div class="ad"><small>Patrocinado · kmlentes.pe › {g0['ruta'][0]} › {g0['ruta'][1]}</small><b>{e(g0['titulos'][0])} | {e(g0['titulos'][4])}</b><p>{e(g0['desc'][0])}</p><p style="margin-top:10px"><small>Ejemplo aproximado; Google combina los textos.</small></p></div></div></div>
<div class="band"><div class="num"><div><b>US$42</b>para anuncios, si a los US$50 les cobran IGV</div><div><b>US${CAMP['cpc']}</b>máximo por clic para empezar</div><div><b>7 ventas</b>de un par, o 4 de dos, recuperan lo invertido</div><div><b>US$21</b>gastados con menos de 5 chats: se pausa</div></div></div>
<div class="band" style="padding-top:0"><h2>Lo que te toca hacer</h2><ol>
<li>Crea la cuenta nueva en dólares, con zona horaria de Lima. Si te ofrece crear una campaña en ese momento, sáltala: la correcta se crea en el paso 3.</li>
<li>Agrega el pago tú mismo. Si te deja pagar por adelantado, carga solo los US$50: así no puede gastar de más.</li>
<li>Copia la instrucción de abajo en Claude en Chrome. Te mostrará el resumen y la activará solo con tu «sí».</li>
<li>Sube las imágenes del ZIP. Si la cuenta es muy nueva, Google puede no permitirlas aún; la campaña funciona sin ellas.</li>
<li>Actívala hoy mismo si puedes: Google revisa los anuncios antes de mostrarlos y puede tardar un día hábil. Contesta rápido los chats que empiecen con «Hola, vi sus lentes en Google».</li></ol>
<p>Si solo existe el presupuesto diario, Google puede gastar hasta el doble en un día. Mira el gasto a diario. Si al segundo día con el anuncio aprobado casi no hay clics, sube el máximo por clic de US$0.14 a US$0.23.</p></div>
<div class="band" style="padding-top:0"><h2>Instrucción completa para Claude en Chrome</h2>{bloque('Copia todo esto', PROMPT)}</div>
<div class="band" style="padding-top:0"><h2>Por partes, si la creas a mano</h2>{''.join(bloque('Grupo: ' + g['nombre'], grupo(g)) for g in GRUPOS)}{bloque('Palabras negativas', chr(10).join(NEGATIVAS))}{bloque('Enlaces de sitio', enl)}{bloque('Textos destacados', chr(10).join(DESTACADOS))}{bloque('Sufijo de URL final', SUFIJO)}</div>
<div class="band" style="padding-top:0"><h2>Imágenes del anuncio</h2><p>Sin texto ni logos, como pide Google. En el ZIP cada una viene horizontal y cuadrada.</p><div class="fotos">{''.join(mini(n) for n in IMAGENES.values())}</div></div>
<script>{{for(const b of document.querySelectorAll('[data-c]'))b.addEventListener('click',async()=>{{const p=document.getElementById(b.dataset.c);try{{await navigator.clipboard.writeText(p.textContent);b.textContent='Copiado'}}catch{{getSelection().selectAllChildren(p);b.textContent='Seleccionado'}}setTimeout(()=>b.textContent='Copiar',2000)}})}}</script></body></html>'''
open(os.path.join(AQUI, 'pagina.html'), 'w', encoding='utf-8').write(P)
with zipfile.ZipFile(os.path.join(AQUI, 'campana_google_kmlentes.zip'), 'w') as z:
    z.write(os.path.join(AQUI, 'campana_lentes.csv'), 'campana_lentes.csv')
    for f in sorted(os.listdir(os.path.join(AQUI, 'imagenes'))): z.write(os.path.join(AQUI, 'imagenes', f), 'imagenes/' + f)
