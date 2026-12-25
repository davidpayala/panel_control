"""Crea las plantillas de temporada iniciales (Navidad 2026 y Estándar) a partir de lo que está puesto hoy.
Se corrió una vez el 25-dic-2026. No pisa plantillas que ya existan."""
import json
import os
import sys

DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(os.path.dirname(DIR)))
import promos  # noqa: E402
import temporadas as tp  # noqa: E402


def html(n):
    return open(os.path.join(DIR, f"pagina_{n}.html"), encoding="utf-8").read()


NOTAS_NAVIDAD = (
    "Antes de usarla: (1) si cambian los precios, hay que rehacer el banner de la portada, porque los lleva escritos en la imagen "
    "(también revisa la barra superior y el texto alternativo). (2) La imagen que sale al compartir la web, las fichas navideñas, "
    "la nieve y los colores ya están guardados en la web. (3) El video recap para clientes es aparte: "
    "se genera de nuevo con las compras de ese año.")

existentes = {p["clave"] for p in tp.listar()}
vivo = tp._vivo()
if "navidad" not in existentes:
    tp.guardar("navidad", "🎄 Navidad", {
        "promo": vivo["promo"], "videos": {**vivo["videos"], "musica_estilo": "navidad"},
        "pagina": {"titulo": "Promo Navidad: lentes de contacto {packs}",
                   "extracto": "Promo Navidad en lentes de contacto de color: {packs}, con envío gratis a todo el Perú. Válido hasta el {hasta}.",
                   "contenido": html("navidad")},
        "notas": NOTAS_NAVIDAD})
if tp.ESTANDAR not in existentes:
    tp.guardar(tp.ESTANDAR, "✨ Estándar", {
        "promo": {**promos.DEFECTO, "precio_base": vivo["promo"]["precio_base"], "packs": vivo["promo"]["packs"],
                  "regalo": vivo["promo"]["regalo"], "envio": vivo["promo"]["envio"]},
        "videos": {"plantillas": ["estandar"], "musica_estilo": "estandar",
                   "texto_estado": "✨ Dale brillo a tu mirada. Escríbenos y elige tus lentes 👀💫"},
        "pagina": {"titulo": "Promociones en lentes de contacto de color",
                   "extracto": "Lentes de contacto de color naturales y de fantasía desde {base}, con envío gratis a todo el Perú y "
                               "contraentrega en Lima. Mira las promociones vigentes.",
                   "contenido": html("estandar")},
        "notas": ""})
if not tp._leer_ajuste(tp.CLAVE_ESTADO):
    tp._guardar_ajuste("videos_auto", {**tp._leer_ajuste("videos_auto"), "musica_estilo": "navidad"})
    tp._guardar_ajuste(tp.CLAVE_ESTADO, {**tp.estado(), "activa": "navidad"})
# copia en el repositorio
for p in tp.listar():
    with open(os.path.join(DIR, f"plantilla_{p['clave']}.json"), "w", encoding="utf-8") as f:
        json.dump({"nombre": p["nombre"], **p["datos"]}, f, ensure_ascii=False, indent=2)
print(tp.estado(), [p["nombre"] for p in tp.listar()])
