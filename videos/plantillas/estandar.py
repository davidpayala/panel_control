"""✨ Plantilla «Estándar» — el mismo carrusel de Navidad, con los colores de la marca y sin textos de temporada.

Es la que se usa cuando no hay evento (ver temporadas.py). La escena de packs solo aparece si hay una promo vigente.
"""
from videos.plantillas import navidad
from videos.plantillas.navidad import promo_vigente  # noqa: F401  (la usa recurrente/videos_diarios.py)
from videos.plantillas.variable import Particulas

NOMBRE = 'Estándar'
DESCRIPCION = 'Colores de KM Lentes, sin temporada: fotos de 2 s con precio y envío, y cierre. Sirve todo el año.'

ESTILO = {
    'fondo1': (9, 99, 133), 'fondo2': (13, 43, 69), 'brillo': (30, 135, 170), 'acento': (150, 226, 240),
    'suave': (214, 238, 246), 'nota': (200, 225, 235), 'precio_pack': (9, 99, 133),
    'particulas': lambda W, H: Particulas(W, H, 'brillos', (150, 226, 240)),
    'saludo': 'KM Lentes', 'titulo_packs': '', 'sub_packs': 'Combina modelos y colores', 'musica': 'estandar',
}


def vigente(hoy=None):
    return True


def generar(productos, salida, **kw):
    return navidad.generar(productos, salida, estilo=ESTILO, **kw)
