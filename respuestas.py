"""
⚡ Respuestas clásicas para los clientes (tabla respuestas_guardadas).

Se editan en Campañas → ⚡ Respuestas y se usan con el botón «⚡ Respuestas» del Chat.
Los textos llevan variables ({packs}, {hasta}, {nombre}…) que se llenan al momento con la promoción vigente,
así no hay que corregirlos al cambiar de temporada. Solo las de estado 'aprobada' salen en el Chat y en
pedido_cli.py respuestas (consulta de Claude).
"""
import re
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import text

import promos
from database import engine

CATEGORIAS = ["Saludo y catálogo", "Precios y promoción", "Envío Lima", "Envío provincia", "Pago",
              "Datos del pedido", "Seguimiento y cierre", "Por mayor", "Otros"]
VARIABLES = {
    "nombre": "Primer nombre del cliente",
    "saludo": "Buenos días / Buenas tardes / Buenas noches",
    "promo": "Nombre de la promoción vigente",
    "packs": "1 par S/… · 2 pares S/… · 3 pares S/…",
    "precio": "Precio de 1 par",
    "hasta": "«Válido hasta el …» (vacío si la promoción no tiene fecha de fin)",
    "regalo": "Regalo de la promoción",
    "dia_envio": "«el día de mañana», o el siguiente día de reparto si mañana es domingo o feriado",
    "monto": "Monto por cobrar del cliente; si no hay, queda [MONTO] para completar",
    "clave": "Queda [CLAVE] para completar a mano",
}
# Feriados sin reparto (mes, día); solo afecta al texto de {dia_envio}.
FERIADOS = {(1, 1), (5, 1), (7, 28), (7, 29), (12, 25)}
DIAS = ["lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"]
_PENDIENTE = re.compile(r"\[[A-ZÁÉÍÓÚÑ ]+\]")
_VARIABLE = re.compile(r"\{([a-z_]+)\}")


def asegurar():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS respuestas_guardadas (
            id SERIAL PRIMARY KEY, titulo TEXT NOT NULL UNIQUE, categoria TEXT NOT NULL, texto TEXT NOT NULL,
            temporada TEXT NOT NULL DEFAULT '', estado TEXT NOT NULL DEFAULT 'borrador',
            usos INTEGER NOT NULL DEFAULT 0, actualizado TIMESTAMP DEFAULT NOW())"""))


def listar(solo_chat=False):
    """Todas, o solo las aprobadas que tocan en la temporada activa (solo_chat)."""
    with engine.connect() as c:
        filas = [dict(f) for f in c.execute(text("SELECT * FROM respuestas_guardadas")).mappings()]
    if solo_chat:
        import temporadas
        activa = temporadas.estado()["activa"]
        filas = [f for f in filas if f["estado"] == "aprobada" and f["temporada"] in ("", activa)]
    orden = {k: i for i, k in enumerate(CATEGORIAS)}
    return sorted(filas, key=lambda f: (orden.get(f["categoria"], 99), -f["usos"], f["titulo"].lower()))


def variables_desconocidas(texto):
    return sorted({v for v in _VARIABLE.findall(texto or "") if v not in VARIABLES})


def guardar(titulo, categoria, texto, temporada="", estado="aprobada", id_=None):
    titulo, texto = (titulo or "").strip(), (texto or "").strip()
    if not titulo or not texto:
        raise ValueError("Faltan el título o el texto.")
    malas = variables_desconocidas(texto)
    if malas:
        raise ValueError("Estas variables no existen: " + ", ".join("{%s}" % v for v in malas))
    datos = {"t": titulo, "c": categoria, "x": texto, "te": temporada or "", "e": estado, "i": id_}
    with engine.begin() as c:
        if c.execute(text("SELECT 1 FROM respuestas_guardadas WHERE titulo = :t AND id <> COALESCE(:i, 0)"), datos).scalar():
            raise ValueError(f"Ya existe una respuesta con el título «{titulo}».")
        if id_:
            c.execute(text("""UPDATE respuestas_guardadas SET titulo = :t, categoria = :c, texto = :x, temporada = :te,
                              estado = :e, actualizado = NOW() WHERE id = :i"""), datos)
        else:
            c.execute(text("""INSERT INTO respuestas_guardadas (titulo, categoria, texto, temporada, estado)
                              VALUES (:t, :c, :x, :te, :e)"""), datos)


def aprobar_borradores():
    with engine.begin() as c:
        return c.execute(text("UPDATE respuestas_guardadas SET estado = 'aprobada' WHERE estado = 'borrador'")).rowcount


def borrar(id_):
    with engine.begin() as c:
        c.execute(text("DELETE FROM respuestas_guardadas WHERE id = :i"), {"i": int(id_)})


def sumar_uso(id_):
    with engine.begin() as c:
        c.execute(text("UPDATE respuestas_guardadas SET usos = usos + 1 WHERE id = :i"), {"i": int(id_)})


# ------------------------------------------------------------------------------ texto final
def primer_nombre(nombre):
    """«🌻katherine fasabi 12» → «Katherine»; vacío si no parece un nombre (número, inicial, «Cliente Nuevo»)."""
    p = re.sub(r"^[\W\d_]+|[\W_]+$", "", (str(nombre or "").strip().split() or [""])[0])
    return p.capitalize() if p.isalpha() and 2 < len(p) <= 12 and p.lower() != "cliente" else ""


def _dia_envio(hoy):
    d = hoy + timedelta(days=1)
    while d.weekday() == 6 or (d.month, d.day) in FERIADOS:
        d += timedelta(days=1)
    return "el día de mañana" if d == hoy + timedelta(days=1) else f"el día {DIAS[d.weekday()]}"


def valores(nombre="", monto=0, ahora=None, promo=None):
    ahora = ahora or datetime.now(ZoneInfo("America/Lima"))
    d = promo or promos.leer_promo()
    vigente = promos.vigente(d)
    base = f"1 par {promos.soles(d['precio_base'])}"
    hasta = ""
    if vigente and d.get("hasta"):
        from temporadas import MESES
        f = datetime.strptime(d["hasta"], "%Y-%m-%d")
        hasta = f"Válido hasta el {f.day} de {MESES[f.month - 1]}"
    return {
        "nombre": primer_nombre(nombre),
        "saludo": "Buenos días" if ahora.hour < 12 else "Buenas tardes" if ahora.hour < 19 else "Buenas noches",
        "promo": f"{promos.emoji(d)} {d.get('nombre', 'Promo')}" if vigente else "",
        "packs": " · ".join([base] + ([f"{p['n']} pares {promos.soles(p['precio'])}" for p in promos.packs_ordenados(d)]
                                      if vigente else [])),
        "precio": promos.soles(d["precio_base"]),
        "hasta": hasta,
        "regalo": (d.get("regalo") or "") if vigente else "",
        "dia_envio": _dia_envio(ahora.date()),
        "monto": promos.soles(monto) if monto and float(monto) > 0 else "[MONTO]",
        "clave": "[CLAVE]",
    }


def rellenar(texto, v):
    """Pone los valores. Si todas las variables de una línea están vacías y solo queda puntuación, la línea se quita."""
    lineas = []
    for linea in (texto or "").split("\n"):
        nueva = _VARIABLE.sub(lambda m: v.get(m.group(1), m.group(0)), linea)
        if nueva != linea:
            if not re.search(r"\w", nueva):
                continue
            nueva = re.sub(r" +([,.!?])", r"\1", re.sub(r" {2,}", " ", nueva)).strip()
        lineas.append(nueva)
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lineas)).strip()


def para_automatica(texto):
    """Texto de una respuesta automática (webhook) con la promoción vigente. Nunca deja salir una variable sin llenar:
    si algo falla, quita las líneas que las llevan."""
    if "{" not in (texto or ""):
        return texto
    try:
        lleno = rellenar(texto, valores())
    except Exception as e:
        print(f"[respuestas] no se pudo llenar la respuesta automática: {e}", flush=True)
        lleno = texto
    lineas = [x for x in lleno.split("\n") if not _VARIABLE.search(x) and not _PENDIENTE.search(x)]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lineas)).strip()


def pendientes(texto):
    """Espacios que faltan completar a mano ([MONTO], [CLAVE]…): con ellos no se envía."""
    return sorted(set(_PENDIENTE.findall(texto or "")))
