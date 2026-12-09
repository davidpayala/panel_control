"""Selector de agencia Shalom para los datos de envío (ventas, seguimiento, botón de registro).

La lista sale de la tabla shalom_agencias (se actualiza sola el día 1 de cada mes con
`shalom_registro.py --actualizar-agencias`). Se busca por ciudad, distrito, nombre de la agencia
o por la dirección que da el cliente (ej. «Vigil 1636», «Jorge Basadre»).
"""
import streamlit as st
from sqlalchemy import text

from database import engine


@st.cache_data(ttl=3600, show_spinner=False)
def agencias(origen=False):
    """{nombre: datos} de las agencias activas de destino (o de origen)."""
    try:
        with engine.connect() as conn:
            filas = conn.execute(text(f"""
                SELECT nombre, departamento, provincia, distrito, lugar, direccion, horario, aereo
                FROM shalom_agencias WHERE activo AND {'es_origen' if origen else 'es_destino'}
                ORDER BY (departamento = 'LIMA') DESC, departamento, provincia, distrito, lugar
            """)).mappings().fetchall()
        return {f["nombre"]: dict(f) for f in filas}
    except Exception:
        return {}


def _limpio(s):
    return " ".join(str(s or "").split())


def etiqueta(a):
    """Texto de cada opción: incluye la dirección para poder buscar por ella."""
    if not a:
        return ""
    return (f"{_limpio(a['lugar'])} · {_limpio(a['distrito']).title()}, {_limpio(a['departamento']).title()}"
            f" — {_limpio(a['direccion']).title()}")


def sede_texto(a):
    """Lo que se guarda en direcciones.sede_entrega (máx. 100 caracteres)."""
    return f"{_limpio(a['lugar'])} - {_limpio(a['distrito']).title()}, {_limpio(a['departamento']).title()} · {_limpio(a['direccion']).title()}"[:100]


def selector(key, actual=None, cont=None, label="🏢 Agencia Shalom de destino (busca por ciudad, distrito o dirección):",
             ayuda=True, sugeridas=None):
    """Devuelve el dict de la agencia elegida (o None). `sugeridas` van primero en la lista."""
    cont = cont or st
    ags = agencias()
    if not ags:
        cont.caption("⚠️ Aún no está cargada la lista de agencias Shalom.")
        return None
    nombres = list(dict.fromkeys([n for n in (sugeridas or []) if n in ags] + list(ags)))
    idx = nombres.index(actual) if actual in ags else None
    elegido = cont.selectbox(label, nombres, index=idx, format_func=lambda n: etiqueta(ags.get(n)),
                             placeholder="Escribe ciudad, distrito o la dirección que te dio el cliente...", key=key)
    if elegido and ayuda:
        a = ags[elegido]
        cont.caption(f"📍 {_limpio(a['direccion']).title()} · 🕒 {(a['horario'] or '').title()}"
                     + (" · ✈️ tiene envío aéreo" if a['aereo'] else ""))
    return ags.get(elegido) if elegido else None
