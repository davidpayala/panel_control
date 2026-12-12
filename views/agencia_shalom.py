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


TIPOS_AGENCIA = ["Shalom", "Olva", "Otra"]


def tipo_de(agencia_nombre):
    a = str(agencia_nombre or "").lower()
    if not a or "shalom" in a:
        return "Shalom"
    return "Olva" if "olva" in a else "Otra"


def editor_agencia(prefijo, agencia_actual=None, sede_actual=None, shalom_actual=None, cont=None):
    """Elegir la agencia de un envío (fuera de st.form, para que reaccione al cambiar la opción):
    Shalom → agencia exacta de la lista (con dirección); Olva → sede; Otra → nombre y sede escritos a mano.
    Devuelve dict(agencia_nombre, sede_entrega, shalom_destino, falta) — «falta» explica qué completar."""
    cont = cont or st
    tipo_actual = tipo_de(agencia_actual)
    tipo = cont.radio("Agencia", TIPOS_AGENCIA, index=TIPOS_AGENCIA.index(tipo_actual), horizontal=True, key=f"{prefijo}_tipo")
    sede_previa = sede_actual if (isinstance(sede_actual, str) and tipo == tipo_actual) else ""
    if tipo == "Shalom":
        ag = selector(f"{prefijo}_sh", shalom_actual if isinstance(shalom_actual, str) else None, cont=cont)
        return {"agencia_nombre": "Shalom", "sede_entrega": sede_texto(ag) if ag else "",
                "shalom_destino": ag["nombre"] if ag else None, "falta": None if ag else "elige la agencia Shalom de destino"}
    if tipo == "Olva":
        sede = cont.text_input("Sede / dirección de Olva", sede_previa, key=f"{prefijo}_sede_olva")
        return {"agencia_nombre": "Olva", "sede_entrega": sede.strip()[:100], "shalom_destino": None,
                "falta": None if sede.strip() else "escribe la sede de Olva"}
    c1, c2 = cont.columns([40, 60])
    nombre = c1.text_input("Nombre de la agencia", agencia_actual if tipo_actual == "Otra" and isinstance(agencia_actual, str) else "",
                           key=f"{prefijo}_nom_otra", placeholder="Marvisur, Flores, Cruz del Sur…")
    sede = c2.text_input("Sede / dirección", sede_previa, key=f"{prefijo}_sede_otra")
    return {"agencia_nombre": nombre.strip()[:50], "sede_entrega": sede.strip()[:100], "shalom_destino": None,
            "falta": None if nombre.strip() else "escribe el nombre de la agencia"}
