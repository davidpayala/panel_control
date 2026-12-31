"""
views/reporte_seo.py — Pestaña "SEO web" del módulo REPORTE.
Muestra el último reporte semanal de recurrente/reporte_seo.py (tabla seo_reportes):
indicadores vs semana anterior, acciones para Claude y para ti, y el análisis.
"""
import json

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine

ETIQUETAS = {
    "productos_visibles": "Productos visibles",
    "productos_en_sitemap": "Productos en el sitemap",
    "google_activos": "Activos en Google Shopping",
    "google_rechazados": "Rechazados en Google",
    "shopping_clics_7d": "Clics en Shopping (7 días)",
    "shopping_impresiones_7d": "Impresiones en Shopping (7 días)",
    "organico_clics_7d": "Clics orgánicos (7 días)",
    "organico_impresiones_7d": "Impresiones orgánicas (7 días)",
    "organico_posicion": "Posición media en Google",
    "resenas_aprobadas": "Reseñas aprobadas",
    "articulos_publicados": "Artículos del blog",
    "enlaces_rotos": "Enlaces internos rotos",
    "lcp_movil_ms": "Carga en celular (ms, peor página)",
    "bloqueo_movil_ms": "Bloqueo por scripts (ms)",
    "visitas_ga4_por_vista": "Visitas en Analytics por visita",
    "html_categoria_kb": "Peso HTML categoría (KB)",
}
MENOS_ES_MEJOR = {"google_rechazados", "enlaces_rotos", "organico_posicion", "lcp_movil_ms",
                  "bloqueo_movil_ms", "visitas_ga4_por_vista", "html_categoria_kb"}


def _dict(v):
    if isinstance(v, dict):
        return v
    try:
        return json.loads(v or "{}")
    except Exception:
        return {}


def _cargar(n=8):
    with engine.connect() as conn:
        if not conn.execute(text("SELECT to_regclass('public.seo_reportes')")).scalar():
            return []
        return conn.execute(text(
            "SELECT id, fecha, kpis, acciones, analisis, detalle FROM seo_reportes ORDER BY fecha DESC LIMIT :n"
        ), {"n": n}).fetchall()


def _render_pendientes(ult):
    """Pendientes al día: los del grupo «SEO» (#id) y los avisos del reporte (se comprueban solos y se cierran aquí)."""
    try:
        from recurrente import seo_avisos
        import seo_grupo
        avisos, grupo = seo_avisos.listar(), seo_grupo.abiertos("usuario")
    except Exception as e:   # sin la tabla de avisos, al menos se muestra lo que dice el reporte
        st.warning(f"No se pudieron cargar los pendientes al día ({str(e)[:120]}). Esto es lo que decía el reporte:")
        for quien, titulo in (("usuario", "🙋 Acciones para ti"), ("claude", "🤖 Acciones de Claude")):
            st.subheader(titulo)
            for a in _dict(ult.acciones).get(quien, []) or ["Nada pendiente"]:
                st.markdown(f"- {a}")
        return

    abiertos = [a for a in avisos if a["estado"] == "abierto"]
    mios = [a for a in abiertos if a["para"] == "usuario"]
    if any("google rechaza" in p["texto"].lower() for p in grupo):   # ya está como pendiente #id: no repetirlo
        mios = [a for a in mios if not a["texto"].startswith("Google rechaza")]
    c1, c2 = st.columns(2)
    with c1:
        st.subheader(f"🙋 Tus pendientes ({len(grupo) + len(mios)})")
        for p in grupo:
            t, b = st.columns([6, 1])
            t.markdown(f"**#{p['id']}** {p['texto']}" + (f"  \n_Cómo:_ {p['como']}" if p["como"] else ""))
            if b.button("✔", key=f"seo_pend_{p['id']}", help="Ya lo hice"):
                seo_grupo.cerrar_pendiente(p["id"], "hecho", "marcado en el panel")
                st.rerun()
        for a in mios:
            t, b = st.columns([6, 1])
            t.markdown(a["texto"])
            if b.button("✔", key=f"seo_aviso_{a['id']}", help="Ya está o no aplica"):
                seo_avisos.cerrar(a["id"], "marcado en el panel")
                st.rerun()
        if not grupo and not mios:
            st.success("Nada pendiente")
        if st.button("🔄 Comprobar ahora", key="seo_avisos_revisar", help="Consulta a Google y la web y quita lo ya resuelto"):
            with st.spinner("Comprobando en Google y en la web..."):
                n = seo_avisos.revisar(log=lambda _m: None)
            st.toast(f"{n[0]} resueltos · {n[1]} actualizados" + (f" · {n[2]} sin comprobar" if n[2] else ""))
            st.rerun()
    with c2:
        de_claude = [a for a in abiertos if a["para"] == "claude"]
        st.subheader(f"🤖 Pendientes de Claude ({len(de_claude)})")
        for a in de_claude or [{"texto": "Nada pendiente"}]:
            st.markdown(f"- {a['texto']}")
    cerrados = [a for a in avisos if a["estado"] == "cerrado"]
    if cerrados:
        with st.expander(f"✅ Resueltos desde el reporte ({len(cerrados)})"):
            for a in cerrados:
                st.markdown(f"- ~~{a['texto'][:160]}~~" + (f" — {a['nota']}" if a["nota"] else ""))


def render_reporte_seo():
    filas = _cargar()
    if not filas:
        st.info("Todavía no hay reportes SEO. Se generan cada sábado (o con: python recurrente/reporte_seo.py).")
        return

    ult = filas[0]
    k = _dict(ult.kpis)
    ant = k.pop("_semana_anterior", {}) or {}
    st.caption(f"Reporte del {ult.fecha:%d/%m/%Y %H:%M}")

    cols = st.columns(4)
    for i, (clave, etiqueta) in enumerate(ETIQUETAS.items()):
        valor = k.get(clave)
        previo = ant.get(clave)
        delta = None
        if isinstance(valor, (int, float)) and isinstance(previo, (int, float)):
            delta = round(valor - previo, 1)
        cols[i % 4].metric(etiqueta, "—" if valor is None else valor, delta,
                           delta_color="inverse" if clave in MENOS_ES_MEJOR else "normal")

    _render_pendientes(ult)

    if ult.analisis:
        st.subheader("📝 Análisis de la semana")
        st.markdown(ult.analisis)

    with st.expander("📊 Evolución semanal"):
        # Un reporte por día (si se generó más de uno, manda el más reciente): la fecha es el nombre de columna
        por_dia = {}
        for f in reversed(filas):
            kk = _dict(f.kpis)
            por_dia[f.fecha.strftime("%d/%m")] = {ETIQUETAS[c]: kk.get(c) for c in ETIQUETAS}
        hist = pd.DataFrame([{"Semana": d, **v} for d, v in por_dia.items()]).set_index("Semana").T
        hist = hist.apply(lambda col: col.map(lambda v: "—" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v)))
        st.dataframe(hist, use_container_width=True)

    det = _dict(ult.detalle)
    with st.expander("🔍 Detalle técnico"):
        rotos = (det.get("sitio") or {}).get("enlaces_rotos") or []
        if rotos:
            st.markdown("**Enlaces internos rotos**")
            st.dataframe(pd.DataFrame(rotos), hide_index=True, use_container_width=True)
        rech = (det.get("merchant") or {}).get("rechazados") or []
        if rech:
            st.markdown("**Rechazados en Google Shopping**")
            st.write(rech)
        sc = det.get("search_console") or {}
        if sc.get("disponible") and sc.get("top_busquedas"):
            st.markdown("**Búsquedas principales en Google**")
            st.dataframe(pd.DataFrame(sc["top_busquedas"]), hide_index=True, use_container_width=True)
        bq = det.get("busquedas") or {}
        if bq.get("temas"):
            st.markdown(f"**Búsquedas de Google → página destino** ({bq.get('periodo', '')})")
            st.dataframe(pd.DataFrame([{"Tema": t["tema"], "Estado": t["estado"], "Página destino": t["url"] or "¿?",
                                        "Impresiones": t["impresiones"], "Clics": t["clics"], "Posición": t["posicion"],
                                        "Llega a destino": f"{t.get('destino_pct', '—')} %",
                                        "Antes": (f"{(t.get('antes') or {}).get('destino_pct', '—')} % · pos "
                                                  f"{(t.get('antes') or {}).get('posicion', '—')}") if t.get("antes") else "—",
                                        "Cambio": {"mejora": "⬆️ mejora", "empeora": "⬇️ empeora", "igual": "＝",
                                                   "nuevo": "nuevo"}.get(t.get("cambio"), "—"),
                                        "Google muestra": ", ".join(f"{p} ({n} %)" for p, n in t["paginas_google"][:2])}
                                       for t in bq["temas"]]).astype(str), hide_index=True, use_container_width=True)
        if bq.get("nuevas"):
            st.markdown("**Búsquedas de lentes nuevas esta semana** (no aparecían la semana pasada)")
            st.dataframe(pd.DataFrame(bq["nuevas"], columns=["Búsqueda", "Impresiones (28 días)"]),
                         hide_index=True, use_container_width=True)
        pags = ((det.get("auditoria") or {}).get("navegador") or {}).get("paginas") or {}
        if pags:
            st.markdown("**Velocidad en celular (4G, CPU media)**")
            st.dataframe(pd.DataFrame([{"Página": n, "Carga principal (ms)": m.get("lcp_ms"),
                                        "Bloqueo (ms)": m.get("tbt_ms"), "Saltos (CLS)": m.get("cls"),
                                        "Peticiones": m.get("peticiones"), "KB": m.get("kb"),
                                        "Cargas del documento": m.get("cargas_del_documento"),
                                        "Visitas Analytics": m.get("ga4_page_view"),
                                        "Elemento principal": m.get("lcp_elemento")}
                                       for n, m in pags.items() if not m.get("error")]),
                         hide_index=True, use_container_width=True)
        top = (det.get("merchant") or {}).get("shopping_top_28d") or []
        if top:
            st.markdown("**Productos con más clics en Shopping (28 días)**")
            st.dataframe(pd.DataFrame(top), hide_index=True, use_container_width=True)
