"""🖼️ Catálogo → Fotos RAW: cuántas fotos de kmlentes.pe tienen su RAW (para regenerarlas con otro diseño)
y qué modelos faltan. Datos: fotos_web_estado (copia de la web) + imagenes_raw + busqueda_raw."""
import sys
import os

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "recurrente"))

ORIGEN = {"proveedor": "Catálogo del proveedor", "presentacion": "PowerPoint", "encontrada": "Internet (Yandex)",
          "panel": "Subida desde el panel"}


def _datos():
    with engine.connect() as c:
        try:
            fotos = pd.read_sql(text("""
                SELECT f.wp_media_id, f.sku, f.producto, f.categoria, f.posicion, f.src, f.actualizado,
                       r.raw, split_part(r.raw, '/', 1) AS origen
                FROM fotos_web_estado f
                LEFT JOIN imagenes_raw r ON r.wp_media_id = f.wp_media_id"""), c)
        except Exception:
            return None, None
        try:
            busq = pd.read_sql(text("""SELECT fecha, sku, resultado, raw, ancho, alto, detalle
                                       FROM busqueda_raw ORDER BY fecha DESC LIMIT 200"""), c)
        except Exception:
            busq = pd.DataFrame()
    return fotos, busq


def render_fotos_raw():
    st.markdown("#### 🖼️ Fotos RAW de la web")
    st.caption("Una foto con RAW se puede regenerar con un diseño nuevo. Las que faltan se completan solas cada noche "
               "(00:30: PowerPoint nuevos del Synology → biblioteca → Yandex) o subiéndolas en ✏️ Editar → Fotos en la web.")
    c_btn, c_info = st.columns([1, 3])
    if c_btn.button("🔄 Actualizar desde la web", key="raw_actualizar"):
        with st.spinner("Leyendo las fotos de kmlentes.pe..."):
            import buscar_raw
            n = buscar_raw.actualizar_estado_fotos()
        st.success(f"{n} fotos leídas")
    fotos, busq = _datos()
    if fotos is None or fotos.empty:
        st.info("Todavía no hay datos: pulsa «Actualizar desde la web».")
        return
    c_info.caption(f"Datos de la web al {fotos['actualizado'].max():%d/%m/%Y %H:%M}")

    fotos["con_raw"] = fotos["raw"].notna()
    total, con = len(fotos), int(fotos["con_raw"].sum())
    por_prod = fotos.groupby(["sku", "producto", "categoria"]).agg(
        fotos=("wp_media_id", "count"), con_raw=("con_raw", "sum"),
        principal_con_raw=("con_raw", lambda s: bool(s[fotos.loc[s.index, "posicion"] == 1].any()))).reset_index()
    por_prod["sin_raw"] = por_prod["fotos"] - por_prod["con_raw"]
    completos = int((por_prod["sin_raw"] == 0).sum())

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Fotos en la web", f"{total:,}")
    m2.metric("Con RAW", f"{con:,}", f"{con / total:.0%}")
    m3.metric("Sin RAW", f"{total - con:,}")
    m4.metric("Productos completos", f"{completos} de {len(por_prod)}")

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Por categoría**")
        cat = fotos.groupby("categoria").agg(fotos=("wp_media_id", "count"), con_raw=("con_raw", "sum")).reset_index()
        cat["sin_raw"] = cat["fotos"] - cat["con_raw"]
        cat["avance"] = (cat["con_raw"] / cat["fotos"]).map("{:.0%}".format)
        st.dataframe(cat.rename(columns={"categoria": "Categoría", "fotos": "Fotos", "con_raw": "Con RAW",
                                         "sin_raw": "Sin RAW", "avance": "Avance"}), hide_index=True, width="stretch")
    with c2:
        st.markdown("**De dónde salieron las RAW**")
        org = fotos[fotos["con_raw"]].groupby("origen").size().reset_index(name="Fotos")
        org["Origen"] = org["origen"].map(ORIGEN).fillna(org["origen"])
        st.dataframe(org[["Origen", "Fotos"]], hide_index=True, width="stretch")

    st.markdown("##### 📋 Modelos con fotos sin RAW")
    f1, f2, f3 = st.columns([1, 1, 2])
    filtro_cat = f1.selectbox("Categoría:", ["Todas", "Natural", "Fantasía"], key="raw_cat")
    filtro_pri = f2.selectbox("Mostrar:", ["Todos los que faltan", "Solo sin RAW en la foto principal"], key="raw_pri")
    filtro_txt = f3.text_input("Buscar SKU o nombre:", key="raw_txt")
    falta = por_prod[por_prod["sin_raw"] > 0].copy()
    if filtro_cat != "Todas":
        falta = falta[falta["categoria"] == filtro_cat]
    if filtro_pri.startswith("Solo"):
        falta = falta[~falta["principal_con_raw"]]
    if filtro_txt:
        t = filtro_txt.lower()
        falta = falta[falta["sku"].str.lower().str.contains(t) | falta["producto"].str.lower().str.contains(t)]
    sin = fotos[~fotos["con_raw"]].sort_values("posicion")
    falta["foto"] = falta["sku"].map(sin.groupby("sku")["src"].first())
    falta["cuales"] = falta["sku"].map(sin.groupby("sku")["posicion"].apply(lambda s: ", ".join(map(str, s))))
    if busq is not None and not busq.empty:
        ultima = busq.sort_values("fecha").groupby("sku").last()
        falta["ultima_busqueda"] = falta["sku"].map(
            ultima.apply(lambda r: f"{r['fecha']:%d/%m} · {'no encontrada' if r['resultado'] == 'no' else 'encontrada'}", axis=1))
    else:
        falta["ultima_busqueda"] = None
    falta = falta.sort_values(["principal_con_raw", "sin_raw", "sku"], ascending=[True, False, True])
    st.caption(f"{len(falta)} modelos · {int(falta['sin_raw'].sum())} fotos")
    st.dataframe(
        falta[["foto", "sku", "producto", "categoria", "fotos", "sin_raw", "cuales", "principal_con_raw", "ultima_busqueda"]],
        column_config={
            "foto": st.column_config.ImageColumn("Foto", width="small"),
            "sku": st.column_config.TextColumn("SKU"),
            "producto": st.column_config.TextColumn("Producto", width="large"),
            "categoria": st.column_config.TextColumn("Categoría"),
            "fotos": st.column_config.NumberColumn("Fotos"),
            "sin_raw": st.column_config.NumberColumn("Sin RAW"),
            "cuales": st.column_config.TextColumn("Posición sin RAW", help="1 = foto principal"),
            "principal_con_raw": st.column_config.CheckboxColumn("Principal con RAW"),
            "ultima_busqueda": st.column_config.TextColumn("Última búsqueda"),
        },
        hide_index=True, width="stretch", height=520)
    st.download_button("📥 Descargar lista (CSV)", falta.drop(columns=["foto"]).to_csv(index=False).encode("utf-8"),
                       "modelos_sin_raw.csv", "text/csv")

    if busq is not None and not busq.empty:
        with st.expander("🌙 Últimas búsquedas automáticas"):
            b = busq.copy()
            b["resultado"] = b["resultado"].map({"local": "✅ biblioteca", "web": "✅ internet", "no": "❌ no encontrada"}).fillna(b["resultado"])
            b["tamaño"] = b.apply(lambda r: f"{int(r['ancho'])}×{int(r['alto'])}" if pd.notna(r["ancho"]) else "", axis=1)
            st.dataframe(b[["fecha", "sku", "resultado", "tamaño", "raw", "detalle"]], hide_index=True, width="stretch")
