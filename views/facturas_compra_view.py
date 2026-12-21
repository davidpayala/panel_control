"""Compras → 🧾 Facturas de compra: lo que registra facturas_compra.py (correo Gmail + grupo WhatsApp SUNAT)."""
import os
from datetime import date

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine


def render_facturas_compra():
    import facturas_compra as fc

    try:
        fc.asegurar_tablas()
    except Exception as e:
        st.error(f"No se pudo preparar la tabla de facturas: {e}")
        return

    st.caption("Las compras llegan solas desde el correo Gmail (cada 15 min) y desde lo que mandes al grupo de WhatsApp "
               "«SUNAT» (foto o PDF). Con sustento = factura o boleta a tu RUC; lo demás (boleta sin tu RUC, ticket, "
               "compra sin documento) se registra «sin sustento» y suma para el total del mes. Se guardan en el "
               "Synology: Neko/Panel-Control/Facturas, con el índice registro_facturas.xlsx.")
    if not (os.getenv("GMAIL_USER") and os.getenv("GMAIL_APP_PASSWORD")):
        st.warning("📧 Falta conectar el correo: completa GMAIL_USER y GMAIL_APP_PASSWORD en el .env "
                   "(contraseña de aplicación de Google, no tu clave normal).")

    with engine.connect() as c:
        df = pd.read_sql(text("""
            SELECT f.id, f.fecha_emision, f.tipo, f.serie_numero, f.ruc_emisor, f.razon_social, f.moneda,
                   f.subtotal, f.igv, f.total, f.descripcion, f.origen, f.estado, f.motivo, f.creado, f.sustento,
                   f.total_pen, f.tipo_cambio,
                   (SELECT COUNT(*) FROM facturas_compra_archivos a WHERE a.id_factura = f.id) AS archivos
            FROM facturas_compra f ORDER BY f.fecha_emision DESC NULLS FIRST, f.id DESC"""), c)

    hoy = date.today()
    reg = df[(df["estado"] == "registrada") & df["fecha_emision"].notna()].copy()
    if not reg.empty:
        reg["fecha_emision"] = pd.to_datetime(reg["fecha_emision"])
        reg["signo"] = reg["tipo"].map(lambda t: -1 if t == "Nota de crédito" else 1)
    mes = reg[(reg["fecha_emision"].dt.year == hoy.year) & (reg["fecha_emision"].dt.month == hoy.month)] if not reg.empty else reg
    tp = lambda x: x["total_pen"].astype(float).fillna(0)
    total_mes = float((tp(mes) * mes["signo"]).sum()) if not mes.empty else 0
    con = float((tp(mes[mes["sustento"]]) * mes[mes["sustento"]]["signo"]).sum()) if not mes.empty else 0
    c1, c2, c3 = st.columns(3)
    c1.metric("Compras este mes", len(mes))
    c2.metric("Total compras del mes", f"S/ {total_mes:,.2f}")
    c3.metric("Con sustento / sin sustento", f"S/ {con:,.2f}", f"sin sustento S/ {total_mes - con:,.2f}", delta_color="off")

    with st.expander("➕ Anotar una compra sin documento"):
        st.caption("Para compras sin comprobante ni foto (p. ej. pago en efectivo a un proveedor). Suma para el total "
                   "del mes y el estimado de la categoría, pero no vale como sustento. Si tienes foto o PDF, mejor "
                   "mándalo al grupo SUNAT.")
        with st.form("fc_manual", clear_on_submit=True):
            a, b = st.columns(2)
            fm = a.date_input("Fecha", hoy, format="DD/MM/YYYY")
            mm = b.number_input("Monto (S/)", min_value=0.0, step=10.0)
            pm = st.text_input("Proveedor")
            dm = st.text_input("Qué compraste")
            if st.form_submit_button("💾 Anotar compra"):
                try:
                    id_f = fc.registrar_manual(fm.isoformat(), mm, pm or None, dm or None, detalle="anotada en el panel")
                    st.success(f"Compra #{id_f} anotada.")
                    st.rerun()
                except Exception as e:
                    st.error(f"No se pudo anotar: {e}")

    pendientes = df[df["estado"] == "confirmar"]
    if not pendientes.empty:
        st.info(f"❓ {len(pendientes)} gasto(s) por confirmar: ¿son del negocio? (también puedes responder en el grupo SUNAT)")
        for _, r in pendientes.iterrows():
            a, b, cc = st.columns([5, 1, 1])
            monto = f"S/ {float(r['total_pen'] or 0):,.2f}" + (f" (US$ {float(r['total']):,.2f})" if r["moneda"] == "USD" else "")
            a.write(f"**#{r['id']}** {r['fecha_emision']:%d/%m} · {r['razon_social']} · {monto} — {r['motivo']}")
            if b.button("✅ Sí", key=f"fc_si_{r['id']}"):
                fc.confirmar(int(r["id"]), True); st.rerun()
            if cc.button("❌ No", key=f"fc_no_{r['id']}"):
                fc.confirmar(int(r["id"]), False); st.rerun()

    revisar = df[df["estado"] == "revisar"]
    if not revisar.empty:
        st.error(f"⚠️ {len(revisar)} factura(s) por revisar: corrige los datos y guarda.")
        for _, r in revisar.iterrows():
            with st.expander(f"#{r['id']} · {r['razon_social'] or 'Proveedor ?'} · {r['serie_numero'] or '?'} — {r['motivo']}"):
                with st.form(f"fc_corr_{r['id']}"):
                    a, b, cc = st.columns(3)
                    tipos = ["Factura", "Boleta", "Nota de crédito", "Nota de débito", "Ticket", "Recibo", "Nota de venta",
                             "Pago sin comprobante", "Otro"]
                    tipo = a.selectbox("Tipo", tipos, index=tipos.index(r["tipo"]) if r["tipo"] in tipos else 0)
                    sn = b.text_input("Serie-Número", r["serie_numero"] or "")
                    fe = cc.date_input("Fecha de emisión", r["fecha_emision"] or hoy, format="DD/MM/YYYY")
                    a, b = st.columns([1, 2])
                    ruc = a.text_input("RUC proveedor", r["ruc_emisor"] or "")
                    rs = b.text_input("Proveedor", r["razon_social"] or "")
                    a, b, cc, d = st.columns(4)
                    mon = a.selectbox("Moneda", ["PEN", "USD"], index=1 if r["moneda"] == "USD" else 0)
                    sub = b.number_input("Subtotal", value=float(r["subtotal"] or 0), step=1.0)
                    igv = cc.number_input("IGV", value=float(r["igv"] or 0), step=1.0)
                    tot = d.number_input("Total", value=float(r["total"] or 0), step=1.0)
                    aceptar = st.checkbox("Aceptarla igual aunque no cuadre (subtotal + IGV ≠ total, datos incompletos)")
                    if st.form_submit_button("💾 Guardar"):
                        try:
                            estado, motivo = fc.corregir(int(r["id"]), {
                                "tipo": tipo, "serie_numero": sn, "fecha_emision": fe.isoformat(), "ruc_emisor": ruc,
                                "razon_social": rs, "moneda": mon, "subtotal": sub, "igv": igv, "total": tot}, aceptar)
                            if estado == "registrada":
                                st.success("Compra registrada y movida a su carpeta del mes"
                                           + (f" (sin sustento: {motivo})." if motivo else "."))
                            else:
                                st.warning(f"Sigue por revisar: {motivo}")
                            st.rerun()
                        except Exception as e:
                            st.error(f"No se pudo guardar: {e}")

    st.markdown("**Compras registradas**")
    if df.empty:
        st.caption("Todavía no hay facturas.")
        return
    vista = df.rename(columns={"id": "#", "fecha_emision": "Fecha", "tipo": "Tipo", "serie_numero": "Serie-Número",
                               "ruc_emisor": "RUC", "razon_social": "Proveedor", "moneda": "Moneda", "subtotal": "Subtotal",
                               "igv": "IGV", "total": "Total", "descripcion": "Descripción", "origen": "Origen",
                               "estado": "Estado", "archivos": "Archivos", "sustento": "Sustento", "total_pen": "Total S/"})
    vista = vista[~vista["Estado"].isin(["confirmar"])]
    vista["Sustento"] = vista["Sustento"].map(lambda x: "Sí" if x else "No")
    st.dataframe(vista[["#", "Fecha", "Tipo", "Serie-Número", "RUC", "Proveedor", "Moneda", "Total", "Total S/", "IGV",
                        "Descripción", "Sustento", "Origen", "Estado", "Archivos"]], hide_index=True, width='stretch')
    st.caption("Estados: registrada (suma), revisar (no se leyó bien), anulada (pedido cancelado), descartada (no era del "
               "negocio), duplicada (pago con tarjeta que es la misma compra que un comprobante; no suma). Lo de la tarjeta "
               "y AliExpress viene del correo personal (sin archivo).")

    c1, c2 = st.columns([1, 3])
    elegido = c1.number_input("Ver archivos de la factura #", min_value=0, value=0, step=1)
    if elegido:
        with engine.connect() as c:
            archivos = c.execute(text("SELECT id, extension, ruta_nas FROM facturas_compra_archivos WHERE id_factura = :i ORDER BY id"),
                                 {"i": int(elegido)}).fetchall()
        if not archivos:
            c2.caption("Esa factura no tiene archivos.")
        for id_a, ext, ruta in archivos:
            clave = f"fc_arch_{id_a}"
            if c2.button(f"⬇️ Preparar {os.path.basename(ruta)}", key=clave + "_b"):
                try:
                    st.session_state[clave] = fc.leer_archivo_nas(ruta)
                except Exception as e:
                    c2.error(f"No se pudo leer del Synology: {e}")
            if st.session_state.get(clave):
                c2.download_button(f"Descargar {os.path.basename(ruta)}", st.session_state[clave],
                                   file_name=os.path.basename(ruta), key=clave + "_d")
