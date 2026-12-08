"""Seguimiento → 🧾 GUÍAS SHALOM: guías leídas de las fotos del grupo «Guías agencias».

- Por revisar: las que el proceso automático no pudo enviar solo (con la venta a elegir a mano).
- Por pagar en Shalom: Nro. de orden y código listos para copiar (paso 7, manual).
- Enviadas: historial reciente.
"""
import json

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine
import guias_shalom


def _foto(conn, id_mensaje):
    b = conn.execute(text("SELECT archivo_data FROM mensajes_grupo WHERE id_mensaje = :m"), {"m": id_mensaje}).scalar()
    return bytes(b) if b else None


def render_guias():
    guias_shalom.asegurar_tabla()
    st.caption("Sube la foto de la guía al grupo de WhatsApp «Guías agencias». En menos de un minuto se lee, se envía "
               "al cliente con su clave (y el recordatorio si es contraentrega), se cambia su estado y te avisa en el grupo. "
               "Si algo no cuadra, aparece aquí abajo para revisarlo.")

    with engine.connect() as conn:
        df = pd.read_sql(text("""
            SELECT g.*, c.nombre_corto FROM guias_agencia g LEFT JOIN clientes c ON c.id_cliente = g.id_cliente
            WHERE g.estado IN ('revisar', 'pendiente') OR (g.estado = 'enviada' AND (NOT g.pagado_shalom OR g.enviado > NOW() - INTERVAL '7 days'))
            ORDER BY g.id DESC
        """), conn)

    # ---------- POR REVISAR ----------
    revisar = df[df['estado'] == 'revisar']
    en_cola = df[df['estado'] == 'pendiente']
    st.markdown(f"#### ⚠️ Por revisar ({len(revisar)})" + (f" · ⏳ {len(en_cola)} leyéndose" if len(en_cola) else ""))
    if revisar.empty:
        st.caption("Nada por revisar.")
    else:
        with engine.connect() as conn:
            ventas = guias_shalom.ventas_sin_guia(conn)
        opciones = {v['id_venta']: f"{v['nombre_corto']} · venta {v['id_venta']} del {v['fecha_venta']:%d/%m} · clave {v['clave_seguridad'] or '—'}"
                                   f"{' · cobrar S/' + guias_shalom._monto(v['pendiente']) if float(v['pendiente'] or 0) > 0 else ''}"
                    for v in ventas}
        for _, g in revisar.iterrows():
            datos = g['datos'] if isinstance(g['datos'], dict) else (json.loads(g['datos']) if g['datos'] else {})
            with st.container(border=True):
                c_img, c_info = st.columns([25, 75])
                with engine.connect() as conn:
                    foto = _foto(conn, int(g['id_mensaje_grupo']))
                if foto:
                    c_img.image(foto, use_container_width=True)
                with c_info:
                    st.warning(g['motivo'] or "Revisar")
                    st.markdown(f"**Nro. orden:** {g['nro_orden'] or '?'} · **Código:** {g['codigo'] or '?'}  \n"
                                f"**Destinatario:** {datos.get('destinatario_nombre') or '?'} · DNI {datos.get('destinatario_dni') or '?'} · "
                                f"Tel. {datos.get('destinatario_telefono') or '?'}  \n**Destino:** {datos.get('destino') or '?'}")
                    ids = list(opciones)
                    defecto = ids.index(int(g['id_venta'])) if pd.notna(g['id_venta']) and int(g['id_venta']) in ids else None
                    elegida = st.selectbox("Venta a la que corresponde:", ids, index=defecto, format_func=opciones.get,
                                           placeholder="Elige la venta...", key=f"gv_{g['id']}")
                    c1, c2, c3 = st.columns(3)
                    nro = c1.text_input("Nro. orden", g['nro_orden'] or "", key=f"gn_{g['id']}")
                    cod = c2.text_input("Código", g['codigo'] or "", key=f"gc_{g['id']}")
                    b1, b2, b3 = st.columns(3)
                    if b1.button("📤 Enviar al cliente", type="primary", key=f"ge_{g['id']}", use_container_width=True,
                                 disabled=not elegida or not nro or not cod):
                        with engine.begin() as conn:
                            conn.execute(text("UPDATE guias_agencia SET nro_orden = :n, codigo = :c WHERE id = :i"),
                                         {"n": nro.strip(), "c": cod.strip().upper(), "i": int(g['id'])})
                        try:
                            st.session_state['aviso_guias'] = guias_shalom.enviar_guia(int(g['id']), int(elegida))
                        except Exception as e:
                            st.session_state['aviso_guias'] = f"❌ No se pudo enviar: {e}"
                        st.rerun()
                    if b2.button("🔁 Volver a leer", key=f"gr_{g['id']}", use_container_width=True):
                        with engine.begin() as conn:
                            conn.execute(text("UPDATE guias_agencia SET estado = 'pendiente', intentos = 0 WHERE id = :i"), {"i": int(g['id'])})
                        st.rerun()
                    if b3.button("🗑️ Descartar", key=f"gd_{g['id']}", use_container_width=True,
                                 help="No es una guía o ya la enviaste tú"):
                        with engine.begin() as conn:
                            conn.execute(text("UPDATE guias_agencia SET estado = 'descartada' WHERE id = :i"), {"i": int(g['id'])})
                        st.rerun()
    if st.session_state.get('aviso_guias'):
        st.info(st.session_state.pop('aviso_guias'))

    # ---------- POR PAGAR EN SHALOM ----------
    por_pagar = df[(df['estado'] == 'enviada') & (~df['pagado_shalom'])]
    st.markdown(f"#### 💳 Por pagar en Shalom ({len(por_pagar)})")
    if por_pagar.empty:
        st.caption("No hay envíos pendientes de pago.")
    for _, g in por_pagar.iterrows():
        c1, c2, c3, c4 = st.columns([30, 25, 20, 25])
        c1.markdown(f"**{g['nombre_corto'] or ''}**  \n<span style='font-size:12px;color:#777;'>{g['enviado']:%d/%m %H:%M}"
                    f"{' · contraentrega S/' + guias_shalom._monto(g['monto_cobro']) if float(g['monto_cobro'] or 0) > 0 else ''}</span>",
                    unsafe_allow_html=True)
        c2.code(g['nro_orden'] or "", language=None)
        c3.code(g['codigo'] or "", language=None)
        if c4.button("✅ Pagado", key=f"gp_{g['id']}", use_container_width=True):
            with engine.begin() as conn:
                conn.execute(text("UPDATE guias_agencia SET pagado_shalom = TRUE WHERE id = :i"), {"i": int(g['id'])})
            st.rerun()

    # ---------- ENVIADAS ----------
    enviadas = df[df['estado'] == 'enviada']
    with st.expander(f"✅ Enviadas en los últimos 7 días ({len(enviadas)})"):
        if enviadas.empty:
            st.caption("Todavía no hay guías enviadas.")
        else:
            vista = enviadas[['enviado', 'nombre_corto', 'nro_orden', 'codigo', 'monto_cobro', 'pagado_shalom']].rename(columns={
                'enviado': 'Enviada', 'nombre_corto': 'Cliente', 'nro_orden': 'Nro. orden', 'codigo': 'Código',
                'monto_cobro': 'Contraentrega S/', 'pagado_shalom': 'Pagado en Shalom'})
            st.dataframe(vista, hide_index=True, use_container_width=True)
