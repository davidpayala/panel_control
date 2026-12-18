"""Ventas → 📝 Preventas: preventas abiertas (convertir / anular), lo que hay que pedir al proveedor y el historial."""
import time

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine
import preventas


def render_preventas():
    preventas.asegurar_tablas()
    st.subheader("📝 Preventas / Proformas")
    st.caption("No descuentan stock. Se convierten en venta con el botón o solas cuando llega un Yape del monto "
               "esperado con el nombre del cliente. Lo que no haya en la tienda queda «por pedir al proveedor».")

    # ---------------------------------------------------------------- por pedir al proveedor
    falt = preventas.faltantes_pendientes()
    if falt:
        with st.container(border=True):
            st.markdown(f"### 🏭 Por pedir al proveedor ({len(falt)})")
            for f in falt:
                c1, c2, c3, c4 = st.columns([4, 1.3, 1.3, 1])
                prov = "proveedor ✅" if (f["proveedor"] or 0) > 0 else "⚠️ proveedor sin stock"
                est = "📦 pedido" if f["estado"] == "pedido" else "⏳ por pedir"
                c1.markdown(f"**{f['cantidad']} × {f['sku']}** {f['descripcion']}  \n"
                            f"Venta {f['id_venta']} · {f['nombre_corto'].strip()} · {est} · {prov} · tienda hoy: {f['propio']}")
                if f["estado"] == "por_pedir" and c2.button("📦 Ya lo pedí", key=f"fp_ped_{f['id']}"):
                    preventas.marcar_faltante(f["id"], "pedido")
                    st.rerun()
                if c3.button("✅ Llegó y sale", key=f"fp_ok_{f['id']}",
                             help="Descuenta ahora del stock de la tienda (registra antes la recepción en Compras)."):
                    try:
                        preventas.entregar_faltante(f["id"])
                        st.success("Descontado del stock.")
                        time.sleep(1)
                        st.rerun()
                    except ValueError as e:
                        st.error(str(e))
                if c4.button("✖️", key=f"fp_x_{f['id']}", help="Ya no se pedirá (no toca el stock ni la venta)."):
                    preventas.marcar_faltante(f["id"], "cancelado")
                    st.rerun()

    # ---------------------------------------------------------------- abiertas
    with engine.connect() as c:
        abiertas = c.execute(text("""SELECT p.*, cl.nombre_corto FROM preventas p JOIN clientes cl USING (id_cliente)
                                     WHERE p.estado = 'abierta' ORDER BY p.creada DESC""")).mappings().fetchall()
    st.markdown(f"### Abiertas ({len(abiertas)})")
    if not abiertas:
        st.info("No hay preventas abiertas. Se crean en «🛒 Nueva Venta» con el modo 📝 Preventa.")
    for p in abiertas:
        dias = (pd.Timestamp.now() - pd.Timestamp(p["creada"])).days
        titulo = (f"#{p['id_preventa']} · {p['nombre_corto'].strip()} · S/ {float(p['total']):.2f}"
                  f" · {p['creada']:%d-%m %H:%M}" + (f" · hace {dias} días" if dias >= 2 else ""))
        with st.expander(titulo):
            with engine.connect() as c:
                plan = preventas.plan_stock(c, p["id_preventa"])
            filas = []
            for d in plan:
                if d["es_inventario"] and d["sku"]:
                    origen = "✅ tienda" if not d["falta"] else (
                        f"🏭 proveedor ({d['falta']})" if not d["de_tienda"] else f"tienda {d['de_tienda']} + 🏭 proveedor {d['falta']}")
                    if d["falta"] and not (d["proveedor"] or 0) > 0:
                        origen += " ⚠️ el proveedor ya no lo tiene"
                else:
                    origen = "manual"
                filas.append({"SKU": d["sku"] or "", "Descripción": d["descripcion"], "Cant.": d["cantidad"],
                              "Precio": float(d["precio"]), "Subtotal": float(d["subtotal"]), "Sale de": origen})
            st.dataframe(pd.DataFrame(filas), hide_index=True, use_container_width=True)
            st.caption(f"Envío: {p['tipo_envio']} · {p['texto_direccion'] or ''}"
                       + (f" (dirección nueva: se guarda al convertir)" if p["direccion_nueva"] else "")
                       + (f" · costo envío S/ {float(p['costo_envio']):.2f}" if p["costo_envio"] else "")
                       + (f" · nota: {p['nota']}" if p["nota"] else ""))
            with st.popover("📋 Texto para el cliente"):
                st.code(preventas.texto_cliente(p["id_preventa"]), language=None)

            c1, c2, c3 = st.columns([1.2, 1.5, 1])
            pagado = c1.number_input("Pagado (S/)", min_value=0.0, max_value=float(p["total"]),
                                     value=float(p["pago_esperado"] if p["pago_esperado"] is not None else p["total"]),
                                     step=1.0, key=f"pv_pag_{p['id_preventa']}")
            c1.caption(f"Saldo al recibir: S/ {float(p['total']) - pagado:.2f}")
            if c2.button("✅ Convertir en venta", key=f"pv_conv_{p['id_preventa']}", type="primary", use_container_width=True):
                try:
                    r = preventas.convertir(p["id_preventa"], pagado, por="panel")
                    st.success(f"Venta #{r['id_venta']} registrada · saldo pendiente S/ {r['pendiente']:.2f}")
                    if r["faltantes"]:
                        st.warning(preventas.texto_aviso_faltantes(r["faltantes"]).replace("*", "**")
                                   + "\n\nAvisado en el grupo «Inventario».")
                        time.sleep(4)
                    else:
                        time.sleep(1.5)
                    st.rerun()
                except Exception as e:
                    st.error(f"No se pudo convertir: {e}")
            motivo = c3.text_input("Motivo", key=f"pv_mot_{p['id_preventa']}", placeholder="no confirmó…", label_visibility="collapsed")
            if c3.button("🗑️ Anular", key=f"pv_anu_{p['id_preventa']}", use_container_width=True):
                preventas.anular(p["id_preventa"], motivo)
                st.rerun()

    # ---------------------------------------------------------------- historial
    with st.expander("🕘 Convertidas y anuladas (últimas 30)"):
        with engine.connect() as c:
            hist = pd.read_sql(text("""SELECT p.id_preventa AS "#", p.creada::date AS "Creada", cl.nombre_corto AS "Cliente",
                    p.total AS "Total", p.estado AS "Estado", p.id_venta AS "Venta", p.convertida_por AS "Por",
                    p.yape_id AS "Yape", p.motivo_anulacion AS "Motivo"
                FROM preventas p JOIN clientes cl USING (id_cliente) WHERE p.estado <> 'abierta'
                ORDER BY COALESCE(p.convertida_en, p.creada) DESC LIMIT 30"""), c)
        st.dataframe(hist, hide_index=True, use_container_width=True)
