"""Ventas → 📝 Preventas: preventas abiertas (convertir / anular), lo que hay que pedir al proveedor y el historial."""
import random
import re
import time

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine
import preventas


def _cargar_para_editar(idp):
    """Callback del botón ✏️: pasa la preventa al formulario de «🛒 Nueva Venta» (carrito, cliente, envío, pago, nota)."""
    import envios_moto
    p, carrito = preventas.para_editar(idp)
    st.session_state.carrito = carrito
    for k in ("editor_carrito", "preventa_recien"):
        st.session_state.pop(k, None)
    st.session_state["pv_edit"] = {
        "id": int(idp), "id_cliente": int(p["id_cliente"]), "costo_envio": float(p["costo_envio"] or 0),
        "total": float(p["total"] or 0), "pago_esperado": None if p["pago_esperado"] is None else float(p["pago_esperado"]),
        "nota": p["nota"] or "", "id_direccion": p["id_direccion"], "direccion_nueva": dict(p["direccion_nueva"] or {}),
        "tipo_envio_db": p["tipo_envio_db"], "envio_moto": dict(p["envio_moto"] or {}), "fecha_entrega": p.get("fecha_entrega")}
    st.session_state["clave_temp"] = p["clave"] or str(random.randint(1000, 9999))
    em = dict(p["envio_moto"] or {})
    if em.get("courier") in envios_moto.COURIERS:
        st.session_state["venta_courier"] = envios_moto.COURIERS[em["courier"]]
        if em.get("envio_paga"):
            st.session_state["venta_envio_paga"] = ("El cliente nos lo pagó (va en «Costo de Envío»)" if em["envio_paga"] == "incluido"
                                                    else "El cliente al conductor, al llegar")


def _aviso_consultar(plan):
    """Muchos pares del mismo lente que saldrían del proveedor: su hoja no dice cuántos tiene."""
    import pedido_proveedor
    cant = {}
    for d in plan:
        if d["falta"]:
            cant[d["sku"]] = cant.get(d["sku"], 0) + int(d["falta"])
    with engine.connect() as c:
        txt = pedido_proveedor.texto_consultar(pedido_proveedor.por_consultar(c, cant))
    return re.sub(r"\*(?=\S)([^*\n]+)\*", r"**\1**", txt)


def _tarjeta(p, archivada=False):
    dias = (pd.Timestamp.now() - pd.Timestamp(p["creada"])).days
    titulo = (f"#{p['id_preventa']} · {p['nombre_corto'].strip()} · S/ {float(p['total']):.2f}"
              f" · {p['creada']:%d-%m %H:%M}" + (f" · hace {dias} días" if dias >= 2 else "")
              + (f" · ✏️ editada {p['editada']:%d-%m %H:%M}" if p.get("editada") else "")
              + (f" · 🗄️ archivada {p['archivada_en']:%d-%m}" if archivada and p.get("archivada_en") else ""))
    editando = st.session_state.get("pv_edit", {}).get("id") == p["id_preventa"]
    with st.expander(("✏️ " if editando else "") + titulo):
        if editando:
            st.info("Se está editando en la pestaña «🛒 Nueva Venta / Salida». Guarda los cambios ahí.")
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
                          "Precio": float(d["precio_lista"]) if d.get("precio_lista") is not None else float(d["precio"]),
                          "Precio rebajado": float(d["precio"]), "Subtotal": float(d["subtotal"]), "Sale de": origen})
        st.dataframe(pd.DataFrame(filas), hide_index=True, use_container_width=True)
        aviso = _aviso_consultar(plan)
        if aviso:
            st.warning(aviso)
        st.caption(f"Envío: {p['tipo_envio']} · {p['texto_direccion'] or ''}"
                   + (f" (dirección nueva: se guarda al convertir)" if p["direccion_nueva"] else "")
                   + (f" · costo envío S/ {float(p['costo_envio']):.2f}" if p["costo_envio"] else "")
                   + (f" · nota: {p['nota']}" if p["nota"] else ""))
        b1, b2, b3 = st.columns(3)
        with b1.popover("📋 Mensaje para el cliente", use_container_width=True):
            st.code(preventas.texto_cliente(p["id_preventa"]), language=None)
        if b2.button("✏️ Editar", key=f"pv_edit_{p['id_preventa']}", use_container_width=True,
                     on_click=_cargar_para_editar, args=(p["id_preventa"],),
                     help="Abre la preventa en «🛒 Nueva Venta»: productos, cantidades, precios, cliente, dirección, "
                          "courier, costo de envío, pago para confirmar y nota."):
            st.success("Lista para editar: abre la pestaña «🛒 Nueva Venta / Salida».")
        if archivada and b3.button("♻️ Reabrir", key=f"pv_reab_{p['id_preventa']}", use_container_width=True,
                                   help="Vuelve a «Abiertas» con otra semana de plazo."):
            preventas.reabrir(p["id_preventa"])
            st.rerun()

        # día acordado con el cliente: se guarda al elegirlo, así vale también si la convierte un Yape
        import datetime as dt
        import fecha_entrega
        k_fe, f_act = f"pv_fe_{p['id_preventa']}_{p.get('fecha_entrega')}", p.get("fecha_entrega")
        d1, d2 = st.columns([1.2, 2.5], vertical_alignment="bottom")
        f_nueva = d1.date_input("📅 Fecha de envío acordada", value=f_act, format="DD/MM/YYYY", key=k_fe,
                                min_value=min(f_act, dt.date.today()) if f_act else dt.date.today())
        if f_nueva != f_act:
            fecha_entrega.poner_preventa(p["id_preventa"], f_nueva)
            st.rerun()
        d2.caption(f"Se enviará el **{fecha_entrega.texto(f_act)}**: no entra antes en la lista de E-service." if f_act
                   else "Sin fecha: sale en la próxima lista. Elige un día si el cliente lo pidió para después.")

        c1, c2, c3 = st.columns([1.2, 1.5, 1])
        # Motorizado: casi siempre paga al recibir, así que empieza en 0 (si llegó un Yape, se convierte y descuenta solo)
        esperado = 0.0 if p["tipo_envio_db"] == "MOTO" else float(p["pago_esperado"] if p["pago_esperado"] is not None else p["total"])
        pagado = c1.number_input("Pagado (S/)", min_value=0.0, max_value=float(p["total"]), value=min(esperado, float(p["total"])),
                                 step=1.0, key=f"pv_pag_{p['id_preventa']}")
        c1.caption(f"Saldo al recibir: S/ {float(p['total']) - pagado:.2f}")
        if c2.button("✅ Convertir en venta", key=f"pv_conv_{p['id_preventa']}", type="primary", use_container_width=True):
            try:
                r = preventas.convertir(p["id_preventa"], pagado, por="panel")
                st.success(f"Venta #{r['id_venta']} registrada · saldo pendiente S/ {r['pendiente']:.2f}")
                if r["faltantes"]:
                    st.warning(re.sub(r"\*(?=\S)([^*\n]+)\*", r"**\1**", preventas.texto_aviso_faltantes(r["faltantes"]))
                               + "\n\nAvisado en el grupo «Inventario - Compras».")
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


def render_preventas():
    preventas.asegurar_tablas()
    preventas.archivar_viejas()
    st.subheader("📝 Preventas / Proformas")
    st.caption("No descuentan stock. Se convierten en venta con el botón o solas cuando llega un Yape del monto "
               "esperado con el nombre del cliente. Lo que no haya en la tienda queda «por pedir al proveedor». "
               f"Si en {preventas.DIAS_ARCHIVO} días (desde que se creó o se editó) no se convierte, se archiva sola.")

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
        _tarjeta(p)

    # ---------------------------------------------------------------- archivadas
    with engine.connect() as c:
        archivadas = c.execute(text("""SELECT p.*, cl.nombre_corto FROM preventas p JOIN clientes cl USING (id_cliente)
                                       WHERE p.estado = 'archivada' ORDER BY p.archivada_en DESC NULLS LAST LIMIT 50""")).mappings().fetchall()
    if archivadas:
        st.markdown(f"### 🗄️ Archivadas ({len(archivadas)})")
        if st.toggle(f"Ver las archivadas ({preventas.DIAS_ARCHIVO} días sin convertirse en venta)", key="pv_ver_archivadas"):
            st.caption("Siguen pudiendo convertirse (también con el Yape), editarse o reabrirse.")
            for p in archivadas:
                _tarjeta(p, archivada=True)

    # ---------------------------------------------------------------- historial
    with st.expander("🕘 Convertidas y anuladas (últimas 30)"):
        with engine.connect() as c:
            hist = pd.read_sql(text("""SELECT p.id_preventa AS "#", p.creada::date AS "Creada", cl.nombre_corto AS "Cliente",
                    p.total AS "Total", p.estado AS "Estado", p.id_venta AS "Venta", p.convertida_por AS "Por",
                    p.yape_id AS "Yape", p.motivo_anulacion AS "Motivo"
                FROM preventas p JOIN clientes cl USING (id_cliente) WHERE p.estado NOT IN ('abierta', 'archivada')
                ORDER BY COALESCE(p.convertida_en, p.creada) DESC LIMIT 30"""), c)
        st.dataframe(hist, hide_index=True, use_container_width=True)
