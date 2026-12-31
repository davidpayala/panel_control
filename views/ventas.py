import streamlit as st
import pandas as pd
import random
import time
from sqlalchemy import text
from database import engine
import os
import threading
from utils import sync_woo_background, actualizar_en_google, recalcular_comprador_en_segundo_plano
import vencimientos as venc

# Asegurar que existan las columnas necesarias en la base de datos
try:
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE Ventas ADD COLUMN IF NOT EXISTS anulado BOOLEAN DEFAULT FALSE"))
        conn.execute(text("ALTER TABLE Ventas ADD COLUMN IF NOT EXISTS pendiente_pago NUMERIC DEFAULT 0"))
        
        conn.execute(text("ALTER TABLE Clientes ADD COLUMN IF NOT EXISTS id_etapa INTEGER"))
        conn.execute(text("ALTER TABLE DetalleVenta ADD COLUMN IF NOT EXISTS macro_categoria VARCHAR(50)"))
        conn.execute(text("ALTER TABLE DetalleVenta ADD COLUMN IF NOT EXISTS id_ubicacion INTEGER"))
        conn.execute(text("ALTER TABLE DetalleVenta ADD COLUMN IF NOT EXISTS precio_lista NUMERIC"))   # precio normal si hubo rebaja
except:
    pass

def render_ventas():
    # Creamos 4 pestañas para integrar todo en un solo lugar
    tab_nueva, tab_preventas, tab_web, tab_historial, tab_facturacion, tab_reportes = st.tabs([
        "🛒 Nueva Venta / Salida", 
        "📝 Preventas",
        "🌐 Pedidos web",
        "📜 Historial y Anulaciones",
        "🧾 Facturación Individual",
        "📊 Reportes de Facturación"
    ])

    with tab_web:
        from views.pedidos_web import render_pedidos_web
        render_pedidos_web()

    with tab_nueva:
        render_nueva_venta()

    with tab_preventas:
        from views.preventas_view import render_preventas
        render_preventas()

    with tab_historial:
        render_gestion_ventas()
        
    with tab_facturacion:
        render_facturacion()
        
    with tab_reportes:
        render_reporte_mensual()

def _completar_estantes(es_preventa):
    """Filas de inventario sin estante (agregadas en modo 📝 Preventa o cargadas al editar una preventa):
    - Venta / Salida: se les asigna el estante que vence primero con stock suficiente, para que se descuente de ahí.
    - Preventa: solo se muestra de qué estante saldría al convertirla (no se guarda)."""
    import re as _re
    for it in st.session_state.carrito:
        sku = it.get('sku')
        if not it.get('es_inventario') or sku is None or sku != sku:
            continue
        id_ubi = it.get('id_ubicacion')
        tiene_ubi = id_ubi is not None and id_ubi == id_ubi
        if tiene_ubi and not es_preventa:
            continue
        with engine.connect() as conn:
            ubi = conn.execute(text(f"""
                SELECT su.id_ubicacion, u.nombre || COALESCE(' · ' || um.marca, '') AS nombre, su.cantidad
                FROM Stock_Ubicaciones su
                JOIN Ubicaciones_Estandar u ON su.id_ubicacion = u.id_ubicacion
                LEFT JOIN Ubicacion_Marca um ON um.sku = su.sku AND um.id_ubicacion = su.id_ubicacion
                {venc.JOIN_VENCE}
                WHERE su.sku = :sku AND su.cantidad >= :c
                ORDER BY {venc.ORDEN_SALIDA}, u.nombre LIMIT 1"""), {"sku": sku, "c": int(it['cantidad'])}).fetchone()
        base = _re.sub(r"\s*\(Ubi: [^)]*\)", "", str(it.get('descripcion') or "")).strip()
        if es_preventa:
            if tiene_ubi:       # venía de una venta: la preventa no guarda estante
                it['id_ubicacion'], it['descripcion'] = None, base
            it['nombre_ubicacion'] = f"{ubi.nombre} (al convertir)" if ubi else "🏭 proveedor / sin estante"
        elif ubi:
            it['id_ubicacion'], it['nombre_ubicacion'] = int(ubi.id_ubicacion), ubi.nombre
            it['descripcion'] = f"{base} (Ubi: {ubi.nombre})"
        else:
            it['nombre_ubicacion'] = ""
            st.warning(f"⚠️ {sku}: ningún estante tiene {int(it['cantidad'])} unidades; se descontará solo del stock general. "
                       "Si está repartido en varios estantes, agrégalo desde el buscador una vez por estante.")


def render_nueva_venta():
    
    # =========================================================================
    # ⚙️ CONFIGURACIÓN DE BOTONES DE ACCESO RÁPIDO
    # Agrega, edita o elimina los diccionarios de esta lista para crear botones.
    # - Si tiene stock real en DB: Pon el "sku" exacto (ej. "ACC-SOL-01").
    #   "precio": None = el precio de venta del catálogo; un número = precio fijo (0.0 sale gratis).
    # - Si es un ítem manual libre: Pon "sku": None y llena "desc_manual".
    # =========================================================================
    ACCESOS_RAPIDOS = [
        {"label": "🧴 FreshLady 60ml", "sku": "EL065-A", "precio": None, "desc_manual": "", "macro": "Lentes"},
        {"label": "🧴 FreshLady 100ml", "sku": "EL065-B", "precio": None, "desc_manual": "", "macro": "Lentes"},
        {"label": "🧴 FreshLady 360ml", "sku": "EL065-C", "precio": None, "desc_manual": "", "macro": "Lentes"},
        {"label": "🧴 Multimax 60ml", "sku": "7751030000173", "precio": None, "desc_manual": "", "macro": "Lentes"},
        {"label": "🧴 StarLens 120ml", "sku": "7751030000494", "precio": None, "desc_manual": "", "macro": "Lentes"},
        {"label": "Pinza y Aplicador", "sku": None, "precio": 2.0, "desc_manual": "Pinza y aplicador", "macro": "Lentes"},
        # Puedes seguir añadiendo más aquí... {"label": "Botón Nuevo", ...}
    ]

    # --- FUNCIÓN AUXILIAR LOCAL ---
    def agregar_al_carrito(sku, nombre, cantidad, precio, es_inventario, stock_max=None, macro_cat="Otros", id_ubi=None, nombre_ubi=""):
        for item in st.session_state.carrito:
            # Agrupar si es el mismo SKU y el mismo estante
            if item['sku'] == sku and sku is not None and item.get('id_ubicacion') == id_ubi:
                if es_inventario and (item['cantidad'] + cantidad) > stock_max:
                    st.error(f"❌ Stock insuficiente en el estante {nombre_ubi or 'General'}. Disponibles: {stock_max}, En carrito: {item['cantidad']}")
                    return
                item['cantidad'] += int(cantidad)
                item['subtotal'] = item['cantidad'] * item.get('precio_desc', item['precio'])
                st.toast(f"Actualizado: {nombre}")
                return

        if es_inventario and cantidad > stock_max:
            st.error(f"❌ Stock insuficiente en el estante {nombre_ubi or 'General'}. Disponibles: {stock_max}")
            return

        st.session_state.carrito.append({
            "sku": sku,
            "descripcion": nombre + (f" (Ubi: {nombre_ubi})" if nombre_ubi else ""),
            "cantidad": int(cantidad),
            "precio": float(precio),
            "precio_desc": float(precio),       # precio rebajado = lo que se cobra (Venta y 📝 Preventa)
            "subtotal": float(precio * cantidad),
            "es_inventario": es_inventario,
            "macro_categoria": macro_cat,
            "id_ubicacion": id_ubi,
            "nombre_ubicacion": nombre_ubi
        })
        st.success(f"Añadido: {nombre}")

    def procesar_acceso_rapido(btn_conf):
        if btn_conf['sku']:
            # Ítem con inventario (busca su info para descontar)
            with engine.connect() as conn:
                res = pd.read_sql(text("""
                    SELECT v.sku, p.modelo, p.nombre as color, v.medida, v.stock_interno, COALESCE(pv.precio_promo, v.precio) AS precio,
                           COALESCE(p.macro_categoria, 'Lentes') as macro_categoria
                    FROM Variantes v JOIN Productos p ON v.id_producto = p.id_producto
                    LEFT JOIN Promo_Vencimiento pv ON pv.sku = v.sku
                    WHERE v.sku = :sku
                """), conn, params={"sku": btn_conf['sku']})
                
                if not res.empty:
                    prod = res.iloc[0]
                    if prod['stock_interno'] <= 0 and not es_preventa:
                        st.error(f"❌ Sin stock físico para el SKU: {btn_conf['sku']}")
                        return
                        
                    nombre_full = f"{prod['modelo']} {prod['color']} ({prod['medida']})"
                    
                    # Extraer del estante que vence primero (sin fecha: al final)
                    df_ubis = pd.read_sql(text(f"""
                        SELECT su.id_ubicacion, u.nombre || COALESCE(' · ' || um.marca, '') AS nombre, su.cantidad
                        FROM Stock_Ubicaciones su
                        JOIN Ubicaciones_Estandar u ON su.id_ubicacion = u.id_ubicacion
                        LEFT JOIN Ubicacion_Marca um ON um.sku = su.sku AND um.id_ubicacion = su.id_ubicacion
                        {venc.JOIN_VENCE}
                        WHERE su.sku = :sku AND su.cantidad > 0
                        ORDER BY {venc.ORDEN_SALIDA}, u.nombre
                        LIMIT 1
                    """), conn, params={"sku": btn_conf['sku']})
                    
                    id_ubi, nombre_ubi = None, ""
                    if not df_ubis.empty:
                        id_ubi = int(df_ubis.iloc[0]['id_ubicacion'])
                        nombre_ubi = df_ubis.iloc[0]['nombre']
                        
                    precio = 0.0 if es_salida else float(prod['precio'] or 0) if btn_conf['precio'] is None else btn_conf['precio']
                    agregar_al_carrito(prod['sku'], nombre_full, 1, precio, True, 999 if es_preventa else prod['stock_interno'], prod['macro_categoria'], None if es_preventa else id_ubi, "" if es_preventa else nombre_ubi)
                else:
                    st.error(f"❌ El SKU '{btn_conf['sku']}' configurado en el botón no existe en la base de datos.")
        else:
            # Ítem manual sin inventario
            agregar_al_carrito(None, f"[{btn_conf['macro']}] {btn_conf['desc_manual']}", 1, btn_conf['precio'], False, None, btn_conf['macro'])


    # --- INICIO DE LA VISTA ---
    # ✏️ Edición de una preventa (botón «Editar» en la pestaña 📝 Preventas): el formulario se llena con sus datos
    pv_edit = st.session_state.get('pv_edit')
    col_modo, col_titulo = st.columns([1, 3])
    with col_modo:
        modo_operacion = st.radio("Modo:", ["💰 Venta", "📝 Preventa", "📉 Salida / Merma"], horizontal=True, index=1 if pv_edit else 0,
                                  help="Preventa (proforma): no descuenta stock ni cambia nada; puede llevar productos que solo "
                                       "tiene el proveedor. Se convierte en venta al confirmar o pagar (también sola con el Yape).")
    es_preventa = modo_operacion == "📝 Preventa"
    es_salida = modo_operacion == "📉 Salida / Merma"
    with col_titulo:
        if modo_operacion == "💰 Venta":
            st.subheader("🛒 Punto de Venta (Ingresos)")
        elif es_preventa:
            st.subheader("📝 Preventa / Proforma (no descuenta stock)")
        else:
            st.subheader("📉 Registro de Salidas (Mermas / Uso Interno)")

    if pv_edit:
        cb1, cb2 = st.columns([4, 1])
        cb1.warning(f"✏️ **Editando la preventa #{pv_edit['id']}**: cambia productos, cantidades, precios, cliente, dirección, "
                    "courier, costo de envío, pago para confirmar o nota, y pulsa «💾 GUARDAR CAMBIOS»."
                    + ("" if es_preventa else " ⚠️ Vuelve al modo 📝 Preventa para guardar."))
        if cb2.button("✖️ Cancelar edición", use_container_width=True):
            for k in ('pv_edit', 'editor_carrito', 'clave_temp'):
                st.session_state.pop(k, None)
            st.session_state.carrito = []
            st.rerun()

    st.divider()

    # 1. Buscador arriba y 2. Confirmación debajo, a todo el ancho (pedido del usuario, 20-dic)
    col_izq = st.container()
    col_der = st.container()

    # ------------------------------------------------------------------
    # COLUMNA IZQUIERDA: BUSCADOR
    # ------------------------------------------------------------------
    with col_izq:
        st.caption("1. Buscar Productos o Ingresar Manual")
        
        # --- MEJORA 1: BOTONES DINÁMICOS DE ACCESO RÁPIDO ---
        st.write("⚡ **Accesos Rápidos:**")
        cols_per_row = 3
        for i in range(0, len(ACCESOS_RAPIDOS), cols_per_row):
            cols = st.columns(cols_per_row)
            for j in range(cols_per_row):
                if i + j < len(ACCESOS_RAPIDOS):
                    btn_conf = ACCESOS_RAPIDOS[i + j]
                    if cols[j].button(btn_conf["label"], key=f"btn_qr_{i+j}", use_container_width=True):
                        procesar_acceso_rapido(btn_conf)
        st.write("")

        tipo_producto = st.radio("Origen:", ["Inventario (SQL)", "Manual/Extra"], horizontal=True, label_visibility="collapsed")
        
        if tipo_producto == "Inventario (SQL)":
            
            sku_input = st.text_input("Escanear SKU o Buscar Nombre:", placeholder="Ej: CL-01 o 'Solución'...", key="sku_pos")
            
            if sku_input:
                with engine.connect() as conn:
                    # --- MEJORA 2: BÚSQUEDA AMPLIA FILTRANDO SOLO LOS QUE TIENEN STOCK (>0) ---
                    res = pd.read_sql(text("""
                        SELECT v.sku, p.modelo, p.nombre as color, v.medida, v.stock_interno, COALESCE(v.stock_externo, 0) AS stock_externo,
                               COALESCE(pv.precio_promo, v.precio) as precio,
                               pv.precio_promo, pv.vence as vence_promo, COALESCE(p.macro_categoria, 'Lentes') as macro_categoria
                        FROM Variantes v JOIN Productos p ON v.id_producto = p.id_producto
                        LEFT JOIN Promo_Vencimiento pv ON pv.sku = v.sku
                        WHERE (v.sku ILIKE :sku OR p.nombre ILIKE :sku OR p.modelo ILIKE :sku)
                          AND (v.stock_interno > 0 OR (:prev AND COALESCE(v.stock_externo, 0) > 0))
                        ORDER BY (v.stock_interno > 0) DESC
                        LIMIT 15
                    """), conn, params={"sku": f"%{sku_input}%", "prev": es_preventa})
                
                if not res.empty:
                    if len(res) > 1:
                        st.warning(f"Se encontraron {len(res)} coincidencias con stock:")
                        opciones_prod = {row['sku']: f"[{row['sku']}] {row['modelo']} {row['color']} ({row['medida']}) - S/ {row['precio']}"
                                         + ("" if row['stock_interno'] > 0 else " · 🏭 solo proveedor") for _, row in res.iterrows()}
                        sku_seleccionado = st.selectbox("Selecciona el producto correcto:", options=list(opciones_prod.keys()), format_func=lambda x: opciones_prod[x], label_visibility="collapsed")
                        prod = res[res['sku'] == sku_seleccionado].iloc[0]
                    else:
                        prod = res.iloc[0]
                        
                    nombre_full = f"{prod['modelo']} {prod['color']} ({prod['medida']})"
                    if es_preventa:
                        prov_txt = "🏭 el proveedor lo tiene" if prod['stock_externo'] > 0 else "🏭 el proveedor no lo tiene"
                        (st.success if prod['stock_interno'] > 0 else st.info)(f"Tienda: {prod['stock_interno']} · {prov_txt}")
                    else:
                        st.success(f"✅ Stock Físico Total: {prod['stock_interno']}")
                    if pd.notna(prod.get('precio_promo')):
                        st.info(f"🏷️ Promo por vencimiento ({venc.mes_anio(prod['vence_promo'])}): S/ {float(prod['precio_promo']):.2f}")
                    st.markdown(f"**{nombre_full}**")
                    
                    with engine.connect() as conn:
                        df_ubis = pd.read_sql(text(f"""
                            SELECT su.id_ubicacion, u.nombre || COALESCE(' · ' || um.marca, '') AS nombre, su.cantidad, vu.vence
                            FROM Stock_Ubicaciones su
                            JOIN Ubicaciones_Estandar u ON su.id_ubicacion = u.id_ubicacion
                            LEFT JOIN Ubicacion_Marca um ON um.sku = su.sku AND um.id_ubicacion = su.id_ubicacion
                            {venc.JOIN_VENCE}
                            WHERE su.sku = :sku AND su.cantidad > 0
                            ORDER BY {venc.ORDEN_SALIDA}, um.marca NULLS LAST, u.nombre
                        """), conn, params={"sku": prod['sku']})
                    
                    ubi_selec_id = None
                    ubi_selec_nombre = ""
                    max_disp = prod['stock_interno']

                    if es_preventa:
                        max_disp = 999      # la preventa no toca estantes: al convertirla sale del que vence primero
                        if prod['stock_interno'] > 0:
                            st.caption("Lo que pase del stock de la tienda se pedirá al proveedor al convertirla en venta.")
                    elif df_ubis.empty and prod['stock_interno'] > 0:
                        st.warning("⚠️ Este producto no ha sido distribuido en ubicaciones. Se descontará del general.")
                    elif not df_ubis.empty:
                        st.markdown("📍 **Selecciona el estante (y marca) de retiro:**")
                        varios = len(df_ubis) > 1 and pd.notna(df_ubis.iloc[0]['vence'])
                        mapa_ubis = {}
                        for i_u, row in df_ubis.reset_index(drop=True).iterrows():
                            marca_primero = "⭐ " if (varios and i_u == 0) else "🗄️ "
                            mapa_ubis[f"{marca_primero}{row['nombre']} (Disp: {row['cantidad']} un.){venc.etiqueta_vence(row['vence'])}"] = \
                                (row['id_ubicacion'], row['nombre'], row['cantidad'])
                        if varios:
                            st.info(f"⭐ Saca de **{df_ubis.iloc[0]['nombre']}**: es el que vence primero{venc.etiqueta_vence(df_ubis.iloc[0]['vence'])}.")
                        sel_ubi = st.selectbox("Extraer de:", list(mapa_ubis.keys()), label_visibility="collapsed")
                        ubi_selec_id, ubi_selec_nombre, max_disp = mapa_ubis[sel_ubi]

                    c1, c2 = st.columns(2)
                    cantidad = c1.number_input("Cant.", min_value=1, max_value=int(max_disp) if max_disp > 0 else 1, value=1)
                    precio_sugerido = float(prod['precio']) if not es_salida else 0.0
                    precio_final = c2.number_input("Precio Unit.", value=precio_sugerido, disabled=es_salida)
                    
                    if st.button("➕ Agregar al Carrito", disabled=(max_disp <= 0)):
                        agregar_al_carrito(prod['sku'], nombre_full, cantidad, precio_final, True, max_disp, prod['macro_categoria'],
                                           None if es_preventa else ubi_selec_id, "" if es_preventa else ubi_selec_nombre)
                else:
                    st.warning("Producto sin stock o no encontrado en inventario."
                               + ("" if es_preventa else " Si lo tiene el proveedor, usa el modo 📝 Preventa."))
        
        else: 
            st.info("📦 Ítem Manual / Extra (Sin SKU en Base de Datos)")
            macro_manual = st.selectbox("Macrocategoría:", ["Pelucas", "Lentes", "Otros"], key="macro_man")
            desc_manual = st.text_input("Detalle / Descripción del producto o servicio:", placeholder="Ej: Peinado especial, redecilla extra...")
            
            c1, c2 = st.columns(2)
            cant_manual = c1.number_input("Cant.", min_value=1, value=1, key="cm")
            precio_manual = c2.number_input("Precio Unit.", value=0.0, key="pm", disabled=es_salida)
            
            if st.button("➕ Agregar Ítem Manual"):
                if desc_manual and desc_manual.strip():
                    nombre_formateado = f"[{macro_manual}] {desc_manual.strip()}"
                    agregar_al_carrito(None, nombre_formateado, cant_manual, precio_manual, False, None, macro_manual)
                else:
                    st.warning("⚠️ Debes ingresar el detalle o descripción del ítem.")

    # ------------------------------------------------------------------
    # COLUMNA DERECHA: PROCESAR (CARRITO EDITABLE)
    # ------------------------------------------------------------------
    with col_der:
        st.divider()
        st.caption("2. Confirmación (Puedes editar Cantidad/Precio o eliminar filas)")
        if st.session_state.get('venta_recien'):
            vr = st.session_state['venta_recien']
            st.success(f"✅ Venta #{vr['id']} registrada.")
            st.caption("Mensaje para el cliente (WhatsApp):")
            st.code(vr['msg'], language=None)
            if st.button("Cerrar", key="cerrar_venta_recien"):
                del st.session_state['venta_recien']
                st.rerun()
        if st.session_state.get('preventa_recien'):
            import preventas
            idp = st.session_state['preventa_recien']
            st.success(f"📝 Preventa #{idp} guardada (no se tocó el stock). Está en la pestaña «📝 Preventas».")
            from views.preventas_view import _aviso_consultar
            with engine.connect() as conn:
                aviso_consultar = _aviso_consultar(preventas.plan_stock(conn, idp))
            if aviso_consultar:
                st.warning(aviso_consultar)
            st.caption("Mensaje para el cliente (WhatsApp):")
            st.code(preventas.texto_cliente(idp), language=None)
            if st.button("Cerrar", key="cerrar_prev_recien"):
                del st.session_state['preventa_recien']
                st.rerun()
        
        if len(st.session_state.carrito) > 0:
            _completar_estantes(es_preventa)
            df_cart = pd.DataFrame(st.session_state.carrito)
            if 'precio_desc' not in df_cart.columns:
                df_cart['precio_desc'] = df_cart['precio']
            df_cart['precio_desc'] = df_cart['precio_desc'].fillna(df_cart['precio'])
            cols_cart = [c for c in ['sku', 'descripcion', 'cantidad', 'precio', 'precio_desc', 'subtotal'] if c in df_cart.columns]
            df_cart = df_cart[cols_cart + [c for c in df_cart.columns if c not in cols_cart]]
            
            edited_cart = st.data_editor(
                df_cart,
                column_config={
                    "cantidad": st.column_config.NumberColumn("Cant.", min_value=1, step=1, width="small"),
                    "macro_categoria": st.column_config.TextColumn("Línea", disabled=True, width="small"),
                    "precio": st.column_config.NumberColumn("Precio", min_value=0.0, width="small"),
                    "precio_desc": (st.column_config.NumberColumn("Precio rebajado", min_value=0.0, width="small",
                                                                  help="Lo que se le cobra (por unidad). El precio normal sale tachado en el mensaje al cliente.")
                                    if not es_salida else None),
                    "subtotal": st.column_config.NumberColumn("Subtotal", disabled=True, width="small"),
                    "descripcion": st.column_config.TextColumn("Descripción", width="medium"),
                    "sku": st.column_config.TextColumn("SKU", disabled=True),
                    "nombre_ubicacion": st.column_config.TextColumn("Estante", disabled=True, width="small"),
                    "id_ubicacion": None,
                    "es_inventario": None
                },
                num_rows="dynamic",
                hide_index=True,
                use_container_width=True,
                key="editor_carrito"
            )

            if not es_salida:
                edited_cart['precio_desc'] = edited_cart['precio_desc'].fillna(edited_cart['precio'])
            else:
                edited_cart['precio_desc'] = edited_cart['precio']      # la salida no cobra
            edited_cart['subtotal'] = edited_cart['cantidad'] * edited_cart['precio_desc']
            st.session_state.carrito = edited_cart.to_dict('records')
            
            suma_subtotal = float(edited_cart['subtotal'].sum()) if not edited_cart.empty else 0.0
            suma_lista = float((edited_cart['cantidad'] * edited_cart['precio']).sum()) if not edited_cart.empty else 0.0
            
            st.divider()

            if edited_cart.empty:
                st.warning("El carrito está vacío.")
                return

            # ==========================================================
            # MODO A: VENTA
            # ==========================================================
            if not es_salida:
                st.markdown(f"**Subtotal Items:** S/ {suma_subtotal:.2f}"
                            + (f" · sin descuento ~~S/ {suma_lista:.2f}~~ (ahorra S/ {suma_lista - suma_subtotal:.2f})"
                               if suma_lista - suma_subtotal > 0.005 else ""))

                with engine.connect() as conn:
                    grupos_df = pd.read_sql(text("SELECT DISTINCT grupo FROM EtapasCliente WHERE activo = TRUE ORDER BY grupo"), conn)
                
                lista_grupos = ["Todos"] + grupos_df['grupo'].tolist()
                idx_default = lista_grupos.index("Etapa 2") if "Etapa 2" in lista_grupos else 0
                if pv_edit:
                    idx_default = 0         # «Todos»: el cliente de la preventa puede estar en cualquier etapa
                
                col_g, col_c = st.columns(2)
                grupo_sel = col_g.selectbox("Filtrar por Grupo:", options=lista_grupos, index=idx_default)

                with engine.connect() as conn:
                    if grupo_sel == "Todos":
                        query_clientes = text("""
                            SELECT c.id_cliente, c.nombre_corto,
                                   COALESCE(
                                       (SELECT telefono FROM telefonoscliente WHERE id_cliente = c.id_cliente AND es_principal = TRUE AND activo = TRUE LIMIT 1),
                                       (SELECT lid FROM telefonoscliente WHERE id_cliente = c.id_cliente AND es_principal = TRUE AND activo = TRUE LIMIT 1),
                                       'Sin Contacto'
                                   ) as identificador
                            FROM Clientes c 
                            WHERE c.activo = TRUE 
                            ORDER BY c.nombre_corto
                        """)
                        cli_df = pd.read_sql(query_clientes, conn)
                    else:
                        query_clientes = text("""
                            SELECT c.id_cliente, c.nombre_corto,
                                   COALESCE(
                                       (SELECT telefono FROM telefonoscliente WHERE id_cliente = c.id_cliente AND es_principal = TRUE AND activo = TRUE LIMIT 1),
                                       (SELECT lid FROM telefonoscliente WHERE id_cliente = c.id_cliente AND es_principal = TRUE AND activo = TRUE LIMIT 1),
                                       'Sin Contacto'
                                   ) as identificador
                            FROM Clientes c
                            JOIN EtapasCliente e ON c.id_etapa = e.id_etapa
                            WHERE c.activo = TRUE AND e.grupo = :grupo
                            ORDER BY c.nombre_corto
                        """)
                        cli_df = pd.read_sql(query_clientes, conn, params={"grupo": grupo_sel})

                # Diccionario blindado: Ahora muestra "Nombre (Teléfono/LID)" para evitar colisiones
                lista_cli = {f"{row['nombre_corto']} ({row['identificador']})": row['id_cliente'] for i, row in cli_df.iterrows()}
                
                if not lista_cli:
                    col_c.warning(f"No hay clientes en {grupo_sel}.")
                    st.stop()

                idx_cli = 0
                if pv_edit:
                    idx_cli = next((i for i, v in enumerate(lista_cli.values()) if int(v) == pv_edit['id_cliente']), 0)
                nombre_cli = col_c.selectbox("Cliente:", options=list(lista_cli.keys()), index=idx_cli)
                id_cliente = lista_cli[nombre_cli]
                # datos de la preventa que se edita (solo si sigue siendo el mismo cliente)
                pv_mismo = bool(pv_edit) and int(id_cliente) == pv_edit['id_cliente']
                dn_prev = (pv_edit.get('direccion_nueva') or {}) if pv_mismo else {}

                costo_envio = st.number_input("Costo de Envío (Adicional al subtotal):", min_value=0.0,
                                              value=float(pv_edit['costo_envio']) if pv_edit else 0.0, step=1.0)

                with engine.connect() as conn:
                    q_dir = text("SELECT * FROM Direcciones WHERE id_cliente = :id AND activo = TRUE ORDER BY es_principal DESC, id_direccion DESC")
                    df_dirs = pd.read_sql(q_dir, conn, params={"id": id_cliente})

                usar_guardada = False
                datos_nuevos = {} 
                texto_direccion_final = ""
                tipo_envio_db = "OTROS"
                tipo_envio_ui = "Otros"
                
                opciones_visuales = {}
                if not df_dirs.empty:
                    for idx, row in df_dirs.iterrows():
                        t_db = row.get('tipo_envio', 'OTROS')
                        
                        if t_db == 'MOTO':
                            lbl = f"🏠 [Moto] {row.get('direccion_texto', '')} - {row.get('distrito', '')}"
                            if row.get('referencia') and pd.notna(row['referencia']): lbl += f" (Ref: {row['referencia']})"
                        elif t_db == 'AGENCIA':
                            lbl = f"🏢 [Age] {row.get('agencia_nombre', '')} - {row.get('sede_entrega', '')}"
                        else:
                            lbl = f"📦 [Otro] {str(row.get('observacion', ''))[:30]}"
                        
                        if row.get('es_principal'): lbl = "⭐ " + lbl
                        lbl += f" [ID:{row['id_direccion']}]"
                        
                        opciones_visuales[lbl] = row

                KEY_NUEVA = "➕ Usar una Nueva Dirección..."
                lista_desplegable = list(opciones_visuales.keys()) + [KEY_NUEVA]
                
                st.markdown("📍 **Datos de Entrega:**")
                idx_dir = 0
                if pv_mismo:
                    if dn_prev:
                        idx_dir = len(lista_desplegable) - 1
                    elif pv_edit.get('id_direccion'):
                        idx_dir = next((i for i, l in enumerate(lista_desplegable) if l.endswith(f"[ID:{int(pv_edit['id_direccion'])}]")), 0)
                seleccion_dir = st.selectbox("Elige destino:", options=lista_desplegable, index=idx_dir, label_visibility="collapsed")
                
                if seleccion_dir != KEY_NUEVA:
                    usar_guardada = True
                    dir_data = opciones_visuales[seleccion_dir]
                    tipo_envio_db = dir_data.get('tipo_envio', 'OTROS')
                    mapa_db_to_ui = {"MOTO": "Motorizado", "AGENCIA": "Agencia", "OTROS": "Otros"}
                    tipo_envio_ui = mapa_db_to_ui.get(tipo_envio_db, "Otros")
                    
                    if tipo_envio_db == 'AGENCIA':
                        texto_direccion_final = f"{dir_data.get('agencia_nombre', '')} - {dir_data.get('sede_entrega', '')} [DNI: {dir_data.get('dni_receptor', '')}]"
                        st.info(f"📦 Destino: **{texto_direccion_final}**")
                        if 'shalom' in str(dir_data.get('agencia_nombre') or '').lower():
                            # agencia exacta de Shalom (la usa el registro automático del envío)
                            from views import agencia_shalom
                            actual_sh = dir_data.get('shalom_destino') if pd.notna(dir_data.get('shalom_destino')) else None
                            ag_sh = agencia_shalom.selector(f"sh_guardada_{int(dir_data['id_direccion'])}", actual_sh,
                                                            label="🏢 Agencia Shalom exacta" + ("" if actual_sh else " (falta elegirla):"))
                            if ag_sh and ag_sh['nombre'] != actual_sh:
                                with engine.begin() as tx:
                                    tx.execute(text("UPDATE Direcciones SET shalom_destino_auto = FALSE, shalom_destino = :sd, sede_entrega = :se WHERE id_direccion = :idd"),
                                               {"sd": ag_sh['nombre'], "se": agencia_shalom.sede_texto(ag_sh), "idd": int(dir_data['id_direccion'])})
                                st.rerun()
                    elif tipo_envio_db == 'MOTO':
                        texto_direccion_final = f"{dir_data.get('direccion_texto', '')} - {dir_data.get('distrito', '')}"
                        if dir_data.get('referencia') and pd.notna(dir_data['referencia']): texto_direccion_final += f" (Ref: {dir_data['referencia']})"
                        st.info(f"🏠 Destino: **{texto_direccion_final}**")
                    else:
                        texto_direccion_final = f"{dir_data.get('observacion', 'Otros')}"
                        st.info(f"📍 Destino: **{texto_direccion_final}**")
                        
                    if not dir_data.get('es_principal'):
                        if st.button("⭐ Establecer como Dirección Principal", help="Hará que esta sea la dirección por defecto del cliente."):
                            with engine.begin() as tx:
                                tx.execute(text("UPDATE Direcciones SET es_principal=FALSE WHERE id_cliente=:id"), {"id": id_cliente})
                                tx.execute(text("UPDATE Direcciones SET es_principal=TRUE WHERE id_direccion=:idd"), {"idd": int(dir_data['id_direccion'])})
                            st.success("¡Dirección principal actualizada!")
                            time.sleep(1)
                            st.rerun()

                else:
                    st.warning("📝 Registro de Nuevos Datos de Envío:")
                    tipo_envio_ui = st.selectbox("Método de Envío", ["Motorizado", "Agencia", "Otros"],
                                                 index={"MOTO": 0, "AGENCIA": 1, "OTROS": 2}.get(dn_prev.get("tipo"), 0))
                    mapa_ui_to_db = {"Motorizado": "MOTO", "Agencia": "AGENCIA", "Otros": "OTROS"}
                    tipo_envio_db = mapa_ui_to_db[tipo_envio_ui]
                    
                    with st.container(border=True):
                        c_nom, c_tel = st.columns(2)
                        recibe = c_nom.text_input("Nombre Recibe:", value=dn_prev.get("nom") or nombre_cli)
                        telf = c_tel.text_input("Teléfono:", value=dn_prev.get("tel") or "")
                        
                        direcc, dist, ref, gps_link, dni, agencia, sede, obs_extra = "", "", "", "", "", "", "", ""
                        shalom_destino_nuevo = None
                        
                        if tipo_envio_ui == "Motorizado":
                            direcc = st.text_input("Dirección Exacta:", value=dn_prev.get("dir") or "")
                            c_dist, c_ref = st.columns(2)
                            dist = c_dist.text_input("Distrito:", value=dn_prev.get("dist") or "")
                            ref = c_ref.text_input("Referencia:", value=dn_prev.get("ref") or "")
                            gps_link = st.text_input("📍 Link GPS:", value=dn_prev.get("glink") or "")
                            obs_extra = st.text_input("Observación:", value=dn_prev.get("obs") or "")
                            texto_direccion_final = f"{direcc} - {dist} (Ref: {ref})"
                            
                        elif tipo_envio_ui == "Agencia":
                            c_dni, c_age = st.columns(2)
                            dni = c_dni.text_input("DNI:", value=dn_prev.get("dni") or "")
                            agencia = c_age.text_input("Agencia:", value=dn_prev.get("age") or "Shalom")
                            if "shalom" in agencia.lower():
                                from views import agencia_shalom
                                ag_sh = agencia_shalom.selector("sh_nueva_venta", dn_prev.get("sd"))
                                sede = agencia_shalom.sede_texto(ag_sh) if ag_sh else ""
                                shalom_destino_nuevo = ag_sh['nombre'] if ag_sh else None
                            else:
                                sede = st.text_input("Sede:", value=dn_prev.get("sede") or "")
                            obs_extra = st.text_input("Obs:", value=dn_prev.get("obs") or "")
                            texto_direccion_final = f"{agencia} - {sede}"
                            
                        else:
                            obs_extra = st.text_input("Observación / Lugar:", value=dn_prev.get("obs") or "")
                            texto_direccion_final = "Entrega Directa / Otro"

                        datos_nuevos = {
                            "tipo": tipo_envio_db, "nom": recibe, "tel": telf, 
                            "dir": direcc, "dist": dist, "ref": ref, "glink": gps_link, 
                            "dni": dni, "age": agencia, "sede": sede, "obs": obs_extra, "sd": shalom_destino_nuevo
                        }

                # 🛵 Courier del pedido (por venta: el mismo cliente puede ir un día por E-service y otro por InDriver)
                envio_moto = None
                if tipo_envio_db == 'MOTO':
                    import envios_moto
                    with st.container(border=True):
                        cc1, cc2 = st.columns([1, 2])
                        courier_ui = cc1.radio("🛵 Courier", list(envios_moto.COURIERS.values()), key="venta_courier")
                        courier = next(k for k, v in envios_moto.COURIERS.items() if v == courier_ui)
                        envio_moto = {"courier": courier}
                        em_prev = (pv_edit.get('envio_moto') or {}) if pv_edit else {}
                        if courier == 'ESERVICE':
                            envio_moto["tarifa"] = cc2.number_input(
                                "Tarifa E-service, costo nuestro (S/)", min_value=0.0, step=1.0,
                                value=float(em_prev['tarifa']) if em_prev.get('tarifa') is not None else envios_moto.TARIFA_ESERVICE,
                                help="S/10 normal; súbela si es zona alejada (p. ej. S/13).")
                            cc2.caption("El cliente no paga envío. El motorizado cobra lo que quede pendiente (contraentrega).")
                        else:
                            paga_ui = cc2.radio("¿Quién paga el envío?", ["El cliente al conductor, al llegar",
                                                                          "El cliente nos lo pagó (va en «Costo de Envío»)"],
                                                key="venta_envio_paga")
                            envio_moto["envio_paga"] = 'incluido' if paga_ui.startswith("El cliente nos") else 'cliente'
                            if envio_moto["envio_paga"] == 'incluido':
                                envio_moto["cobrado_cliente"] = float(costo_envio)
                                cc2.markdown(f"Cobrado al cliente por el envío: **S/ {costo_envio:.2f}** (campo «Costo de Envío»)")
                                pagar = cc2.number_input(
                                    "Lo que le pagaremos al conductor, aprox. (S/)", min_value=0.0, step=1.0,
                                    value=float(em_prev['costo_estimado']) if em_prev.get('costo_estimado') is not None else None,
                                    placeholder="Lo que cobra InDriver por el viaje",
                                    help="Casi nunca es igual a lo que se le cobró al cliente. El monto real se anota en "
                                         "Seguimiento al marcar «Entregado».")
                                envio_moto["costo_estimado"] = pagar
                                if costo_envio <= 0:
                                    cc2.warning("Pon arriba en «Costo de Envío» lo que el cliente pagó por el envío.")
                                if pagar is None:
                                    cc2.warning("Pon cuánto le pagarás al conductor (aprox.).")
                                elif costo_envio > 0:
                                    dif = costo_envio - pagar
                                    (cc2.success if dif >= 0 else cc2.error)(
                                        f"{'Ganancia' if dif >= 0 else 'Costo'} en el envío: S/ {abs(dif):.2f}")
                            else:
                                cc2.caption("Lo normal en InDriver: el producto se paga adelantado y el envío al conductor.")

                clave_agencia = None
                es_agencia_clave = (tipo_envio_db == 'AGENCIA')
                
                if es_agencia_clave:
                    if 'clave_temp' not in st.session_state: st.session_state['clave_temp'] = str(random.randint(1000, 9999))
                    col_k1, col_k2 = st.columns([1,2])
                    clave_agencia = col_k1.text_input("Clave", value=st.session_state['clave_temp'])
                    col_k2.info("🔐 Clave de Entrega (Requerido para Agencia)")

                total_final = suma_subtotal + costo_envio
                
                st.divider()
                st.markdown(f"### 💰 Total a Cobrar: S/ {total_final:.2f}")
                
                c_adelanto, c_restante = st.columns(2)
                valor_adelanto = float(total_final)
                if pv_edit and pv_edit.get('pago_esperado') is not None and abs(pv_edit['pago_esperado'] - pv_edit['total']) > 0.01:
                    valor_adelanto = min(float(pv_edit['pago_esperado']), float(total_final))   # pago parcial: se respeta
                adelanto = c_adelanto.number_input("Pago para confirmar (S/):" if es_preventa else "Adelanto pagado (S/):",
                                                   min_value=0.0, max_value=float(total_final), value=valor_adelanto, step=1.0,
                                                   help=("Monto que esperas por Yape: si llega con el nombre del cliente, la preventa se "
                                                         "convierte sola en venta." if es_preventa else None))
                restante = total_final - adelanto
                
                if es_preventa:
                    if restante > 0:
                        c_restante.info(f"Al recibir: S/ {restante:.2f}")
                elif restante > 0:
                    c_restante.error(f"⚠️ Restante por cobrar: S/ {restante:.2f}")
                else:
                    c_restante.success("✅ Pagado en su totalidad")
                
                nota_venta = st.text_input("Nota Interna:", placeholder="Opcional", value=pv_edit['nota'] if pv_edit else "")

                import datetime as dt_fe
                import fecha_entrega
                f_prev = pv_edit.get('fecha_entrega') if pv_edit else None
                c_fe, c_fe2 = st.columns([1, 2], vertical_alignment="bottom")
                f_entrega = c_fe.date_input("📅 Fecha de envío acordada (opcional)", value=f_prev, format="DD/MM/YYYY",
                                            min_value=min(f_prev, dt_fe.date.today()) if f_prev else dt_fe.date.today(),
                                            help="Déjala vacía para enviarlo lo antes posible. Con fecha, no entra antes en la lista de E-service.")
                if f_entrega:
                    c_fe2.caption(f"Se enviará el **{fecha_entrega.texto(f_entrega)}**.")

                falta_agencia_sh = (not usar_guardada and bool(datos_nuevos) and datos_nuevos.get("tipo") == "AGENCIA"
                                    and "shalom" in str(datos_nuevos.get("age") or "").lower() and not datos_nuevos.get("sd"))
                if es_preventa:
                    etiqueta_btn = f"💾 GUARDAR CAMBIOS (preventa #{pv_edit['id']})" if pv_edit else "📝 GUARDAR PREVENTA"
                    if st.button(etiqueta_btn, type="primary", use_container_width=True):
                        if falta_agencia_sh:
                            st.error("🏢 Elige la agencia Shalom de destino (puedes buscarla por la dirección que te dio el cliente).")
                            st.stop()
                        try:
                            import preventas
                            datos_prev = dict(
                                tipo_envio=tipo_envio_ui, tipo_envio_db=tipo_envio_db,
                                costo_envio=costo_envio, total=total_final, pago_esperado=adelanto, nota=nota_venta,
                                texto_direccion=texto_direccion_final,
                                id_direccion=int(dir_data['id_direccion']) if usar_guardada else None,
                                direccion_nueva=datos_nuevos if (not usar_guardada and datos_nuevos) else None,
                                envio_moto=envio_moto, clave=clave_agencia, fecha_entrega=f_entrega)
                            if pv_edit:
                                id_prev = preventas.actualizar(pv_edit['id'], id_cliente, st.session_state.carrito, **datos_prev)
                            else:
                                id_prev = preventas.crear(id_cliente, st.session_state.carrito, **datos_prev)
                            st.session_state['preventa_recien'] = id_prev
                            st.session_state.carrito = []
                            for k in ('clave_temp', 'pv_edit', 'editor_carrito'):
                                st.session_state.pop(k, None)
                            st.rerun()
                        except Exception as e:
                            st.error(f"Error al guardar la preventa: {e}")
                    st.stop()

                if st.button("✅ REGISTRAR VENTA", type="primary", use_container_width=True):
                    with engine.connect() as conn_chk:
                        faltan = []
                        for it in st.session_state.carrito:
                            if it.get('es_inventario') and it.get('sku') is not None and it['sku'] == it['sku']:
                                disp = conn_chk.execute(text("SELECT stock_interno FROM Variantes WHERE sku=:s"), {"s": it['sku']}).scalar() or 0
                                if int(it['cantidad']) > disp:
                                    faltan.append(f"{it['sku']} (hay {disp}, pides {int(it['cantidad'])})")
                    if faltan:
                        st.error("❌ Sin stock suficiente en la tienda: " + ", ".join(faltan)
                                 + ". Si lo vas a pedir al proveedor, guárdalo como 📝 Preventa y conviértela.")
                        st.stop()
                    if falta_agencia_sh:
                        st.error("🏢 Elige la agencia Shalom de destino (puedes buscarla por la dirección que te dio el cliente).")
                        st.stop()
                    try:
                        fecha_entrega.asegurar()
                        with engine.connect() as conn:
                            trans = conn.begin()
                            
                            has_macro_col = False
                            try:
                                conn.execute(text("SELECT macro_categoria FROM DetalleVenta LIMIT 1"))
                                has_macro_col = True
                            except: pass

                            has_ubi_col = False
                            try:
                                conn.execute(text("SELECT id_ubicacion FROM DetalleVenta LIMIT 1"))
                                has_ubi_col = True
                            except: pass

                            if not usar_guardada and datos_nuevos:
                                conn.execute(text("UPDATE Direcciones SET es_principal = FALSE WHERE id_cliente = :id"), {"id": id_cliente})
                                
                                conn.execute(text("""
                                    INSERT INTO Direcciones (id_cliente, tipo_envio, nombre_receptor, telefono_receptor, 
                                    direccion_texto, distrito, referencia, gps_link, dni_receptor, agencia_nombre, sede_entrega, observacion, activo, es_principal, shalom_destino)
                                    VALUES (:id, :tipo, :nom, :tel, :dir, :dist, :ref, :glink, :dni, :age, :sede, :obs, TRUE, TRUE, :sd)
                                """), {"id": id_cliente, **datos_nuevos})

                            nota_full = f"{nota_venta} | Envío: {texto_direccion_final}"
                            
                            res_v = conn.execute(text("""
                                INSERT INTO Ventas (id_cliente, tipo_envio, costo_envio, total_venta, nota, clave_seguridad, pendiente_pago, fecha_entrega)
                                VALUES (:idc, :tipo, :costo, :total, :nota, :clave, :pendiente, :fe) RETURNING id_venta
                            """), {"idc": id_cliente, "tipo": tipo_envio_ui, "costo": costo_envio, "total": total_final, "nota": nota_full, "clave": clave_agencia, "pendiente": restante, "fe": f_entrega})
                            
                            id_venta = res_v.fetchone()[0]
                            if envio_moto:
                                import envios_moto
                                envios_moto.crear(conn, id_venta, **envio_moto)

                            for item in st.session_state.carrito:
                                mac_val = item.get('macro_categoria', 'Otros')
                                id_ubi = item.get('id_ubicacion')
                                
                                if pd.isna(id_ubi):
                                    id_ubi = None
                                else:
                                    id_ubi = int(id_ubi)
                                
                                # 💡 NUEVA LÍNEA: Convertir NaN de Pandas a None para SQL
                                sku_val = None if pd.isna(item['sku']) else item['sku']
                                cobra_u = item.get('precio_desc')        # precio rebajado = lo que se cobra
                                cobra_u = float(item['precio']) if cobra_u is None or pd.isna(cobra_u) else float(cobra_u)
                                
                                if has_macro_col and has_ubi_col:
                                    conn.execute(text("""
                                        INSERT INTO DetalleVenta (id_venta, sku, descripcion, cantidad, precio_unitario, subtotal, es_inventario, macro_categoria, id_ubicacion, precio_lista)
                                        VALUES (:idv, :sku, :desc, :cant, :pu, :sub, :inv, :mac, :idu, :pl)
                                    """), {"idv": id_venta, "sku": sku_val, "desc": item['descripcion'], "cant": int(item['cantidad']), "pu": cobra_u, "sub": float(item['subtotal']), "inv": item['es_inventario'], "mac": mac_val, "idu": id_ubi,
                                           "pl": float(item['precio']) if float(item['precio']) - cobra_u > 0.005 else None})
                                elif has_macro_col:
                                    conn.execute(text("""
                                        INSERT INTO DetalleVenta (id_venta, sku, descripcion, cantidad, precio_unitario, subtotal, es_inventario, macro_categoria)
                                        VALUES (:idv, :sku, :desc, :cant, :pu, :sub, :inv, :mac)
                                    """), {"idv": id_venta, "sku": sku_val, "desc": item['descripcion'], "cant": int(item['cantidad']), "pu": cobra_u, "sub": float(item['subtotal']), "inv": item['es_inventario'], "mac": mac_val})
                                else:
                                    conn.execute(text("""
                                        INSERT INTO DetalleVenta (id_venta, sku, descripcion, cantidad, precio_unitario, subtotal, es_inventario)
                                        VALUES (:idv, :sku, :desc, :cant, :pu, :sub, :inv)
                                    """), {"idv": id_venta, "sku": sku_val, "desc": item['descripcion'], "cant": int(item['cantidad']), "pu": cobra_u, "sub": float(item['subtotal']), "inv": item['es_inventario']})

                                if item['es_inventario']:
                                    res_s = conn.execute(text("UPDATE Variantes SET stock_interno = stock_interno - :c WHERE sku=:s RETURNING stock_interno"),
                                                         {"c": int(item['cantidad']), "s": item['sku']})
                                    nuevo_s = res_s.scalar()
                                    
                                    if id_ubi is not None:
                                        conn.execute(text("UPDATE Stock_Ubicaciones SET cantidad = cantidad - :c WHERE sku = :s AND id_ubicacion = :idu"),
                                                     {"c": int(item['cantidad']), "s": item['sku'], "idu": id_ubi})
                                    elif nuevo_s <= 0: 
                                        conn.execute(text("UPDATE Variantes SET ubicacion = '' WHERE sku=:s"), {"s": item['sku']})
                                    
                                    nota_mov = f"Venta #{id_venta}" + (f" ({item['nombre_ubicacion']})" if item.get('nombre_ubicacion') else "")
                                    conn.execute(text("""
                                        INSERT INTO Movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, nota, id_cliente) 
                                        VALUES (:sku, 'VENTA', :c, (SELECT stock_interno + :c FROM Variantes WHERE sku=:sku), :nue, :nota, :idc)
                                    """), {"sku": item['sku'], "c": int(item['cantidad']), "nue": nuevo_s, "nota": nota_mov, "idc": id_cliente})
                            
                            trans.commit()
                        
                        skus_vendidos = [item["sku"] for item in st.session_state.carrito if item["sku"] is not None]
                        if skus_vendidos:
                            threading.Thread(target=sync_woo_background, args=(skus_vendidos,)).start()

                        st.balloons()
                        recalcular_comprador_en_segundo_plano(id_cliente)
                        st.success(f"¡Venta #{id_venta} registrada exitosamente!")
                        try:
                            import preventas
                            if usar_guardada:
                                d_dest = {"tipo": tipo_envio_db, "dist": dir_data.get('distrito'), "age": dir_data.get('agencia_nombre'),
                                          "sede": dir_data.get('sede_entrega')}
                            else:
                                d_dest = datos_nuevos
                            d_dest = {k: (None if (v is not None and not isinstance(v, str) and pd.isna(v)) else v) for k, v in (d_dest or {}).items()}
                            items_msg = [{"sku": it['sku'], "descripcion": it['descripcion'], "cantidad": it['cantidad'],
                                          "cobra": float(it['subtotal']), "lista": float(it['cantidad']) * float(it['precio'])}
                                         for it in st.session_state.carrito]
                            st.session_state['venta_recien'] = {"id": id_venta, "msg": preventas.armar_resumen(
                                items_msg, costo_envio, preventas.destino_corto(d_dest, tipo_envio_db, texto_direccion_final),
                                tipo_envio_db, envio_moto, total_final, adelanto, es_venta=True)}
                        except Exception as e_msg:
                            print(f"[ventas] no se pudo armar el mensaje: {e_msg}")
                        st.session_state.carrito = []
                        if 'clave_temp' in st.session_state: del st.session_state['clave_temp']
                        time.sleep(2)
                        st.rerun()
                    except Exception as e:
                        st.error(f"Error al registrar la venta: {e}")

            # ==========================================================
            # MODO B: SALIDA (Merma)
            # ==========================================================
            else:
                st.warning("⚠️ Estás registrando una salida de stock (Sin cobro).")
                motivo_salida = st.selectbox("Motivo:", ["Merma / Dañado", "Regalo / Marketing", "Uso Personal", "Ajuste Inventario"])
                detalle_motivo = st.text_input("Detalle (Opcional):", placeholder="Ej: Se rompió una luna...")
                
                if st.button("📉 CONFIRMAR SALIDA", type="primary"):
                    try:
                        with engine.connect() as conn:
                            trans = conn.begin()
                            items_procesados = 0
                            for item in st.session_state.carrito:
                                if item['es_inventario']:
                                    id_ubi = item.get('id_ubicacion')
                                    
                                    if pd.isna(id_ubi):
                                        id_ubi = None
                                    else:
                                        id_ubi = int(id_ubi)
                                        
                                    res_s = conn.execute(text("UPDATE Variantes SET stock_interno = stock_interno - :c WHERE sku=:s RETURNING stock_interno"),
                                        {"c": int(item['cantidad']), "s": item['sku']})
                                    nuevo_s = res_s.scalar()
                                    
                                    if id_ubi is not None:
                                        conn.execute(text("UPDATE Stock_Ubicaciones SET cantidad = cantidad - :c WHERE sku = :sku AND id_ubicacion = :idu"),
                                                     {"c": int(item['cantidad']), "sku": item['sku'], "idu": id_ubi})
                                    elif nuevo_s <= 0: 
                                        conn.execute(text("UPDATE Variantes SET ubicacion = '' WHERE sku=:s"), {"s": item['sku']})
                                        
                                    nota_completa = f"{motivo_salida}" + (f" - {detalle_motivo}" if detalle_motivo else "") + (f" (Estante: {item['nombre_ubicacion']})" if item.get('nombre_ubicacion') else "")
                                    conn.execute(text("""
                                            INSERT INTO Movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, nota)
                                            VALUES (:sku, 'SALIDA', :c, :ant, :nue, :nota)
                                        """), {"sku": item['sku'], "c": int(item['cantidad']), "ant": nuevo_s + int(item['cantidad']), "nue": nuevo_s, "nota": nota_completa})
                                    items_procesados += 1
                            trans.commit()

                        skus_vendidos = [item["sku"] for item in st.session_state.carrito if item["sku"] is not None]
                        if skus_vendidos:
                            threading.Thread(target=sync_woo_background, args=(skus_vendidos,)).start()

                        if items_procesados > 0:
                            st.success(f"✅ ¡Salida registrada! ({items_procesados} productos actualizados)")
                        else:
                            st.warning("⚠️ El carrito solo tenía ítems manuales; no se descontó inventario físico.")
                            
                        st.session_state.carrito = []
                        time.sleep(1.5)
                        st.rerun()

                    except Exception as e:
                        st.error(f"❌ Error al procesar la salida: {e}")

def render_gestion_ventas():
    st.subheader("📜 Búsqueda y Anulación de Ventas")
    
    with engine.connect() as conn:
        query = text("""
            SELECT v.id_venta, v.fecha_venta, c.nombre_corto as cliente, 
                   COALESCE(
                       (SELECT telefono FROM telefonoscliente WHERE id_cliente = c.id_cliente AND es_principal = TRUE AND activo = TRUE LIMIT 1),
                       (SELECT lid FROM telefonoscliente WHERE id_cliente = c.id_cliente AND es_principal = TRUE AND activo = TRUE LIMIT 1),
                       'Sin Contacto'
                   ) as identificador,
                   v.total_venta, v.nota, v.anulado
            FROM Ventas v
            LEFT JOIN Clientes c ON v.id_cliente = c.id_cliente
            ORDER BY v.id_venta DESC LIMIT 100
        """)
        df_ventas = pd.read_sql(query, conn)
        
    if df_ventas.empty:
        st.info("No hay ventas registradas.")
        return

    # Inyectamos el identificador dinámico en la lista de opciones
    opciones = df_ventas.apply(
        lambda row: f"#{row['id_venta']} | {row['fecha_venta'].strftime('%d/%m/%Y %H:%M') if pd.notnull(row['fecha_venta']) else ''} | {row['cliente']} ({row['identificador']}) | S/ {row['total_venta']} {'(❌ ANULADA)' if row['anulado'] else ''}", 
        axis=1
    ).tolist()
    
    mapa_ids = dict(zip(opciones, df_ventas['id_venta']))
    
    seleccion = st.selectbox("Selecciona una venta reciente (Últimas 100):", opciones)
    id_venta_sel = mapa_ids[seleccion]
    
    with engine.connect() as conn:
        venta_info = conn.execute(text("SELECT * FROM Ventas WHERE id_venta = :id"), {"id": int(id_venta_sel)}).fetchone()
        
        has_mac = False
        try:
            conn.execute(text("SELECT macro_categoria FROM DetalleVenta LIMIT 1"))
            has_mac = True
        except: pass

        has_ubi_col = False
        try:
            conn.execute(text("SELECT id_ubicacion FROM DetalleVenta LIMIT 1"))
            has_ubi_col = True
        except: pass

        if has_mac and has_ubi_col:
            detalles = pd.read_sql(text("SELECT sku, macro_categoria as linea, descripcion, cantidad, precio_unitario, subtotal, es_inventario, id_ubicacion FROM DetalleVenta WHERE id_venta = :id"), conn, params={"id": int(id_venta_sel)})
        elif has_mac:
            detalles = pd.read_sql(text("SELECT sku, macro_categoria as linea, descripcion, cantidad, precio_unitario, subtotal, es_inventario FROM DetalleVenta WHERE id_venta = :id"), conn, params={"id": int(id_venta_sel)})
        else:
            detalles = pd.read_sql(text("SELECT sku, descripcion, cantidad, precio_unitario, subtotal, es_inventario FROM DetalleVenta WHERE id_venta = :id"), conn, params={"id": int(id_venta_sel)})

    st.markdown(f"### Detalle de Venta #{id_venta_sel}")
    if venta_info.anulado:
        st.error("⚠️ ESTA VENTA SE ENCUENTRA ANULADA.")
    
    st.dataframe(detalles.drop(columns=['id_ubicacion'], errors='ignore'), use_container_width=True, hide_index=True)
    st.caption(f"**Nota de Venta:** {venta_info.nota}")
    
    if not venta_info.anulado:
        st.warning("Al anular, se devolverá el stock a la ubicación física de origen automáticamente.")
        if st.button("🚫 Anular Venta y Devolver Stock", type="primary"):
            with engine.connect() as conn:
                trans = conn.begin()
                try:
                    conn.execute(text("UPDATE Ventas SET anulado = TRUE WHERE id_venta = :id"), {"id": int(id_venta_sel)})
                    
                    for idx, item in detalles.iterrows():
                        if item['es_inventario']:
                            # Restaurar Stock Global
                            res = conn.execute(text("UPDATE Variantes SET stock_interno = stock_interno + :c WHERE sku = :s RETURNING stock_interno"), 
                                               {"c": int(item['cantidad']), "s": item['sku']})
                            nuevo_stock = res.scalar()
                            
                            # Restaurar en el Estante Exacto
                            if has_ubi_col and pd.notna(item.get('id_ubicacion')):
                                conn.execute(text("""
                                    UPDATE Stock_Ubicaciones 
                                    SET cantidad = cantidad + :c 
                                    WHERE sku = :sku AND id_ubicacion = :idu
                                """), {"c": int(item['cantidad']), "sku": item['sku'], "idu": int(item['id_ubicacion'])})
                            
                            conn.execute(text("""
                                INSERT INTO Movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, nota)
                                VALUES (:s, 'ANULACION', :c, :ant, :nue, :nota)
                            """), {
                                "s": item['sku'], "c": int(item['cantidad']), 
                                "ant": nuevo_stock - int(item['cantidad']), 
                                "nue": nuevo_stock, "nota": f"Anulación Venta #{id_venta_sel}"
                            })
                    trans.commit()

                    skus_anulados = [item['sku'] for idx, item in detalles.iterrows() if item['es_inventario'] and item['sku'] is not None]
                    if skus_anulados:
                        threading.Thread(target=sync_woo_background, args=(skus_anulados,)).start()

                    recalcular_comprador_en_segundo_plano(getattr(venta_info, 'id_cliente', None))
                    st.success("✅ Venta anulada y stock restaurado en su ubicación original.")
                    time.sleep(2)
                    st.rerun()
                except Exception as e:
                    trans.rollback()
                    st.error(f"Error al anular: {e}")

SUNAT_SCRIPT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "recurrente", "boletas_sunat.py")
SUNAT_LOG = os.path.expanduser("~/logs_sunat/boletas.log")
SUNAT_LOCK = os.path.expanduser("~/.boletas_sunat.lock")


def _sunat_en_marcha():
    import fcntl
    try:
        with open(SUNAT_LOCK, "a") as f:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(f, fcntl.LOCK_UN)
        return False
    except BlockingIOError:
        return True
    except Exception:
        return False


def render_boletas_auto():
    """Boletas automáticas en SUNAT (recurrente/boletas_sunat.py): límites, botón y registro."""
    import subprocess
    import sys
    from datetime import datetime
    from zoneinfo import ZoneInfo

    with st.expander("🤖 Boletas automáticas en SUNAT (todos los días 05:00)", expanded=False):
        try:
            with engine.begin() as conn:
                conn.execute(text("""CREATE TABLE IF NOT EXISTS sunat_config (
                    clave VARCHAR(40) PRIMARY KEY, valor TEXT, actualizado TIMESTAMP DEFAULT NOW())"""))
                conn.execute(text("""CREATE TABLE IF NOT EXISTS sunat_boletas_log (
                    id SERIAL PRIMARY KEY, fecha TIMESTAMP DEFAULT (NOW() - INTERVAL '5 hours'),
                    corrida VARCHAR(40), origen VARCHAR(20), id_venta INTEGER, monto NUMERIC(10,2),
                    estado VARCHAR(20), boleta VARCHAR(30), documento VARCHAR(40), detalle TEXT)"""))
                cfg = dict(conn.execute(text("SELECT clave, valor FROM sunat_config")).fetchall())
                hoy = datetime.now(ZoneInfo("America/Lima")).date()
                n_hoy = conn.execute(text("""SELECT COUNT(*) FROM ventas WHERE fecha_facturacion = :h
                    AND numero_boleta LIKE 'EB%%' AND anulado = FALSE"""), {"h": hoy}).scalar()
                mes = conn.execute(text("""SELECT COALESCE(SUM(total_venta), 0) FROM ventas
                    WHERE numero_boleta LIKE 'EB%%' AND anulado = FALSE
                      AND fecha_facturacion >= date_trunc('month', CAST(:h AS date))
                      AND fecha_facturacion <= :h"""), {"h": hoy}).scalar()
        except Exception as e:
            st.error(f"No se pudo leer la configuración: {e}")
            return

        activo = str(cfg.get("activo", "1")) == "1"
        monto_max = float(cfg.get("monto_max", 400))
        max_dia = int(cfg.get("max_dia", 10))
        max_mes = float(cfg.get("max_mes", 5000))
        espera_seg = int(float(cfg.get("espera_seg", 30)))

        c1, c2 = st.columns(2)
        c1.metric("Boletas emitidas hoy", f"{n_hoy} / {max_dia}")
        c2.metric("Emitido este mes", f"S/ {float(mes):,.2f}", f"tope S/ {max_mes:,.0f}", delta_color="off")

        st.caption("Reglas: ventas de días anteriores, de la más antigua a la más nueva; se saltan las de pago "
                   "pendiente, las mayores al máximo por venta y las que repiten el monto de la boleta anterior del "
                   "mismo día. Si el portal de SUNAT falla, se detiene y sigue al día siguiente.")

        with st.form("form_sunat_cfg"):
            n_activo = st.checkbox("Emisión automática activada (05:00)", value=activo)
            f1, f2, f3 = st.columns(3)
            n_monto = f1.number_input("Máximo por venta (S/)", min_value=1.0, value=monto_max, step=10.0)
            n_dia = f2.number_input("Máximo de boletas por día", min_value=0, value=max_dia, step=1)
            n_mes = f3.number_input("Máximo emitido al mes (S/)", min_value=0.0, value=max_mes, step=100.0)
            n_espera = st.number_input("Segundos de espera entre boletas (SUNAT exige al menos 20)",
                                       min_value=20, value=max(espera_seg, 20), step=5)
            if st.form_submit_button("💾 Guardar límites"):
                with engine.begin() as conn:
                    for k, v in {"activo": "1" if n_activo else "0", "monto_max": str(n_monto),
                                 "max_dia": str(int(n_dia)), "max_mes": str(n_mes),
                                 "espera_seg": str(int(n_espera))}.items():
                        conn.execute(text("""INSERT INTO sunat_config (clave, valor, actualizado) VALUES (:k, :v, NOW())
                            ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor, actualizado = NOW()"""),
                                     {"k": k, "v": v})
                st.success("Límites guardados.")
                st.rerun()

        en_marcha = _sunat_en_marcha()
        if en_marcha:
            st.info("⏳ Hay una emisión de boletas en marcha. Actualiza la página en unos minutos para ver el resultado.")
        if st.button("🚀 Emitir boletas ahora", type="primary", disabled=en_marcha,
                     help="Emite en SUNAT las boletas que tocan hoy según los límites (lo mismo que hace el proceso de las 05:00)."):
            os.makedirs(os.path.dirname(SUNAT_LOG), exist_ok=True)
            with open(SUNAT_LOG, "a") as log:
                subprocess.Popen([sys.executable, "-u", SUNAT_SCRIPT, "--aplicar", "--origen=panel"],
                                 cwd=os.path.dirname(os.path.dirname(SUNAT_SCRIPT)),
                                 stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            st.success("Emisión iniciada. Cada boleta tarda alrededor de un minuto; actualiza para ver el avance.")
            time.sleep(2)
            st.rerun()

        with engine.connect() as conn:
            revisar = pd.read_sql(text("""
                SELECT l.id, l.fecha, l.id_venta, l.monto, l.boleta, l.detalle FROM sunat_boletas_log l
                WHERE l.estado = 'POR_REVISAR' AND NOT EXISTS (
                    SELECT 1 FROM sunat_boletas_log r WHERE r.estado = 'REVISADA'
                      AND r.id_venta = l.id_venta AND r.id > l.id)
                ORDER BY l.id"""), conn)
            registro = pd.read_sql(text("""
                SELECT fecha AS "Fecha", origen AS "Origen", id_venta AS "Venta", monto AS "Monto",
                       estado AS "Estado", boleta AS "Boleta", documento AS "Cliente en boleta", detalle AS "Detalle"
                FROM sunat_boletas_log ORDER BY id DESC LIMIT 60"""), conn)

        if not revisar.empty:
            st.error("⚠️ Ventas por revisar: falló algo justo al emitir y no se sabe si la boleta salió. "
                     "Búscalas en SUNAT → Consultar Boleta de Venta. Si salió, pon el número abajo en Facturación "
                     "Individual; después márcala como revisada para que el proceso automático la vuelva a considerar.")
            for _, r in revisar.iterrows():
                cc1, cc2 = st.columns([4, 1])
                cc1.write(f"Venta **{r['id_venta']}** · S/ {r['monto']} · {r['fecha']:%d/%m %H:%M} — {r['detalle']}")
                if cc2.button("✔️ Revisada", key=f"sunat_rev_{r['id']}"):
                    with engine.begin() as conn:
                        conn.execute(text("""INSERT INTO sunat_boletas_log (origen, id_venta, monto, estado, detalle)
                            VALUES ('panel', :v, :m, 'REVISADA', 'marcada como revisada en el panel')"""),
                                     {"v": int(r["id_venta"]), "m": r["monto"]})
                    st.rerun()

        st.markdown("**Registro reciente**")
        if registro.empty:
            st.caption("Todavía no hay corridas.")
        else:
            st.dataframe(registro, hide_index=True, width='stretch')


def render_facturacion():
    render_boletas_auto()
    st.subheader("🧾 Facturación Individual")
    st.info("Sistema protegido: No permite boletas duplicadas y formatea los nombres automáticamente.")

    # --- 1. CARGAR LISTA DE VENTAS PENDIENTES ---
    with engine.connect() as conn:
        # AQUÍ ESTÁ EL CAMBIO: Se agregó "AND v.anulado = FALSE"
        query_pendientes = text("""
            SELECT 
                v.id_venta,
                c.nombre_corto,
                v.fecha_venta,
                v.total_venta
            FROM Ventas v
            JOIN Clientes c ON v.id_cliente = c.id_cliente
            WHERE v.facturado = FALSE AND v.anulado = FALSE
            ORDER BY v.id_venta ASC
        """)
        df_pendientes = pd.read_sql(query_pendientes, conn)

    if df_pendientes.empty:
        st.success("🎉 ¡Felicidades! No hay facturas pendientes.")
    else:
        # (El resto del código de render_facturacion se mantiene exactamente igual...)
        # --- 2. SELECTOR DE VENTA ---
        opciones_venta = df_pendientes['id_venta'].tolist()
        
        def formato_opcion(id_v):
            fila = df_pendientes[df_pendientes['id_venta'] == id_v]
            if not fila.empty:
                row = fila.iloc[0]
                return f"🆔 {row['id_venta']} | 📅 {row['fecha_venta']} | 👤 {row['nombre_corto']} | 💰 S/ {row['total_venta']}"
            return f"Venta {id_v}"

        seleccion_id = st.selectbox("👇 Elige la venta a procesar:", options=opciones_venta, format_func=formato_opcion)

        st.divider()

        if seleccion_id:
            with engine.connect() as conn:
                # A) Datos Cliente (Incluimos DNI para el cambio 1.2)
                query_cliente = text("""
                    SELECT c.id_cliente, c.nombre, c.apellido, c.dni, c.google_id, c.telefono, c.nombre_corto 
                    FROM Ventas v JOIN Clientes c ON v.id_cliente = c.id_cliente 
                    WHERE v.id_venta = :id
                """)
                cliente_data = pd.read_sql(query_cliente, conn, params={"id": int(seleccion_id)}).iloc[0]

                # B) Datos de Dirección (Cambio 1.3: nombre_receptor y dni_receptor)
                query_dir = text("""
                    SELECT nombre_receptor, dni_receptor 
                    FROM Direcciones 
                    WHERE id_cliente = :id_cli 
                    ORDER BY id_direccion DESC LIMIT 1
                """)
                dir_res = conn.execute(query_dir, {"id_cli": int(cliente_data['id_cliente'])}).fetchone()
                
                # C) Items (Se mantiene igual)
                query_items = text("""
                    SELECT d.sku as "Código", d.descripcion as "Descripción", d.cantidad as "Cant.", 
                           d.precio_unitario as "P.Unit", (d.cantidad * d.precio_unitario) as "Total"
                    FROM DetalleVenta d WHERE d.id_venta = :id
                    UNION ALL
                    SELECT 'ENVIO', 'Servicio de Envío', 1, v.costo_envio, v.costo_envio
                    FROM Ventas v WHERE v.id_venta = :id AND v.costo_envio > 0
                """)
                df_items = pd.read_sql(query_items, conn, params={"id": int(seleccion_id)})

            col_datos, col_tabla = st.columns([1, 2])
            
            with col_datos:
                st.markdown(f"#### 👤 {cliente_data['nombre_corto']}")
                
                # Cambio 1.3: Mostrar datos de dirección si existen
                if dir_res:
                    st.caption(f"📦 **Datos de Envío:** {dir_res[0]} (DNI: {dir_res[1] or 'No reg.'})")

                with st.form("form_facturacion"):
                    val_nombre = cliente_data['nombre'] or ""
                    val_apellido = cliente_data['apellido'] or ""
                    # Cambio 1.2: El valor del DNI será el del cliente actual (vacío si no tiene)
                    val_dni = cliente_data['dni'] or ""

                    nuevo_nombre = st.text_input("Nombre", value=val_nombre)
                    nuevo_apellido = st.text_input("Apellido", value=val_apellido)
                    nuevo_dni = st.text_input("DNI / RUC", value=val_dni)
                    
                    st.markdown("---")
                    numero_boleta = st.text_input("N° Boleta (EB01...)")
                    sin_boleta = st.checkbox("🚫 Registrar sin boleta")
                    
                    btn_guardar = st.form_submit_button("✅ Guardar y Archivar", type="primary")
            
            with col_tabla:
                st.markdown(f"#### 🛒 Detalle de Items (Venta {seleccion_id})")
                st.dataframe(df_items, hide_index=True, width='stretch')
                st.caption("👆 Copia estas filas y pégalas en tu sistema contable.")

            # --- 5. LÓGICA DE GUARDADO ---
            if btn_guardar:
                if not numero_boleta and not sin_boleta:
                    st.warning("⚠️ Debes ingresar el Número de Boleta o marcar 'Registrar sin boleta' para continuar.")
                else:
                    nombre_formateado = nuevo_nombre.strip().title() if nuevo_nombre else ""
                    apellido_formateado = nuevo_apellido.strip().title() if nuevo_apellido else ""
                    
                    # Si marca sin boleta, asignamos un texto por defecto
                    boleta_limpia = "SIN_BOLETA" if sin_boleta else numero_boleta.strip().upper() 

                    with engine.connect() as conn:
                        trans = conn.begin() 
                        try:
                            # 1. VERIFICAR DUPLICADOS DENTRO DE LA TRANSACCIÓN (Omitir si es sin boleta)
                            existe_boleta = None
                            if not sin_boleta:
                                existe_boleta = conn.execute(
                                    text("SELECT id_venta FROM Ventas WHERE numero_boleta = :b"),
                                    {"b": boleta_limpia}
                                ).fetchone()

                            if existe_boleta:
                                st.error(f"⛔ ¡ERROR! La boleta '{boleta_limpia}' ya está registrada en la Venta #{existe_boleta[0]}.")
                            else:
                                # 2. SI NO EXISTE, PROCEDEMOS A GUARDAR TODO
                                
                                # A. Actualizar Cliente
                                conn.execute(text("""
                                    UPDATE Clientes 
                                    SET nombre = :n, apellido = :a, dni = :d 
                                    WHERE id_cliente = :cid
                                """), {
                                    "n": nombre_formateado, 
                                    "a": apellido_formateado, 
                                    "d": nuevo_dni, 
                                    "cid": int(cliente_data['id_cliente'])
                                })

                                # B. Sincronizar Google
                                if cliente_data['google_id']:
                                    actualizar_en_google(
                                        cliente_data['google_id'], 
                                        nombre_formateado, 
                                        apellido_formateado, 
                                        cliente_data['telefono']
                                    )

                                # C. Actualizar Venta
                                conn.execute(text("""
                                    UPDATE Ventas 
                                    SET facturado = TRUE, 
                                    fecha_facturacion = (NOW() - INTERVAL '5 hours'),
                                        numero_boleta = :bol
                                    WHERE id_venta = :vid
                                """), {
                                    "bol": boleta_limpia, 
                                    "vid": int(seleccion_id)
                                })
                                
                                # D. Confirmar todo
                                trans.commit()
                                st.balloons()
                                if sin_boleta:
                                    st.success("¡Correcto! Venta archivada sin boleta.")
                                else:
                                    st.success(f"¡Correcto! Venta guardada con boleta {boleta_limpia}.")
                                
                                time.sleep(1.5)
                                st.rerun()
                                
                        except Exception as e:
                            trans.rollback()
                            st.error(f"Error al guardar: {e}")

def render_reporte_mensual():
    st.subheader("📊 Reporte Mensual para Declaración")
    
    # Se agrega el filtro para excluir 'SIN_BOLETA'
    query_reporte = text("""
        SELECT 
            TO_CHAR(fecha_facturacion, 'YYYY-MM') AS "Mes",
            COUNT(id_venta) AS "Cant. Boletas",
            SUM(total_venta) AS "Total Ventas (S/)"
        FROM Ventas
        WHERE facturado = TRUE 
          AND numero_boleta != 'SIN_BOLETA'
          AND numero_boleta IS NOT NULL
        GROUP BY 1
        ORDER BY 1 DESC
    """)
    
    with engine.connect() as conn:
        df_reporte = pd.read_sql(query_reporte, conn)
    
    if df_reporte.empty:
        st.warning("No hay datos facturados para generar reportes.")
    else:
        st.dataframe(df_reporte, use_container_width=True, hide_index=True)
        
        # Opción para descargar en Excel/CSV
        csv = df_reporte.to_csv(index=False).encode('utf-8')
        st.download_button(
            label="📥 Descargar Reporte (CSV)",
            data=csv,
            file_name='reporte_mensual_facturacion.csv',
            mime='text/csv',
        )

        # --- DETALLE DEL MES SELECCIONADO ---
        mes_seleccionar = st.selectbox("Ver detalle de un mes específico:", df_reporte["Mes"].unique())
        
        if mes_seleccionar:
            # Cambio 2.1: Ordenar por fecha_facturacion ASC y luego numero_boleta ASC
            query_detalle = text("""
                SELECT v.fecha_facturacion, v.numero_boleta, c.nombre || ' ' || c.apellido as cliente, v.total_venta
                FROM Ventas v
                JOIN Clientes c ON v.id_cliente = c.id_cliente
                WHERE TO_CHAR(v.fecha_facturacion, 'YYYY-MM') = :mes
                  AND v.numero_boleta != 'SIN_BOLETA'
                  AND v.numero_boleta IS NOT NULL
                ORDER BY v.fecha_facturacion ASC, v.numero_boleta ASC
            """)
            with engine.connect() as conn:
                df_detalle = pd.read_sql(query_detalle, conn, params={"mes": mes_seleccionar})
            st.write(f"Detalle de {mes_seleccionar}:")
            st.table(df_detalle)
    render_reporte_compras()


def render_reporte_compras():
    """Compras del mes (facturas_compra.py: correo Gmail, grupo SUNAT y anotadas a mano) y categoría Nuevo RUS.
    Con sustento = factura o boleta a nombre del RUC; sin sustento = lo demás (boleta sin RUC, ticket, sin documento).
    Para la categoría cuentan TODAS las compras del negocio (art. 7 D. Leg. 937), con o sin sustento."""
    import calendar
    from datetime import date as _date
    st.divider()
    st.subheader("🧾 Reporte Mensual de Compras y Categoría Nuevo RUS")
    try:
        with engine.connect() as conn:
            df_c = pd.read_sql(text("""
                SELECT TO_CHAR(fecha_emision, 'YYYY-MM') AS mes,
                       COUNT(*) AS compras,
                       SUM(CASE WHEN sustento THEN total_pen * (CASE WHEN tipo = 'Nota de crédito' THEN -1 ELSE 1 END) ELSE 0 END) AS con_sustento,
                       SUM(CASE WHEN NOT sustento THEN total_pen ELSE 0 END) AS sin_sustento
                FROM facturas_compra
                WHERE estado = 'registrada' AND fecha_emision IS NOT NULL AND total_pen IS NOT NULL
                GROUP BY 1"""), conn)
            df_v = pd.read_sql(text("""
                SELECT TO_CHAR(fecha_facturacion, 'YYYY-MM') AS mes, SUM(total_venta) AS ventas
                FROM ventas WHERE facturado = TRUE AND numero_boleta LIKE 'EB%%' AND COALESCE(anulado, FALSE) = FALSE
                GROUP BY 1"""), conn)
            por_revisar = conn.execute(text("SELECT COUNT(*) FROM facturas_compra WHERE estado = 'revisar'")).scalar()
            por_confirmar = conn.execute(text("SELECT COUNT(*) FROM facturas_compra WHERE estado = 'confirmar'")).scalar()
    except Exception:
        st.info("Todavía no hay compras registradas (Compras → 🧾 Facturas de compra).")
        return

    if por_revisar:
        st.warning(f"⚠️ {por_revisar} compra(s) por revisar no se cuentan aquí (no se pudieron leer bien). "
                   "Corrígelas en Compras → 🧾 Facturas de compra.")
    if por_confirmar:
        st.warning(f"❓ {por_confirmar} gasto(s) esperan que confirmes si son del negocio (grupo SUNAT o Compras → "
                   "🧾 Facturas de compra); hasta entonces no suman.")
    st.caption("Las compras en dólares (AliExpress, etc.) se convierten a soles con el tipo de cambio SUNAT del día de la compra.")
    if df_c.empty:
        st.info("Todavía no hay compras registradas.")
        return

    df = df_c.merge(df_v, on="mes", how="left").fillna({"ventas": 0})
    for col in ("con_sustento", "sin_sustento", "ventas"):
        df[col] = df[col].astype(float)
    df["total_compras"] = df["con_sustento"] + df["sin_sustento"]

    def categoria(ventas, compras):
        mayor = max(ventas, compras)
        if mayor <= 5000:
            return "1 (S/ 20)"
        if mayor <= 8000:
            return "2 (S/ 50)"
        return "⛔ Supera S/ 8,000"

    df["categoria"] = [categoria(v, c) for v, c in zip(df["ventas"], df["total_compras"])]
    df = df.sort_values("mes", ascending=False)

    # mes en curso: avance y proyección a fin de mes
    hoy = _date.today()
    mes_actual = hoy.strftime("%Y-%m")
    fila = df[df["mes"] == mes_actual]
    if not fila.empty:
        f = fila.iloc[0]
        dias_mes = calendar.monthrange(hoy.year, hoy.month)[1]
        proy = f["total_compras"] / hoy.day * dias_mes
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Compras del mes (todas)", f"S/ {f['total_compras']:,.2f}")
        c2.metric("Con sustento", f"S/ {f['con_sustento']:,.2f}")
        c3.metric("Sin sustento", f"S/ {f['sin_sustento']:,.2f}")
        c4.metric("Proyección a fin de mes", f"S/ {proy:,.2f}", help="Ritmo de compras de los días pasados × días del mes.")
        if f["total_compras"] > 8000:
            st.error("⛔ Las compras de este mes ya superan S/ 8,000, el tope de la categoría más alta del Nuevo RUS.")
        elif f["total_compras"] > 5000:
            st.warning("Las compras de este mes ya superan S/ 5,000: este mes corresponde la categoría 2 (S/ 50).")
        elif proy > 5000:
            st.info(f"Al ritmo actual las compras cerrarían el mes en unos S/ {proy:,.0f}: pasarían el tope de la "
                    "categoría 1 (S/ 5,000).")

    vista = df.rename(columns={"mes": "Mes", "compras": "N.º compras", "con_sustento": "Con sustento (S/)",
                               "sin_sustento": "Sin sustento (S/)", "total_compras": "Total compras (S/)",
                               "ventas": "Ventas con boleta (S/)", "categoria": "Categoría que corresponde"})
    st.dataframe(vista[["Mes", "N.º compras", "Con sustento (S/)", "Sin sustento (S/)", "Total compras (S/)",
                        "Ventas con boleta (S/)", "Categoría que corresponde"]], use_container_width=True, hide_index=True)
    st.caption("La categoría sale del mayor entre ventas y compras del mes (categoría 1: hasta S/ 5,000; categoría 2: "
               "hasta S/ 8,000). Para las compras cuentan todas las del negocio, con o sin sustento; no cuentan los "
               "activos fijos.")
    st.download_button("📥 Descargar Reporte de Compras (CSV)", vista.to_csv(index=False).encode("utf-8"),
                       file_name="reporte_mensual_compras.csv", mime="text/csv")

    mes = st.selectbox("Ver compras de un mes:", df["mes"].unique(), key="mes_compras")
    if mes:
        with engine.connect() as conn:
            df_det = pd.read_sql(text("""
                SELECT fecha_emision AS "Fecha", tipo AS "Tipo", serie_numero AS "Número", razon_social AS "Proveedor",
                       CASE WHEN sustento THEN 'Sí' ELSE 'No' END AS "Sustento", moneda AS "Moneda", total AS "Total",
                       tipo_cambio AS "T.C.", total_pen AS "Total S/", igv AS "IGV", descripcion AS "Descripción",
                       motivo AS "Observación"
                FROM facturas_compra
                WHERE estado = 'registrada' AND TO_CHAR(fecha_emision, 'YYYY-MM') = :m
                ORDER BY fecha_emision, id"""), conn, params={"m": mes})
        st.write(f"Compras de {mes}:")
        st.dataframe(df_det, use_container_width=True, hide_index=True)
