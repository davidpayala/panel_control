import streamlit as st
import pandas as pd
import time
import io
from datetime import datetime, date
from sqlalchemy import text
from database import engine
import threading
from utils import sync_woo_background
import ubicaciones_marca as um
import vencimientos as venc
import pedido_proveedor

def _motorizado_por_compra():
    """Lo que se pagó a la moto por traer cada compra, aparte del costo de los productos."""
    st.divider()
    st.markdown("### 🛵 Motorizado por compra")
    st.caption("Escribe lo que cobró la moto por traer cada compra (día + nota). No se suma al costo de los productos; entra como gasto aparte en 🧾 Facturas de compra. "
               "Se listan las compras desde el 23/12/2026: en las anteriores la moto ya va dentro del costo.")
    filas = pedido_proveedor.compras_con_motorizado()
    if not filas:
        st.info("Aún no hay compras registradas.")
        return
    df = pd.DataFrame([dict(f) for f in filas])
    for col in ("productos", "motorizado"):
        df[col] = df[col].astype(float)
    df["total"] = df["productos"] + df["motorizado"].fillna(0)
    with st.form("form_motorizado"):
        editado = st.data_editor(df, hide_index=True, use_container_width=True, key="editor_motorizado",
                                 disabled=["fecha", "nota", "unidades", "productos", "total"],
                                 column_config={
                                     "fecha": st.column_config.DateColumn("Fecha", format="DD/MM/YYYY"),
                                     "nota": "Nota", "unidades": "Unidades",
                                     "productos": st.column_config.NumberColumn("Productos", format="S/ %.2f"),
                                     "motorizado": st.column_config.NumberColumn("🛵 Motorizado", format="S/ %.2f", min_value=0.0, step=0.5),
                                     "total": st.column_config.NumberColumn("Total", format="S/ %.2f")})
        if st.form_submit_button("💾 Guardar motorizado"):
            with engine.begin() as conn:
                for i, fila in editado.iterrows():
                    antes, ahora = df.loc[i, "motorizado"], fila["motorizado"]
                    if (pd.isna(antes) and pd.isna(ahora)) or antes == ahora:
                        continue
                    pedido_proveedor.guardar_motorizado(conn, fila["fecha"], fila["nota"], None if pd.isna(ahora) else float(ahora))
            pedido_proveedor.actualizar_indice_compras()
            st.success("✅ Motorizado guardado. También figura en 🧾 Facturas de compra.")
            time.sleep(1)
            st.rerun()


def _cuenta_zigma():
    """Lo que se le debe a Zigma: compras registradas − pagos."""
    import cuenta_zigma as cz
    st.divider()
    st.markdown("### 📒 Cuenta con Zigma")
    cz.asegurar_tablas()
    with engine.connect() as conn:
        e = cz.estado(conn)
        pagos = pd.read_sql(text("SELECT fecha, monto, concepto, operacion FROM zigma_cuenta WHERE tipo = 'pago' "
                                 "ORDER BY fecha DESC, id DESC LIMIT 30"), conn)
    st.metric("Por pagar a Zigma", f"S/ {float(e['saldo']):,.2f}")
    st.caption("Suma sola cada compra con nota «zigma» desde el 23/12/2026 (sin la moto) y resta los pagos.")
    if e["sin_costo"]:
        st.warning(f"Hay {e['sin_costo']} unidades sin costo anotado: el saldo real es mayor.")
    c1, c2 = st.columns(2)
    filas = [{"Fecha": d["fecha"], "Detalle": f"{n}u {nombre}", "Monto": float(m)} for d in e["pendientes"] for n, nombre, m in d["lineas"]]
    formato = {"Fecha": st.column_config.DateColumn(format="DD/MM/YYYY"), "Monto": st.column_config.NumberColumn(format="S/ %.2f")}
    c1.markdown("**Compras sin pagar**")
    if filas:
        c1.dataframe(pd.DataFrame(filas), hide_index=True, use_container_width=True, column_config=formato)
        if e["a_cuenta"]:
            c1.caption(f"Ya pagado a cuenta: S/ {float(e['a_cuenta']):,.2f}")
    else:
        c1.caption("Todo pagado ✅")
    c2.markdown("**Pagos**")
    pagos["monto"] = pagos["monto"].astype(float)
    c2.dataframe(pagos.rename(columns={"fecha": "Fecha", "monto": "Monto", "concepto": "Concepto", "operacion": "Operación"}),
                 hide_index=True, use_container_width=True, column_config=formato)
    with st.expander("➕ Anotar un pago a Zigma"):
        with st.form("form_pago_zigma", clear_on_submit=True):
            a, b, d = st.columns(3)
            fecha_pago = a.date_input("Fecha", date.today(), format="DD/MM/YYYY")
            monto_pago = b.number_input("Monto (S/)", min_value=0.0, step=1.0, value=max(float(e["saldo"]), 0.0))
            operacion = d.text_input("N° de operación")
            if st.form_submit_button("💾 Anotar pago"):
                try:
                    st.success(cz.pagar(monto_pago, fecha_pago, operacion.strip() or None).replace("*", "**"))
                    time.sleep(2)
                    st.rerun()
                except ValueError as err:
                    st.error(f"No se anotó: {err}")


def render_compras():
    st.subheader("🚢 Gestión de Importaciones y Reposición")

    # Pestañas desacopladas de nombres comerciales específicos
    tab_asistente, tab_pedir, tab_recepcionar, tab_facturas = st.tabs([
        "💡 Asistente de Compras (IA)",
        "✈️ Registrar Compra",
        "📦 Recepcionar Mercadería (Llegó)",
        "🧾 Facturas de compra"
    ])

    with tab_facturas:
        from views.facturas_compra_view import render_facturas_compra
        render_facturas_compra()

    # -------------------------------------------------------------------------
    # A) ASISTENTE INTELIGENTE
    # -------------------------------------------------------------------------
    with tab_asistente:
        # 1. CONTROLES Y FILTROS EN REJILLA
        with st.container(border=True):
            c_filtros, c_acciones = st.columns([3, 1])
            
            with c_filtros:
                st.markdown("**Configuración del Reporte**")
                
                # --- NUEVO BUSCADOR ---
                buscador = st.text_input("🔍 Buscar por SKU o Producto:", placeholder="Escribe para buscar...")
                
                col_f1, col_f2 = st.columns(2)
                col_f3, col_f4 = st.columns(2)
                
                umbral_stock = col_f1.slider("Alerta Stock bajo (<):", 0, 50, 5)
                
                # Obtener Macrocategorías dinámicamente de la BD
                with engine.connect() as conn:
                    try:
                        res_mac = conn.execute(text("SELECT DISTINCT COALESCE(macro_categoria, 'Lentes') FROM Productos")).fetchall()
                        macros_disp = sorted(list({r[0] for r in res_mac if r[0]}))
                    except:
                        macros_disp = ["Lentes", "Pelucas"]
                        
                filtro_macro = col_f2.selectbox("📂 Macrocategoría:", ["Todas"] + macros_disp)
                
                filtro_proveedor = col_f3.radio(
                    "Stock en Proveedor:",
                    ["Todos", "Con Proveedor", "Sin Proveedor"],
                    index=1,
                    horizontal=True
                )
                
                filtro_enlace = col_f4.radio(
                    "Enlace Compra:",
                    ["Todos", "Con Link", "Sin Link"],
                    index=0,
                    horizontal=True
                )

            with c_acciones:
                st.write("")
                st.write("")
                if st.button("🔄 Actualizar Tabla", type="primary", use_container_width=True):
                    st.rerun()

        # 2. DEFINIR AÑOS
        year_actual = datetime.now().year
        y1, y2, y3 = year_actual, year_actual - 1, year_actual - 2

        def get_hist_sql(year):
            return f"COALESCE(h.v{year}, 0)" if year <= 2025 else "0"

        # 3. CONSULTA HÍBRIDA
        with engine.connect() as conn:
            try:
                hist_y3, hist_y2, hist_y1 = get_hist_sql(y3), get_hist_sql(y2), get_hist_sql(y1)

                query_hybrid = text(f"""
                    WITH VentasSQL AS (
                        SELECT
                            d.sku,
                            SUM(CASE WHEN EXTRACT(YEAR FROM v.fecha_venta) = :y3 THEN d.cantidad ELSE 0 END) as sql_y3,
                            SUM(CASE WHEN EXTRACT(YEAR FROM v.fecha_venta) = :y2 THEN d.cantidad ELSE 0 END) as sql_y2,
                            SUM(CASE WHEN EXTRACT(YEAR FROM v.fecha_venta) = :y1 THEN d.cantidad ELSE 0 END) as sql_y1
                        FROM DetalleVenta d
                        JOIN Ventas v ON d.id_venta = v.id_venta
                        GROUP BY d.sku
                    )
                    SELECT
                        p.id_producto, -- 🆕 AGREGADO: Necesario para poder actualizar el producto
                        v.sku,
                        COALESCE(p.macro_categoria, 'Lentes') as macro_categoria,
                        p.marca || ' ' || p.modelo || ' - ' || COALESCE(p.nombre, '') || ' (' || v.medida || ')' as nombre,
                        p.nombre_proveedor, -- 🆕 NUEVO CAMPO AÑADIDO
                        v.stock_interno,
                        v.stock_externo,
                        COALESCE(v.stock_transito, 0) as stock_transito,
                        COALESCE(v.costo_compra, 0) as costo_compra,
                        p.importacion,
                        p.url_compra,
                        ({hist_y3} + COALESCE(live.sql_y3, 0)) as venta_year_3,
                        ({hist_y2} + COALESCE(live.sql_y2, 0)) as venta_year_2,
                        ({hist_y1} + COALESCE(live.sql_y1, 0)) as venta_year_1
                    FROM Variantes v
                    JOIN Productos p ON v.id_producto = p.id_producto
                    LEFT JOIN HistorialAnual h ON v.sku = h.sku
                    LEFT JOIN VentasSQL live ON v.sku = live.sku
                    WHERE (v.stock_interno + COALESCE(v.stock_transito, 0)) <= :umbral
                """)
                
                df_reco = pd.read_sql(query_hybrid, conn, params={"umbral": umbral_stock, "y1": y1, "y2": y2, "y3": y3})
                
                if not df_reco.empty:
                    df_reco['demanda_historica'] = df_reco['venta_year_1'] + df_reco['venta_year_2'] + df_reco['venta_year_3']
                    df_reco['sugerencia_compra'] = df_reco['demanda_historica'] - (df_reco['stock_interno'] + df_reco['stock_transito'])
                    df_reco['sugerencia_compra'] = df_reco['sugerencia_compra'].clip(lower=0)

            except Exception as e:
                st.error(f"⚠️ Error en consulta: {e}")
                df_reco = pd.DataFrame()

        # 4. APLICACIÓN DE FILTROS
        if not df_reco.empty:
            df_reco['sku'] = df_reco['sku'].astype(str).str.strip()
            
            # --- NUEVO FILTRO DE BÚSQUEDA ---
            if buscador:
                termino = buscador.lower()
                df_reco = df_reco[
                    df_reco['sku'].str.lower().str.contains(termino, na=False) |
                    df_reco['nombre'].str.lower().str.contains(termino, na=False)
                ]
            
            # Filtro Macrocategoría
            if filtro_macro != "Todas":
                df_reco = df_reco[df_reco['macro_categoria'] == filtro_macro]
            
            # Filtro Proveedor
            if filtro_proveedor == "Con Proveedor":
                df_reco = df_reco[df_reco['stock_externo'] > 0]
            elif filtro_proveedor == "Sin Proveedor":
                df_reco = df_reco[df_reco['stock_externo'] <= 0]
            
            # Filtro Enlace
            if filtro_enlace == "Con Link":
                df_reco = df_reco[df_reco['url_compra'].notna() & (df_reco['url_compra'] != '')]
            elif filtro_enlace == "Sin Link":
                df_reco = df_reco[df_reco['url_compra'].isna() | (df_reco['url_compra'] == '')]

            patron_medida = r'-\d{4}$'
            es_medida = df_reco['sku'].str.contains(patron_medida, regex=True, na=False)
            es_base = df_reco['sku'].str.endswith('-0000', na=False)
            df_reco = df_reco[~es_medida | es_base]
            
            df_reco = df_reco.sort_values(by='sugerencia_compra', ascending=False)

        # 5. VISUALIZACIÓN Y EDICIÓN
        st.divider()
        col_res_txt, col_res_btn = st.columns([3, 1])
        with col_res_txt:
            st.markdown(f"### 📋 Sugerencias de Compra ({len(df_reco)} items)")
            if filtro_enlace == "Sin Link":
                st.caption("Mostrando productos que **NO** tienen enlace de compra configurado.")

        with col_res_btn:
            if not df_reco.empty:
                buffer = io.BytesIO()
                with pd.ExcelWriter(buffer, engine='openpyxl') as writer:
                    # Quitamos el ID de producto para que no salga en el Excel descargable
                    df_excel = df_reco.drop(columns=['id_producto'], errors='ignore')
                    df_excel.to_excel(writer, index=False, sheet_name='SugerenciaCompra')
                st.download_button("📥 Descargar Excel", data=buffer.getvalue(), file_name=f"Compras_{date.today()}.xlsx", use_container_width=True)

        if not df_reco.empty:
            with st.form("form_sugerencias_compra"):
                # 🛡️ Bloqueamos todas las columnas excepto la del proveedor
                columnas_bloqueadas = [col for col in df_reco.columns if col != 'nombre_proveedor']

                df_editado = st.data_editor(
                    df_reco,
                    column_config={
                        "id_producto": None, # Lo ocultamos de la vista, solo sirve para la base de datos
                        "sku": "SKU",
                        "macro_categoria": "Línea",
                        "nombre": st.column_config.TextColumn("Producto", width="large"),
                        "nombre_proveedor": st.column_config.TextColumn("📝 Nombre Proveedor"), # ✏️ Columna Editable
                        "costo_compra": st.column_config.NumberColumn("Últ. Costo", format="S/ %.2f"),
                        "importacion": None,
                        "url_compra": st.column_config.LinkColumn("Enlace Compra", display_text="Ver Link"),
                        "stock_interno": st.column_config.NumberColumn("En Mano", format="%d"),
                        "stock_transito": st.column_config.NumberColumn("En Camino", format="%d"),
                        "stock_externo": st.column_config.NumberColumn("En Proveedor", format="%d"),
                        "venta_year_3": st.column_config.NumberColumn(str(y3), format="%d"),
                        "venta_year_2": st.column_config.NumberColumn(str(y2), format="%d"),
                        "venta_year_1": st.column_config.NumberColumn(str(y1), format="%d"),
                        "sugerencia_compra": st.column_config.NumberColumn("⚠️ Sugerido", format="%d"),
                        "demanda_historica": st.column_config.ProgressColumn("Demanda Hist.", format="%d", min_value=0, max_value=int(df_reco['demanda_historica'].max()) if not df_reco.empty else 10),
                    },
                    hide_index=True,
                    disabled=columnas_bloqueadas, # Aplicamos el bloqueo para evitar dañar otros datos por accidente
                    use_container_width=True
                )
                
                # Botón para consolidar los cambios en la Base de Datos
                if st.form_submit_button("💾 Guardar Proveedores", type="primary", use_container_width=True):
                    try:
                        with engine.begin() as conn_w:
                            # Comparamos lo que se editó vs lo original para actualizar solo lo necesario
                            for idx, row in df_editado.iterrows():
                                # 🔧 CORRECCIÓN: Usamos .loc para buscar la fila por su ID de índice correcto
                                val_original = df_reco.loc[idx, 'nombre_proveedor']
                                val_nuevo = row['nombre_proveedor']
                                
                                # Solo guardamos si el usuario escribió algo nuevo o lo borró
                                if val_original != val_nuevo:
                                    conn_w.execute(text("""
                                        UPDATE Productos 
                                        SET nombre_proveedor = :prov 
                                        WHERE id_producto = :idp
                                    """), {
                                        "prov": val_nuevo if pd.notna(val_nuevo) else "", 
                                        "idp": int(row['id_producto'])
                                    })
                        st.success("✅ Nombres de proveedores guardados correctamente en el catálogo matriz.")
                        st.rerun()
                    except Exception as e:
                        st.error(f"Error al guardar proveedores: {e}")
        else:
            st.info("No se encontraron productos con los filtros actuales.")
            
    # -------------------------------------------------------------------------
    # B) REGISTRAR PEDIDO (CON HISTÓRICO Y MEMORIA DE COSTOS)
    # -------------------------------------------------------------------------
    with tab_pedir:
        st.info("✈️ Registra aquí tus compras para sumarlas a 'En Camino' y guardar su costo de adquisición.")
        sku_pedido_raw = st.text_input("SKU a Importar / Comprar:", key="sku_pedir")
        sku_pedido = sku_pedido_raw.strip() if sku_pedido_raw else ""
        
        if sku_pedido:
            with engine.connect() as conn:
                res = pd.read_sql(text("SELECT sku, stock_transito, COALESCE(costo_compra, 0) as costo_compra FROM Variantes WHERE sku = :s"), conn, params={"s": sku_pedido})
            
            if not res.empty:
                curr_transito = int(res.iloc[0]['stock_transito'] or 0)
                # Con precio en la lista de Zigma se propone ese: el último costo puede traer la moto repartida (antes del 23/12)
                costo_lista = pedido_proveedor.costo_sugerido(sku_pedido)
                ultimo_costo = costo_lista if costo_lista is not None else float(res.iloc[0]['costo_compra'] or 0.0)
                st.success(f"Producto encontrado. En camino actual: **{curr_transito}**")
                
                with st.form("form_pedido_compra"):
                    c_c1, c_c2 = st.columns(2)
                    cant_pedido = c_c1.number_input("Cantidad Comprada:", min_value=1, step=1)
                    # Autocompletado inteligente con el costo anterior
                    costo_unitario_input = c_c2.number_input("Costo Unitario de Adquisición (S/):", min_value=0.0, step=0.10, value=ultimo_costo, format="%.2f",
                                                                  help="Sin la moto: esa va abajo, en «Motorizado por compra».")
                    
                    c_c3, c_c4 = st.columns(2)
                    nota_pedido = c_c3.text_input("Nota / ID Pedido:", help="Ej: Pedido #81234")
                    fecha_pedido = c_c4.date_input("Fecha de Compra:", value=date.today())
                    vence_pedido = venc.selector(st, "📅 Vencimiento (opcional, mes y año de la caja más antigua):", None, key="vence_pedido",
                                                 ayuda="Si el proveedor ya te dijo la fecha, anótala; si no, se pone al recibir la mercadería.")
                    
                    if st.form_submit_button("✈️ Registrar Compra y Costo", use_container_width=True):
                        with engine.connect() as conn:
                            trans = conn.begin()
                            try:
                                # 1. Actualiza tránsito y sobrescribe el costo referencial rápido en Variantes
                                conn.execute(text("""
                                    UPDATE Variantes 
                                    SET stock_transito = stock_transito + :c, costo_compra = :costo 
                                    WHERE sku=:s
                                """), {"c": cant_pedido, "costo": costo_unitario_input, "s": sku_pedido})
                                
                                # 2. Guarda el costo exacto e inmutable en el historial transaccional
                                conn.execute(text("""
                                    INSERT INTO Movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, costo_unitario, nota, fecha)
                                    VALUES (:s, 'PEDIDO_IMPORT', :c, :ant, :nue, :costo, :nota, :fec)
                                """), {
                                    "s": sku_pedido, 
                                    "c": cant_pedido, 
                                    "ant": curr_transito, 
                                    "nue": curr_transito + cant_pedido, 
                                    "costo": costo_unitario_input, 
                                    "nota": nota_pedido, 
                                    "fec": fecha_pedido
                                })
                                venc.asegurar_tabla_transito(conn)
                                venc.anotar_en_camino(conn, sku_pedido, vence_pedido)
                                
                                trans.commit()
                                st.success("✅ Compra y costos registrados correctamente.")
                                time.sleep(1)
                                st.rerun()
                            except Exception as e:
                                trans.rollback()
                                st.error(f"Error al registrar: {e}")
            else:
                st.warning(f"⚠️ El SKU '{sku_pedido}' no existe.")
        _motorizado_por_compra()
        _cuenta_zigma()

# -------------------------------------------------------------------------
    # C) RECEPCIONAR MERCADERÍA
    # -------------------------------------------------------------------------
    with tab_recepcionar:
        try:
            with engine.begin() as conn:
                um.asegurar_columna(conn)
                venc.asegurar_tabla(conn)
                venc.asegurar_tabla_transito(conn)
        except Exception:
            pass
        with engine.connect() as conn:
            query = text("""
                SELECT
                    v.sku,
                    p.modelo || ' - ' || COALESCE(p.nombre, '') as nombre,
                    v.stock_transito as pendiente,
                    v.stock_interno as stock_actual,
                    v.ubicacion as ubicacion_antigua,
                    (SELECT STRING_AGG(u.nombre || COALESCE(' · ' || um.marca, '') || ' (' || su.cantidad || ' un.)', ' | ') 
                     FROM Stock_Ubicaciones su 
                     JOIN Ubicaciones_Estandar u ON su.id_ubicacion = u.id_ubicacion 
                     LEFT JOIN Ubicacion_Marca um ON um.sku = su.sku AND um.id_ubicacion = su.id_ubicacion
                     WHERE su.sku = v.sku AND su.cantidad > 0) as ubicacion_nueva,
                    p.marca as marcas_producto,
                    (SELECT nota FROM Movimientos m WHERE m.sku = v.sku AND m.tipo_movimiento = 'PEDIDO_IMPORT' ORDER BY m.fecha DESC LIMIT 1) as ultima_nota,
                    (SELECT date(fecha) FROM Movimientos m WHERE m.sku = v.sku AND m.tipo_movimiento = 'PEDIDO_IMPORT' ORDER BY m.fecha DESC LIMIT 1) as ultima_fecha,
                    (SELECT vt.vence FROM Vencimiento_Transito vt WHERE vt.sku = v.sku) as vence_camino
                FROM Variantes v
                JOIN Productos p ON v.id_producto = p.id_producto
                WHERE v.stock_transito > 0
                ORDER BY ultima_fecha ASC, ultima_nota ASC
            """)
            df_transito = pd.read_sql(query, conn)
            
            # Obtener estantes reales de la base de datos para los selectores
            df_ubis = pd.read_sql("SELECT nombre FROM Ubicaciones_Estandar ORDER BY nombre", conn)
            opciones_estantes = ["Sin asignar"] + df_ubis['nombre'].tolist()

        if not df_transito.empty:
            st.markdown("### ⚡ Recepción por Grupo")
            notas_unicas = df_transito["ultima_nota"].unique().tolist()
            
            # --- NUEVO: Agregamos columna para selector de estante grupal ---
            col_sel, col_ubi, col_btn = st.columns([2, 1.5, 1.5])
            
            nota_seleccionada = col_sel.selectbox("Seleccionar Pedido por Nota:", ["---"] + notas_unicas)
            
            if nota_seleccionada != "---":
                ubi_grupo = col_ubi.selectbox("📦 Almacenar todo en:", opciones_estantes, help="Opcional. Si lo dejas 'Sin asignar', sumará al stock general para distribuirlo luego.")
                items_grupo = df_transito[df_transito["ultima_nota"] == nota_seleccionada]
                marcas_grupo = sorted({m for x in items_grupo["marcas_producto"] for m in um.separar_marcas(x)})
                hay_multimarca = any(len(um.separar_marcas(x)) > 1 for x in items_grupo["marcas_producto"])
                marca_grupo = None
                if ubi_grupo != "Sin asignar" and hay_multimarca:
                    marca_grupo = col_sel.selectbox("🏷️ Marca de este pedido (hay lentes de varias marcas):", marcas_grupo,
                                                    help="Una marca por ubicación. Se usa en los lentes que tienen varias marcas; los de una sola marca usan la suya.")
                
                vence_grupo = venc.selector(col_ubi, "📅 Vence (si todo el pedido vence igual):", None, key=f"vence_grupo_{nota_seleccionada}",
                                            ayuda="Opcional. Vacío = se usa la fecha anotada al registrar cada compra (si la hay). "
                                                  "Si cada producto vence distinto, usa la tabla de abajo.")
                # Espacio para alinear el botón
                col_btn.write("")
                if col_btn.button(f"✅ Aceptar todo ({len(items_grupo)} items)", type="primary", use_container_width=True):
                    with engine.connect() as conn:
                        trans = conn.begin()
                        try:
                            for _, row in items_grupo.iterrows():
                                # 0. Vencimiento (antes de sumar: mira si ya había stock donde va)
                                vence_row = vence_grupo or (row['vence_camino'] if pd.notna(row['vence_camino']) else None)
                                id_g = None
                                if ubi_grupo != "Sin asignar":
                                    id_g = conn.execute(text("SELECT id_ubicacion FROM Ubicaciones_Estandar WHERE nombre = :n"), {"n": ubi_grupo}).scalar()
                                if row['pendiente'] > 0:
                                    venc.recibir(conn, row['sku'], id_g, vence_row)
                                venc.cerrar_en_camino(conn, row['sku'])

                                # 1. Sumar al Stock Global Físico
                                conn.execute(text("""
                                    UPDATE Variantes
                                    SET stock_interno = stock_interno + stock_transito, stock_transito = 0
                                    WHERE sku = :s
                                """), {"s": row['sku']})
                                
                                # 2. Asignar al nuevo estante físico (si el usuario eligió uno)
                                if ubi_grupo != "Sin asignar" and row['pendiente'] > 0:
                                    ms = um.separar_marcas(row['marcas_producto'])
                                    um.sumar_en_ubicacion(conn, row['sku'], id_g, int(row['pendiente']),
                                                          marca_grupo if len(ms) > 1 else None)
                                
                                # 3. Historial de Movimientos
                                conn.execute(text("""
                                    INSERT INTO Movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, nota)
                                    VALUES (:s, 'RECEPCION_IMPORT', :c, :ant, :nue, :nota)
                                """), {
                                    "s": row['sku'], "c": row['pendiente'], "ant": row['stock_actual'],
                                    "nue": row['stock_actual'] + row['pendiente'], "nota": f"Ingreso Grupal: {nota_seleccionada}"
                                })
                            venc.aplicar_promos(conn, items_grupo['sku'].tolist(), log=lambda *a: None)
                            trans.commit()
                            st.success(f"✅ Pedido '{nota_seleccionada}' ingresado al inventario.")
                            time.sleep(1.5)
                            st.rerun()
                        except Exception as e:
                            trans.rollback()
                            st.error(f"Error: {e}")

            st.divider()

            st.markdown("### 📋 Detalle de Productos en Camino")
            df_transito["✅ Llegó?"] = False
            df_transito["Cant. Recibida"] = df_transito["pendiente"]
            df_transito["estante_destino"] = "Sin asignar"
            df_transito["marca_destino"] = [ms[0] if len(ms) == 1 else "" for ms in df_transito["marcas_producto"].map(um.separar_marcas)]
            df_transito["ubicacion_nueva"] = df_transito["ubicacion_nueva"].fillna("-")
            df_transito["vence"] = df_transito["vence_camino"].map(venc.mes_anio)
            
            df_editor = df_transito[[
                "✅ Llegó?", "sku", "ultima_fecha", "ultima_nota", "nombre", "Cant. Recibida", "pendiente", "stock_actual", "ubicacion_nueva", "estante_destino", "marca_destino", "vence"
            ]]

            cambios = st.data_editor(
                df_editor,
                column_config={
                    "✅ Llegó?": st.column_config.CheckboxColumn("Recibir"),
                    "sku": st.column_config.TextColumn("SKU", disabled=True),
                    "ultima_fecha": st.column_config.DateColumn("Fecha Pedido", disabled=True, format="DD/MM"),
                    "ultima_nota": st.column_config.TextColumn("Nota", disabled=True),
                    "nombre": st.column_config.TextColumn("Producto", disabled=True, width="medium"),
                    "Cant. Recibida": st.column_config.NumberColumn("Recibido", min_value=0, width="small"),
                    "pendiente": st.column_config.NumberColumn("Esperado", disabled=True, width="small"),
                    "stock_actual": st.column_config.NumberColumn("Stock Hoy", disabled=True, width="small"),
                    "ubicacion_nueva": st.column_config.TextColumn("Ubicación 🗄️", disabled=True, width="medium"),
                    "estante_destino": st.column_config.SelectboxColumn("Almacenar en 📥", options=opciones_estantes, width="medium"),
                    "marca_destino": st.column_config.SelectboxColumn("Marca 🏷️", options=sorted({m for x in df_transito["marcas_producto"] for m in um.separar_marcas(x)}),
                                                                      width="small", help="Una marca por ubicación. Elige la marca si el lente tiene varias."),
                    "vence": st.column_config.TextColumn("Vence 📅 (MM/AAAA)", width="small", validate=r"^\s*(0?[1-9]|1[0-2])\s*[/\-.]\s*(\d{2}|\d{4})\s*$",
                                                         help="Mes y año de la caja más antigua que llegó, ej. 03/2027. Si el estante ya tiene este SKU, se queda la más antigua de las dos.")
                },
                hide_index=True,
                use_container_width=True,
                key="editor_recepcion"
            )

            filas_ok = cambios[cambios["✅ Llegó?"] == True]
            marcas_por_sku = dict(zip(df_transito["sku"], df_transito["marcas_producto"].map(um.separar_marcas)))
            sin_marca = [r['sku'] for _, r in filas_ok.iterrows()
                         if r['estante_destino'] != "Sin asignar" and len(marcas_por_sku.get(r['sku'], [])) > 1
                         and r['marca_destino'] not in marcas_por_sku.get(r['sku'], [])]
            if sin_marca:
                st.warning("🏷️ Elige la marca (columna Marca) de: " + ", ".join(sin_marca) + " — tienen varias marcas posibles.")
            mal_vence = []
            for _, r in filas_ok.iterrows():
                try:
                    venc.leer_mes_anio(r['vence'])
                except ValueError:
                    mal_vence.append(r['sku'])
            if mal_vence:
                st.warning("📅 Escribe el vencimiento como MM/AAAA (ej. 03/2027) en: " + ", ".join(mal_vence))
                sin_marca = sin_marca + mal_vence
            if not filas_ok.empty:
                if st.button(f"📥 Procesar {len(filas_ok)} items marcados", type="primary", disabled=bool(sin_marca)):
                    with engine.connect() as conn:
                        trans = conn.begin()
                        try:
                            for _, row in filas_ok.iterrows():
                                n_stk = row['stock_actual'] + row['Cant. Recibida']
                                
                                if row['Cant. Recibida'] == 0:
                                    n_trans = 0
                                    nota_mov = f"Cancelado/No llegó - Ref: {row['ultima_nota']}"
                                else:
                                    n_trans = max(0, row['pendiente'] - row['Cant. Recibida'])
                                    nota_mov = f"Manual - Ref: {row['ultima_nota']}"
                                
                                # 0. Vencimiento (antes de sumar: mira si ya había stock donde va)
                                id_d = None
                                if row['estante_destino'] != "Sin asignar":
                                    id_d = conn.execute(text("SELECT id_ubicacion FROM Ubicaciones_Estandar WHERE nombre = :n"), {"n": row['estante_destino']}).scalar()
                                if row['Cant. Recibida'] > 0:
                                    venc.recibir(conn, row['sku'], id_d, venc.leer_mes_anio(row['vence']))
                                if n_trans == 0:
                                    venc.cerrar_en_camino(conn, row['sku'])

                                # 1. Actualizar el stock global
                                conn.execute(text("UPDATE Variantes SET stock_interno=:nm, stock_transito=:nt WHERE sku=:s"),
                                             {"nm": n_stk, "nt": n_trans, "s": row['sku']})
                                
                                # 2. Insertar en el nuevo estante si se eligió
                                if row['estante_destino'] != "Sin asignar" and row['Cant. Recibida'] > 0:
                                    um.sumar_en_ubicacion(conn, row['sku'], id_d, int(row['Cant. Recibida']), row['marca_destino'] or None)
                                
                                # 3. Historial
                                conn.execute(text("INSERT INTO Movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, nota) VALUES (:s,'RECEPCION_IMPORT',:c,:ant,:nue,:n)"),
                                             {"s": row['sku'], "c": int(row['Cant. Recibida']), "ant": row['stock_actual'], "nue": n_stk, "n": nota_mov})
                            
                            venc.aplicar_promos(conn, filas_ok['sku'].tolist(), log=lambda *a: None)
                            trans.commit()

                            skus_a_sincronizar = []
                            try:
                                skus_a_sincronizar = [row['sku'] for idx, row in filas_ok.iterrows() if row['Cant. Recibida'] > 0]
                                if skus_a_sincronizar:
                                    threading.Thread(target=sync_woo_background, args=(skus_a_sincronizar,)).start()
                            except Exception as e:
                                print(f"Error al sincronizar: {e}")

                            st.success("✅ Items actualizados e ingresados a sus ubicaciones.")
                            time.sleep(1.2)
                            st.rerun()
                        except Exception as e:
                            trans.rollback()
                            st.error(f"Error: {e}")
        else:
            st.info("🎉 No hay mercadería pendiente de llegada.")