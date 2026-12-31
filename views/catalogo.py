import json
import os
import sys
import streamlit as st
import pandas as pd
import time
from sqlalchemy import text
from database import engine
import utils

@st.cache_data(ttl=300)
def _marcas_conocidas():
    """Marcas ya usadas en el panel (una por una, aunque un producto tenga varias separadas por coma)."""
    with engine.connect() as conn:
        filas = conn.execute(text("SELECT marca, COUNT(*) FROM Productos WHERE COALESCE(TRIM(marca), '') <> '' GROUP BY marca")).fetchall()
    from collections import Counter
    usos = Counter()
    for m, n in filas:
        for x in str(m).split(","):
            if x.strip():
                usos[x.strip()] += n
    vistas = {}                                      # misma marca con otra escritura: gana la más usada
    for x, _ in usos.most_common():
        vistas.setdefault(x.lower(), x)
    return sorted(vistas.values(), key=str.lower)


def selector_marcas(contenedor, actual, key, etiqueta="Marca(s):"):
    """Lista para elegir una o VARIAS marcas (o escribir una nueva). Devuelve el texto "Marca1, Marca2"
    como se guarda en Productos.marca (la web lo entiende: sync_lentes_web crea las marcas que falten)."""
    conocidas = _marcas_conocidas()
    por_minus = {m.lower(): m for m in conocidas}
    actuales = []
    for x in str(actual or "").split(","):
        x = x.strip()
        if x:
            actuales.append(por_minus.get(x.lower(), x))
    opciones = sorted(set(conocidas) | set(actuales), key=str.lower)
    elegidas = contenedor.multiselect(
        etiqueta, opciones, default=actuales, key=key, accept_new_options=True,
        placeholder="Elige una o varias, o escribe una nueva",
        help="Un lente puede venir de varias marcas (ej. Meetone y FreshLady). Si escribes una marca nueva, "
             "se crea sola en la web en la siguiente sincronización.")
    final = []
    for m in elegidas:
        m = por_minus.get(m.strip().lower(), m.strip())        # "freshlady" → "FreshLady" si ya existe
        if m and m.lower() not in {f.lower() for f in final}:
            final.append(m)
    return ", ".join(final)


def render_catalogo():
    st.subheader("🔧 Administración de Productos y Variantes")

    # --- 1. BARRA LATERAL: BUSCADOR RÁPIDO ---
    with st.expander("🔎 Verificador Rápido de SKU / Nombre", expanded=False):
        check_str = st.text_input("Escribe para buscar coincidencias:", placeholder="Ej: NL01")
        if check_str:
            with engine.connect() as conn:
                q_check = text("""
                    SELECT v.sku, p.macro_categoria as "Línea", p.categoria as "Subcategoría", p.modelo, p.nombre as color, v.medida 
                    FROM Variantes v 
                    JOIN Productos p ON v.id_producto = p.id_producto
                    WHERE v.sku ILIKE :s OR p.nombre ILIKE :s OR p.modelo ILIKE :s
                    LIMIT 10
                """)
                df_check = pd.read_sql(q_check, conn, params={"s": f"%{check_str}%"})
            if not df_check.empty:
                st.dataframe(df_check, hide_index=True)
            else:
                st.caption("✅ No se encontraron coincidencias.")

    st.divider()

    # --- CARGAR JERARQUÍA DESDE LA BASE DE DATOS MAESTRA ---
    with engine.connect() as conn:
        try:
            df_cat = pd.read_sql("SELECT DISTINCT macro_categoria, subcategoria FROM Subcategorias_Sistema", conn)
            if not df_cat.empty:
                mapa_cat = df_cat.groupby('macro_categoria')['subcategoria'].apply(list).to_dict()
            else:
                mapa_cat = {"Lentes": ["General"], "Pelucas": ["General"]}
        except Exception:
            mapa_cat = {"Lentes": ["Estilo Natural", "Estilo Fantasía", "Accesorios"], "Pelucas": ["Peluca Natural", "Peluca Fantasía", "Accesorios Pelucas"]}
            
    macros_disponibles = list(mapa_cat.keys())

    # TABS PARA ORGANIZAR MEJOR
    tab_gestion, tab_marketing, tab_seo, tab_raw = st.tabs(["🛠️ Gestión de Inventario", "📢 Marketing & Feed Meta", "🌐 SEO Web", "🖼️ Fotos RAW"])

    with tab_seo:
        render_seo_web()

    with tab_raw:
        from views.fotos_raw import render_fotos_raw
        render_fotos_raw()

    # ==============================================================================
    # TAB 1: GESTIÓN DE INVENTARIO
    # ==============================================================================
    with tab_gestion:
        modo_catalogo = st.radio(
            "Acción:", 
            ["🌱 Crear Nuevo", "✏️ Editar / Renombrar", "🌳 Árbol de Jerarquía (Padre e Hijos)"], 
            horizontal=True
        )

        COLORES_OFICIALES = ["", "Amarillo", "Azul", "Blanco", "Chocolate", "Dorado", "Gris", "Marrón", "Miel", "Morado", "Multicolor", "Naranja", "Negro", "Rojo", "Rosado", "Turquesa", "Verde"]

        # ------------------------------------------------------------------------------
        # MODO 1: CREAR NUEVO
        # ------------------------------------------------------------------------------
        if modo_catalogo == "🌱 Crear Nuevo":
            tipo_creacion = st.selectbox("Tipo de Creación:", [
                "Medida Nueva (Hijo) para Producto Existente", 
                "Producto Nuevo (Marca/Color Nuevo)",
                "🐑 Duplicar Producto Existente (Clonar Padre e Hijos)"
            ])
            
            # --- OPCIÓN A: AGREGAR MEDIDA A PRODUCTO EXISTENTE ---
            if "Medida Nueva" in tipo_creacion:
                with engine.connect() as conn:
                    df_prods = pd.read_sql(text("SELECT id_producto, macro_categoria, categoria, marca, modelo, nombre FROM Productos ORDER BY macro_categoria, marca, modelo, nombre"), conn)
                
                if not df_prods.empty:
                    opciones_prod = df_prods.apply(lambda x: f"[{x['macro_categoria']}] {x['marca']} {x['modelo']} - {x['nombre']} (ID: {x['id_producto']})", axis=1).to_dict()
                    idx_prod = st.selectbox("Selecciona el Producto Padre:", options=list(opciones_prod.keys()), format_func=lambda x: opciones_prod[x])
                    id_producto_real = df_prods.iloc[idx_prod]['id_producto']
                    
                    with st.form("form_add_variante"):
                        st.caption(f"Agregando variante a: **{df_prods.iloc[idx_prod]['nombre']}**")
                        c1, c2 = st.columns(2)
                        sku_new = c1.text_input("Nuevo SKU (Único):").strip()
                        medida_new = c2.text_input("Medida / Graduación / Talla:", value="0.00")

                        c3, c4 = st.columns(2)
                        stock_ini = c3.number_input("Stock Inicial:", min_value=0)
                        precio_new = c4.number_input("Precio Venta:", min_value=0.0)
                        ubi_new = ""  # la ubicación se asigna en Productos → 📍 Distribuir Ubicaciones

                        if st.form_submit_button("Guardar Variante"):
                            if not sku_new or not sku_new.strip():
                                st.error("⚠️ El campo 'Nuevo SKU' es obligatorio.")
                            else:
                                try:
                                    with engine.connect() as conn:
                                        conn.execute(text("""
                                            INSERT INTO Variantes (sku, id_producto, nombre_variante, medida, stock_interno, precio, ubicacion)
                                            VALUES (:sku, :idp, '', :med, :si, :pre, :ubi)
                                        """), {
                                            "sku": sku_new.strip(), "idp": int(id_producto_real), 
                                            "med": utils.medida_para_guardar(medida_new, df_prods.iloc[idx_prod]['macro_categoria']), "si": stock_ini, "pre": precio_new, "ubi": ubi_new
                                        })
                                        conn.commit()
                                    st.success(f"SKU {sku_new} creado exitosamente.")
                                except Exception as e:
                                    st.error(f"Error al guardar: {e}")

            # --- OPCIÓN B: DUPLICAR PRODUCTO EXISTENTE ---
            elif "Duplicar Producto" in tipo_creacion:
                with engine.connect() as conn:
                    df_prods = pd.read_sql(text("SELECT id_producto, macro_categoria, categoria, marca, modelo, nombre, color_principal, diametro, url_imagen, url_compra, url_tienda FROM Productos ORDER BY macro_categoria, marca, modelo, nombre"), conn)
                
                if not df_prods.empty:
                    st.markdown("### 1. Elige el producto plantilla a clonar")
                    opciones_prod = df_prods.apply(lambda x: f"[{x['macro_categoria']}] {x['marca']} {x['modelo']} - {x['nombre']} (ID: {x['id_producto']})", axis=1).to_dict()
                    idx_prod = st.selectbox("Selecciona el Producto Fuente:", options=list(opciones_prod.keys()), format_func=lambda x: opciones_prod[x])
                    src_prod = df_prods.iloc[idx_prod]
                    id_src = int(src_prod['id_producto'])
                    
                    with engine.connect() as conn:
                        df_vars_src = pd.read_sql(text("SELECT sku, medida, precio, precio_rebajado, ubicacion FROM Variantes WHERE id_producto = :id ORDER BY sku ASC"), conn, params={"id": id_src})
                    
                    st.info(f"💡 El producto original tiene **{len(df_vars_src)} variante(s)** registradas. Se clonarán automáticamente con sus precios y medidas.")
                    
                    col_mac_out, col_cat_out = st.columns(2)
                    idx_mac = macros_disponibles.index(src_prod['macro_categoria']) if src_prod['macro_categoria'] in macros_disponibles else 0
                    n_macro = col_mac_out.selectbox("Línea de Negocio (Macro):", macros_disponibles, index=idx_mac)
                    
                    opts_sub = mapa_cat.get(n_macro, ["General"])
                    idx_cat = opts_sub.index(src_prod['categoria']) if src_prod['categoria'] in opts_sub else 0
                    n_cat = col_cat_out.selectbox("Subcategoría:", opts_sub, index=idx_cat)

                    with st.form("form_duplicar_prod"):
                        st.markdown("### 2. Modifica los datos que diferencian al nuevo hermano")
                        col_col, c1, c2 = st.columns(3)
                        idx_col = COLORES_OFICIALES.index(src_prod['color_principal']) if src_prod['color_principal'] in COLORES_OFICIALES else 0
                        n_color = col_col.selectbox("Color Filtro (Base):", COLORES_OFICIALES, index=idx_col)
                        n_marca = selector_marcas(c1, src_prod['marca'], "marcas_dup")
                        n_modelo = c2.text_input("Modelo:", value=src_prod['modelo'])
                        
                        n_nombre = st.text_input("Nuevo Nombre/Tono (¡Es lo principal a cambiar!):", value=f"{src_prod['nombre']} (Copia)")

                        c_dia, c_url1 = st.columns(2)
                        val_dia = float(src_prod['diametro']) if src_prod['diametro'] else 0.0
                        n_diametro = c_dia.number_input("Diámetro / Largo (mm/cm):", value=val_dia, step=0.1, format="%.1f")
                        n_url_img = c_url1.text_input("URL Imagen del Nuevo Producto:", value=src_prod['url_imagen'] or "")
                        
                        c_ub1, c_ub2 = st.columns(2)
                        n_url_buy = c_ub1.text_input("URL Compra (Proveedor):", value=src_prod['url_compra'] or "")
                        n_url_tienda = c_ub2.text_input("URL WP (Tienda Web):", value=src_prod.get('url_tienda') or "", help="Enlace final en tu WordPress")

                        st.markdown("### 3. Asigna Nuevos SKUs a las Variantes Clonadas")
                        
                        new_vars_data = []
                        for i, row_v in df_vars_src.iterrows():
                            st.markdown(f"**🏷️ Variante #{i+1} (Medida original: `{row_v['medida']}` | SKU original: `{row_v['sku']}`)**")
                            cv1, cv2, cv3 = st.columns(3)
                            v_sku = cv1.text_input(f"Nuevo SKU #{i+1}:", value=f"{row_v['sku']}-CLON", key=f"dup_sku_{i}")
                            v_med = cv2.text_input(f"Medida #{i+1}:", value=str(row_v['medida'] or "0.00"), key=f"dup_med_{i}")
                            v_pre = cv3.number_input(f"Precio #{i+1}:", value=float(row_v['precio'] or 0.0), key=f"dup_pre_{i}")
                            v_ubi = ""
                            
                            new_vars_data.append({
                                "sku": v_sku, "medida": v_med, "precio": v_pre, 
                                "precio_rebajado": row_v['precio_rebajado'], "ubicacion": v_ubi
                            })
                            st.divider()

                        if st.form_submit_button("🚀 Crear Producto Duplicado Completo", type="primary"):
                            if not n_marca.strip() or not n_nombre.strip():
                                st.error("⚠️ Marca y Nombre son obligatorios.")
                            else:
                                skus_list = [item['sku'].strip() for item in new_vars_data if item['sku'].strip()]
                                if len(skus_list) != len(set(skus_list)):
                                    st.error("⚠️ Los nuevos SKUs que escribiste están repetidos entre sí. Cada variante necesita uno único.")
                                else:
                                    try:
                                        with engine.connect() as conn:
                                            trans = conn.begin()
                                            res_p = conn.execute(text("""
                                                INSERT INTO Productos (marca, modelo, nombre, macro_categoria, categoria, color_principal, diametro, url_imagen, url_compra, url_tienda) 
                                                VALUES (:m, :mod, :nom, :macro, :cat, :col, :dia, :uimg, :ubuy, :utienda) RETURNING id_producto
                                            """), {
                                                "m": n_marca.strip(), "mod": n_modelo.strip(), "nom": n_nombre.strip(), 
                                                "macro": n_macro, "cat": n_cat, "col": n_color, "dia": str(n_diametro), 
                                                "uimg": n_url_img.strip() if n_url_img.strip() else None, 
                                                "ubuy": n_url_buy.strip() if n_url_buy.strip() else None,
                                                "utienda": n_url_tienda.strip() if n_url_tienda.strip() else None
                                            })
                                            new_id = res_p.fetchone()[0]

                                            for v_item in new_vars_data:
                                                conn.execute(text("""
                                                    INSERT INTO Variantes (sku, id_producto, nombre_variante, medida, stock_interno, precio, precio_rebajado, ubicacion)
                                                    VALUES (:sku, :idp, '', :med, 0, :pr, :prr, :ub)
                                                """), {
                                                    "sku": v_item['sku'].strip(), "idp": new_id, 
                                                    "med": utils.medida_para_guardar(v_item['medida'], n_macro), "pr": v_item['precio'], 
                                                    "prr": v_item['precio_rebajado'], "ub": v_item['ubicacion']
                                                })
                                            trans.commit()
                                        st.success(f"✅ ¡Producto '{n_nombre}' y sus variante(s) clonados con éxito!")
                                        time.sleep(1.5)
                                        st.rerun()
                                    except Exception as e:
                                        st.error(f"Error SQL al duplicar: {e}")

            # --- OPCIÓN C: CREAR PRODUCTO TOTALMENTE NUEVO DESDE CERO ---
            else:
                st.markdown("**1. Definir Jerarquía Dinámica (Línea de Negocio)**")
                col_mac, col_cat = st.columns(2)
                macro_sel = col_mac.selectbox("Línea de Negocio (Macro):", macros_disponibles)
                
                opciones_sub = mapa_cat.get(macro_sel, ["General"])
                cat_sel = col_cat.selectbox("Subcategoría:", opciones_sub)

                with st.form("form_new_full"):
                    st.markdown("**2. Datos del Producto**")
                    col_col, c1, c2 = st.columns(3)
                    color_prin = col_col.selectbox("Color Filtro (Base):", COLORES_OFICIALES)
                    marca = selector_marcas(c1, "", "marcas_nuevo")
                    modelo = c2.text_input("Modelo:", placeholder="Ej: Sharingan, Bob")
                    
                    nombre_prod = st.text_input("Nombre Tono/Estilo:", placeholder="Ej: Gris Intenso")

                    c_dia, c_url1 = st.columns(2)
                    diametro = c_dia.number_input("Diámetro / Largo (mm/cm):", min_value=0.0, step=0.1, format="%.1f")
                    url_img = c_url1.text_input("URL Imagen (Foto):")
                    
                    c_ub1, c_ub2 = st.columns(2)
                    url_buy = c_ub1.text_input("URL Compra (Importación):")
                    url_tienda = c_ub2.text_input("URL WP (Tienda Web):", help="Enlace final en tu WordPress (dejar vacío para auto-generar por SKU)")

                    st.markdown("**3. Crear Primera Variante (Ej: Plano / Estándar)**")
                    c4, c5, c6 = st.columns(3)
                    sku_1 = c4.text_input("SKU Variante:")
                    medida_1 = c5.text_input("Medida / Talla:", value="0.00")
                    prec_1 = c6.number_input("Precio Venta normal", 0.0)
                    ubi_1 = ""  # la ubicación se asigna en Productos → 📍 Distribuir Ubicaciones

                    if st.form_submit_button("Crear Producto Completo"):
                        if not marca.strip() or not nombre_prod.strip() or not sku_1.strip():
                            st.error("⚠️ Marca, Nombre y SKU son obligatorios.")
                        else:
                            try:
                                with engine.connect() as conn:
                                    trans = conn.begin()
                                    res_p = conn.execute(text("""
                                        INSERT INTO Productos (marca, modelo, nombre, macro_categoria, categoria, color_principal, diametro, url_imagen, url_compra, url_tienda) 
                                        VALUES (:m, :mod, :nom, :macro, :cat, :col, :dia, :uimg, :ubuy, :utienda) RETURNING id_producto
                                    """), {
                                        "m": marca.strip(), "mod": modelo.strip(), "nom": nombre_prod.strip(), 
                                        "macro": macro_sel, "cat": cat_sel, "col": color_prin, "dia": str(diametro), 
                                        "uimg": url_img, "ubuy": url_buy, "utienda": url_tienda.strip() if url_tienda.strip() else None
                                    })
                                    new_id = res_p.fetchone()[0]

                                    conn.execute(text("""
                                        INSERT INTO Variantes (sku, id_producto, nombre_variante, medida, stock_interno, precio, ubicacion)
                                        VALUES (:sku, :idp, '', :med, 0, :pr, :ub)
                                    """), {"sku": sku_1.strip(), "idp": new_id, "med": utils.medida_para_guardar(medida_1, macro_sel), "pr": prec_1, "ub": ubi_1})
                                    trans.commit()
                                st.success(f"Producto '{nombre_prod}' creado con éxito bajo el SKU '{sku_1}'.")
                            except Exception as e: st.error(f"Error: {e}")

        # ------------------------------------------------------------------------------
        # MODO 2: EDITAR / RENOMBRAR / RECLASIFICAR
        # ------------------------------------------------------------------------------
        elif modo_catalogo == "✏️ Editar / Renombrar":
            st.markdown("#### ✏️ Modificar Producto y Reclasificar")
            sku_edit = st.text_input("Ingresa SKU exacto para editar:", placeholder="Ej: NL152D-0000")
            
            if sku_edit:
                with engine.connect() as conn:
                    q_edit = text("""
                        SELECT 
                            v.sku, v.id_producto, v.medida, v.precio, v.precio_rebajado, 
                            v.stock_interno, v.stock_externo, v.stock_transito, v.ubicacion,
                            v.url_imagen as url_imagen_variante,
                            p.marca, p.modelo, p.nombre as nombre_prod, 
                            CASE 
                                WHEN p.macro_categoria ILIKE 'peluca%' OR v.sku ILIKE 'WB-%' OR v.sku ILIKE 'WIG-%' THEN 'Pelucas'
                                ELSE 'Lentes'
                            END AS macro_categoria, 
                            p.categoria, p.diametro, p.color_principal, p.url_compra, p.url_tienda,
                            p.url_imagen as url_imagen_padre, p.detalles_tecnicos, p.nombre_proveedor
                        FROM Variantes v 
                        JOIN Productos p ON v.id_producto = p.id_producto 
                        WHERE v.sku = :sku
                    """)
                    df_data = pd.read_sql(q_edit, conn, params={"sku": sku_edit})
                
                if not df_data.empty:
                    curr = df_data.iloc[0]
                    
                    foto_v = str(curr['url_imagen_variante']).strip() if pd.notna(curr['url_imagen_variante']) else ""
                    foto_p = str(curr['url_imagen_padre']).strip() if pd.notna(curr['url_imagen_padre']) else ""
                    foto_mostrar = foto_v if foto_v and foto_v != 'nan' else (foto_p if foto_p and foto_p != 'nan' else "")

                    col_img, col_form = st.columns([1, 3])
                    with col_img:
                        if foto_mostrar: 
                            # 👇 AQUÍ ESTÁ LA PRIMERA CORRECCIÓN (use_container_width=True)
                            st.image(foto_mostrar, caption=f"Foto {'Variante' if foto_v and foto_v!='nan' else 'Portada'}", use_container_width=True)
                        else: 
                            st.info("Sin foto")

                    with col_form:
                        st.markdown("📦 **Jerarquía y Datos Generales**")
                        c_mac, c_cat = st.columns(2)
                        macro_act = curr['macro_categoria'] if curr['macro_categoria'] in macros_disponibles else macros_disponibles[0]
                        new_macro = c_mac.selectbox("Línea (Macro):", macros_disponibles, index=macros_disponibles.index(macro_act))

                        opts_sub = mapa_cat.get(new_macro, ["General"])
                        cat_act = curr['categoria'] if curr['categoria'] in opts_sub else opts_sub[0]
                        new_cat = c_cat.selectbox("Subcategoría:", opts_sub, index=opts_sub.index(cat_act))

                        with st.form("form_edit_sku"):
                            c_p1, c_p2, c_p3 = st.columns(3)
                            new_marca = selector_marcas(c_p1, curr['marca'], f"marcas_edit_{curr['sku']}")
                            new_modelo = c_p2.text_input("Modelo:", value=curr['modelo'])
                            new_nombre_prod = c_p3.text_input("Nombre (Color):", value=curr['nombre_prod'])
                            
                            c_p4, c_p5 = st.columns(2)
                            idx_col = COLORES_OFICIALES.index(curr['color_principal']) if curr['color_principal'] in COLORES_OFICIALES else 0
                            new_color_prin = c_p4.selectbox("Color Filtro:", COLORES_OFICIALES, index=idx_col)
                            
                            try:
                                val_dia = float(curr['diametro']) if curr['diametro'] else 0.0
                            except ValueError:
                                val_dia = 0.0
                            
                            new_diametro = c_p5.number_input("Diámetro/Largo:", value=val_dia, step=0.1, format="%.1f")

                            # Contorno: solo lentes (no accesorios). Se guarda en detalles_tecnicos y va a la web
                            det_act = curr['detalles_tecnicos'] if isinstance(curr['detalles_tecnicos'], dict) else {}
                            cont_act = det_act.get('contorno') or ""
                            new_contorno = None
                            if new_macro == 'Lentes' and new_cat != 'Accesorios':
                                opts_cont = ["Con Contorno", "Sin Contorno", "Por confirmar"]
                                new_contorno = st.radio("Contorno:", opts_cont, horizontal=True,
                                                        index=opts_cont.index(cont_act) if cont_act in opts_cont else 2,
                                                        help="Anillo oscuro alrededor del iris. Se copia al filtro «Contorno» de kmlentes.pe")
                            # Visión: los dos últimos ponen la advertencia en las fotos KM (generar_imagenes.aviso_vision)
                            vis_act = det_act.get('vision') or "Normal"
                            new_vision = None
                            if new_macro == 'Lentes' and new_cat != 'Accesorios':
                                opts_vis = ["Normal", "Visión parcial", "Sin visión"]
                                new_vision = st.radio("Visión:", opts_vis, horizontal=True,
                                                      index=opts_vis.index(vis_act) if vis_act in opts_vis else 0,
                                                      help="Si se puede ver con el lente puesto. «Visión parcial» y «Sin visión» "
                                                           "agregan una advertencia a las fotos que subas desde aquí")
                            
                            c_ub1, c_ub2 = st.columns(2)
                            new_url_buy = c_ub1.text_input("URL Compra (Proveedor):", value=curr['url_compra'] or "")
                            new_url_tienda = c_ub2.text_input("URL WP (Tienda Web):", value=curr.get('url_tienda') or "")
                            new_nombre_prov = st.text_input("📝 Nombre Proveedor:", value=curr['nombre_proveedor'] or "",
                                                            help="Cómo lo llama el proveedor (el mismo campo de Compras). Solo panel: no va a la web")

                            st.divider()
                            st.markdown(f"🏷️ **Datos de Variante ({curr['sku']})**")
                            col_a, col_b = st.columns(2)
                            new_sku_val = col_a.text_input("SKU:", value=curr['sku'])
                            new_medida = col_b.text_input("Medida/Talla:", value=curr['medida'] or "0.00")
                            
                            col_e, col_f = st.columns(2)
                            new_precio = col_e.number_input("Precio Normal:", value=float(curr['precio']))
                            val_reb_str = str(curr['precio_rebajado']) if (curr['precio_rebajado'] and float(curr['precio_rebajado']) > 0) else ""
                            new_precio_reb_txt = col_f.text_input("Precio Rebajado:", value=val_reb_str)

                            st.divider()
                            st.markdown("📸 **Control Granular de Fotografías**")
                            new_url_img_p = st.text_input("URL Foto Portada (Padre):", value=foto_p if foto_p!='nan' else "", help="Foto representativa de la familia")
                            new_url_img_v = st.text_input("URL Foto de esta Variante (Hijo):", value=foto_v if foto_v!='nan' else "", help="Foto específica de este SKU/Color")

                            if st.form_submit_button("💾 Guardar Cambios"):
                                final_rebajado = None
                                if new_precio_reb_txt.strip(): 
                                    try: final_rebajado = float(new_precio_reb_txt)
                                    except: pass

                                # =====================================================================
                                # 💡 AUTO-PARCHE DE BASE DE DATOS (ACTUALIZACIÓN EN CASCADA)
                                # =====================================================================
                                try:
                                    with engine.begin() as conn_patch:
                                        conn_patch.execute(text("ALTER TABLE Stock_Ubicaciones DROP CONSTRAINT IF EXISTS stock_ubicaciones_sku_fkey;"))
                                        conn_patch.execute(text("ALTER TABLE Stock_Ubicaciones ADD CONSTRAINT stock_ubicaciones_sku_fkey FOREIGN KEY (sku) REFERENCES Variantes(sku) ON UPDATE CASCADE ON DELETE CASCADE;"))
                                        
                                        conn_patch.execute(text("ALTER TABLE Movimientos DROP CONSTRAINT IF EXISTS movimientos_sku_fkey;"))
                                        conn_patch.execute(text("ALTER TABLE Movimientos ADD CONSTRAINT movimientos_sku_fkey FOREIGN KEY (sku) REFERENCES Variantes(sku) ON UPDATE CASCADE ON DELETE CASCADE;"))
                                        
                                        conn_patch.execute(text("ALTER TABLE DetalleVenta DROP CONSTRAINT IF EXISTS detalleventa_sku_fkey;"))
                                        conn_patch.execute(text("ALTER TABLE DetalleVenta ADD CONSTRAINT detalleventa_sku_fkey FOREIGN KEY (sku) REFERENCES Variantes(sku) ON UPDATE CASCADE ON DELETE CASCADE;"))
                                except Exception as e:
                                    print("Nota: El parche de cascada no fue necesario o ya estaba aplicado.", e)
                                # =====================================================================

                                import cambio_sku
                                new_sku_val = new_sku_val.strip()
                                cambia_sku = new_sku_val != curr['sku']
                                hermanos = {}
                                try:
                                    with engine.connect() as conn:
                                        trans = conn.begin()
                                        if cambia_sku and conn.execute(text("SELECT 1 FROM Variantes WHERE sku = :s"), {"s": new_sku_val}).fetchone():
                                            raise ValueError(f"El SKU {new_sku_val} ya existe en el panel.")
                                        if cambia_sku:
                                            hermanos = cambio_sku.hermanos_medida(conn, curr['sku'], new_sku_val)
                                        conn.execute(text("""
                                            UPDATE Variantes 
                                            SET sku=:n_sku, medida=:n_med, precio=:n_pre, precio_rebajado=:n_prer, url_imagen=:uimg_v 
                                            WHERE sku=:old_sku
                                        """), {
                                            "n_sku": new_sku_val, "n_med": utils.medida_para_guardar(new_medida, new_macro), "n_pre": new_precio, 
                                            "n_prer": final_rebajado, "uimg_v": new_url_img_v.strip() if new_url_img_v.strip() else None, 
                                            "old_sku": curr['sku']
                                        })
                                        
                                        conn.execute(text("""
                                            UPDATE Productos 
                                            SET marca=:mar, modelo=:mod, nombre=:nom, macro_categoria=:macro, categoria=:cat, 
                                                color_principal=:col, diametro=:dia, url_imagen=:uimg_p, url_compra=:ubuy, url_tienda=:utienda,
                                                nombre_proveedor=:nprov
                                            WHERE id_producto=:idp
                                        """), {
                                            "mar": new_marca, "mod": new_modelo, "nom": new_nombre_prod, "macro": new_macro, 
                                            "cat": new_cat, "col": new_color_prin, "dia": str(new_diametro), 
                                            "uimg_p": new_url_img_p.strip() if new_url_img_p.strip() else None, 
                                            "ubuy": new_url_buy, "utienda": new_url_tienda.strip() if new_url_tienda.strip() else None, 
                                            "nprov": new_nombre_prov.strip(),
                                            "idp": int(curr['id_producto'])
                                        })
                                        if str(new_cat or "").lower().startswith("estilo") and str(new_nombre_prod or "").strip():
                                            # lentes: un producto = un color; nombre_variante sigue a productos.nombre (19-dic)
                                            conn.execute(text("UPDATE Variantes SET nombre_variante = :n WHERE id_producto = :idp"),
                                                         {"n": str(new_nombre_prod).strip(), "idp": int(curr['id_producto'])})
                                        if new_contorno and new_contorno != cont_act:
                                            conn.execute(text("""
                                                UPDATE Productos SET detalles_tecnicos = COALESCE(detalles_tecnicos, '{}'::jsonb)
                                                    || jsonb_build_object('contorno', CAST(:ct AS text))
                                                WHERE id_producto = :idp
                                            """), {"ct": new_contorno, "idp": int(curr['id_producto'])})
                                        if new_vision and new_vision != vis_act:
                                            conn.execute(text("""
                                                UPDATE Productos SET detalles_tecnicos = COALESCE(detalles_tecnicos, '{}'::jsonb)
                                                    || jsonb_build_object('vision', CAST(:vi AS text))
                                                WHERE id_producto = :idp
                                            """), {"vi": new_vision, "idp": int(curr['id_producto'])})
                                        if cambia_sku:
                                            cambio_sku.actualizar_tablas_panel(conn, curr['sku'], new_sku_val)
                                            for v_old, v_new in hermanos.items():
                                                if conn.execute(text("SELECT 1 FROM Variantes WHERE sku = :s"), {"s": v_new}).fetchone():
                                                    raise ValueError(f"El SKU {v_new} ya existe en el panel.")
                                                conn.execute(text("UPDATE Variantes SET sku = :n WHERE sku = :v"), {"n": v_new, "v": v_old})
                                                cambio_sku.actualizar_tablas_panel(conn, v_old, v_new)
                                        trans.commit()
                                    st.success("✅ ¡Actualizado correctamente en catálogo y estantes!")
                                    if new_contorno in ("Con Contorno", "Sin Contorno") and new_contorno != cont_act:
                                        try:
                                            sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "recurrente"))
                                            from sync_lentes_web import enviar_atributo
                                            enviar_atributo(curr['sku'], "contorno", new_contorno)
                                            st.toast(f"🌐 kmlentes.pe: {new_contorno}")
                                        except Exception as e:
                                            st.warning(f"El panel quedó con «{new_contorno}», pero no se pudo cambiar en la web ahora ({e}). "
                                                       "La sincronización automática lo reintenta en su próxima corrida.")
                                            time.sleep(3)
                                    if hermanos:
                                        st.info(f"📏 También se renombraron las otras medidas: {', '.join(f'{a} → {b}' for a, b in hermanos.items())}")
                                    if cambia_sku and new_macro == 'Lentes':
                                        with st.spinner("Cambiando el SKU en kmlentes.pe (código, dirección, textos y fotos)..."):
                                            try:
                                                for m in cambio_sku.cambiar_en_web(curr['sku'], new_sku_val, hermanos):
                                                    st.write(m)
                                            except Exception as e:
                                                st.error(f"El panel quedó con el SKU nuevo, pero falló el cambio en la web: {e}")
                                        st.session_state.pop("galeria_" + cambio_sku.sku_base(curr['sku']), None)
                                        st.caption(f"Para seguir editando, busca el SKU nuevo: {new_sku_val}")
                                    else:
                                        time.sleep(1.5)
                                        st.rerun()
                                except Exception as e: st.error(f"Error: {e}")

                    if curr['macro_categoria'] == 'Lentes':
                        st.divider()
                        seccion_fotos_web(curr)
            else: st.warning("SKU no encontrado.")

            st.divider()
            with st.expander("✂️ Separar Variante (Mover a Producto Nuevo)", expanded=False):
                sku_to_split = st.text_input("Ingresa el SKU a separar:", placeholder="Ej: NL-ERROR-01")
                if sku_to_split:
                    with engine.connect() as conn:
                        res_split = pd.read_sql(text("SELECT v.sku, v.id_producto, p.marca, p.modelo, p.nombre, p.macro_categoria, p.categoria, p.color_principal, p.diametro, p.url_imagen, p.url_compra, p.url_tienda FROM Variantes v JOIN Productos p ON v.id_producto = p.id_producto WHERE v.sku = :s"), conn, params={"s": sku_to_split})
                    
                    if not res_split.empty:
                        curr = res_split.iloc[0]
                        with st.form("form_split_product"):
                            st.write("Define los datos del **NUEVO** producto contenedor:")
                            c1, c2, c3 = st.columns(3)
                            n_marca = selector_marcas(c1, curr['marca'], f"marcas_split_{curr['sku']}", "Nueva(s) Marca(s)")
                            n_modelo = c2.text_input("Nuevo Modelo", value=curr['modelo'])
                            n_nombre = c3.text_input("Nuevo Nombre (Color)", value=curr['nombre']) 
                            
                            n_url_tienda_split = st.text_input("Nueva URL Tienda WP (Opcional):", value=curr.get('url_tienda') or "")

                            if st.form_submit_button("🚀 Separar y Crear Producto"):
                                if not n_marca or not n_modelo or not n_nombre: st.error("Llenar Marca, Modelo y Nombre.")
                                else:
                                    try:
                                        with engine.connect() as conn:
                                            trans = conn.begin()
                                            res_insert = conn.execute(text("""
                                                INSERT INTO Productos (marca, modelo, nombre, macro_categoria, categoria, color_principal, diametro, url_imagen, url_compra, url_tienda) 
                                                VALUES (:m, :mod, :nom, :macro, :cat, :col, :dia, :uimg, :ubuy, :utienda) RETURNING id_producto
                                            """), {
                                                "m": n_marca, "mod": n_modelo, "nom": n_nombre, 
                                                "macro": curr['macro_categoria'], "cat": curr['categoria'], 
                                                "col": curr['color_principal'], "dia": curr['diametro'], 
                                                "uimg": curr['url_imagen'], "ubuy": curr['url_compra'], 
                                                "utienda": n_url_tienda_split.strip() if n_url_tienda_split.strip() else None
                                            })
                                            new_id_producto = res_insert.fetchone()[0]
                                            conn.execute(text("UPDATE Variantes SET id_producto = :new_id WHERE sku = :sku"), {"new_id": new_id_producto, "sku": curr['sku']})
                                            trans.commit()
                                        st.success(f"✅ Éxito: {curr['sku']} movido a un nuevo producto padre.")
                                        time.sleep(2)
                                        st.rerun()
                                    except Exception as e: st.error(f"Error al separar: {e}")

        # ------------------------------------------------------------------------------
        # MODO 3: EXPLORADOR CON BORRADO MÚLTIPLE Y MEMORIA DE ESTADO
        # ------------------------------------------------------------------------------
        else:
            st.markdown("#### 🌳 Explorador de Jerarquía (Padre e Hijos)")
            st.info("Selecciona un ítem raíz para inspeccionar sus existencias o aplicar borrado masivo sin perder la vista.")

            if 'cat_padre_inspect_id' not in st.session_state:
                st.session_state['cat_padre_inspect_id'] = None
            
            with engine.connect() as conn:
                df_padres = pd.read_sql(text("""
                    SELECT p.id_producto, COALESCE(p.macro_categoria, 'Lentes') as macro_categoria, p.categoria, p.marca, p.modelo, p.nombre, 
                           COUNT(v.sku) as total_variantes
                    FROM Productos p
                    LEFT JOIN Variantes v ON p.id_producto = v.id_producto
                    GROUP BY p.id_producto
                    ORDER BY p.macro_categoria, p.marca, p.modelo, p.nombre
                """), conn)
                
            if not df_padres.empty:
                df_padres['label'] = df_padres.apply(
                    lambda r: f"[{r['macro_categoria']}] {r['marca']} {r['modelo']} - {r['nombre']}  ({r['total_variantes']} SKUs)  [ID: {r['id_producto']}]", 
                    axis=1
                )
                mapa_padres = dict(zip(df_padres['label'], df_padres['id_producto']))
                lista_titulos = list(mapa_padres.keys())

                idx_memoria = 0
                if st.session_state['cat_padre_inspect_id'] is not None:
                    for i, titulo in enumerate(lista_titulos):
                        if mapa_padres[titulo] == st.session_state['cat_padre_inspect_id']:
                            idx_memoria = i
                            break

                sel_padre_label = st.selectbox("Selecciona el Producto Padre a inspeccionar:", options=lista_titulos, index=idx_memoria)
                id_padre_sel = mapa_padres[sel_padre_label]
                st.session_state['cat_padre_inspect_id'] = id_padre_sel 
                
                with engine.connect() as conn:
                    p_info = conn.execute(text("SELECT * FROM Productos WHERE id_producto = :id"), {"id": int(id_padre_sel)}).fetchone()
                    df_hijos = pd.read_sql(text("""
                        SELECT v.sku, v.medida, v.precio, v.precio_rebajado, v.stock_interno, v.stock_externo, v.stock_transito,
                               (SELECT STRING_AGG(u.nombre || COALESCE(' · ' || um.marca, '') || ' (' || su.cantidad || ' un.)', ' | ' ORDER BY u.nombre)
                                  FROM Stock_Ubicaciones su JOIN Ubicaciones_Estandar u ON u.id_ubicacion = su.id_ubicacion
                                  LEFT JOIN Ubicacion_Marca um ON um.sku = su.sku AND um.id_ubicacion = su.id_ubicacion
                                 WHERE su.sku = v.sku AND su.cantidad > 0) AS ubicacion
                        FROM Variantes v WHERE v.id_producto = :id ORDER BY v.sku ASC
                    """), conn, params={"id": int(id_padre_sel)})

                c_inf1, c_inf2 = st.columns([1, 3])
                with c_inf1:
                    # 👇 AQUÍ ESTÁ LA SEGUNDA CORRECCIÓN (use_container_width=True)
                    if p_info.url_imagen: st.image(p_info.url_imagen, use_container_width=True)
                    else: st.caption("Sin foto")
                with c_inf2:
                    st.markdown(f"**Línea:** `{p_info.macro_categoria}` | **Subcat:** `{p_info.categoria}` | **Marca:** `{p_info.marca}`\n\n**Modelo y Color:** `{p_info.modelo} - {p_info.nombre}`")
                
                st.markdown("##### 🏷️ Desglose de Variantes Asociadas")
                if not df_hijos.empty:
                    st.dataframe(df_hijos, use_container_width=True, hide_index=True)
                    
                    st.divider()
                    st.markdown("⚠️ **Herramientas de Destrucción Masiva**")
                    col_del_v, col_del_p = st.columns(2)
                    
                    with col_del_v:
                        with st.container(border=True):
                            st.markdown("**🗑️ Borrar Variantes (Multi-selección)**")
                            skus_a_borrar = st.multiselect("Selecciona uno o varios SKUs para desintegrar:", options=df_hijos['sku'].tolist(), placeholder="Puedes elegir varios...")
                            if st.button(f"💥 Borrar {len(skus_a_borrar)} SKU(s) marcados", type="primary", disabled=len(skus_a_borrar)==0):
                                try:
                                    with engine.begin() as tx:
                                        for s_target in skus_a_borrar: tx.execute(text("DELETE FROM Variantes WHERE sku = :s"), {"s": s_target})
                                    st.success(f"¡Se eliminaron {len(skus_a_borrar)} variantes correctamente!")
                                    time.sleep(1)
                                    st.rerun()
                                except Exception as e:
                                    if "foreign key" in str(e).lower() or "integrityerror" in str(e).lower():
                                        st.error("❌ Rechazado: Al menos uno de los SKUs seleccionados ya está amarrado a boletas de venta pasadas.")
                                    else: st.error(f"Error SQL: {e}")

                    with col_del_p:
                        with st.container(border=True):
                            st.markdown("**🚨 Destrucción Total (Raíz + Variantes)**")
                            st.caption("Eliminará permanentemente al padre y a todas sus variantes.")
                            seguro_padre = st.checkbox(f"Confirmo desintegrar el ítem raíz ID {id_padre_sel}")
                            if st.button("💥 Desintegrar Raíz Completa", type="primary", disabled=not seguro_padre):
                                try:
                                    with engine.begin() as tx:
                                        tx.execute(text("DELETE FROM Variantes WHERE id_producto = :id"), {"id": int(id_padre_sel)})
                                        tx.execute(text("DELETE FROM Productos WHERE id_producto = :id"), {"id": int(id_padre_sel)})
                                    st.session_state['cat_padre_inspect_id'] = None
                                    st.success("¡Producto desintegrado!")
                                    time.sleep(1.5)
                                    st.rerun()
                                except Exception as e:
                                    if "foreign key" in str(e).lower() or "integrityerror" in str(e).lower():
                                        st.error("❌ Rechazado: Alguna de las variantes ya está amarrada a ventas históricas.")
                                    else: st.error(f"Error SQL: {e}")
                else:
                    st.warning("⚠️ Este producto raíz es un huérfano (no tiene variantes hijas).")
                    if st.button("🗑️ Eliminar Raíz Huérfana", type="primary"):
                        with engine.begin() as tx: tx.execute(text("DELETE FROM Productos WHERE id_producto = :id"), {"id": int(id_padre_sel)})
                        st.session_state['cat_padre_inspect_id'] = None
                        st.success("Raíz eliminada.")
                        time.sleep(1)
                        st.rerun()

    # ==============================================================================
    # TAB 2: MARKETING & FEED META 
    # ==============================================================================
    with tab_marketing:
        st.header("📢 Configuración para Meta Ads")
        st.info("Genera el archivo CSV compatible con Facebook e Instagram Shop.")

        with st.expander("⚙️ Configuración de Descripciones Base", expanded=True):
            desc_default = st.text_input("Descripción genérica adjunta:", value="Producto garantizado de alta calidad.")

        if st.button("🚀 GENERAR FEED PRO", type="primary"):
            with st.spinner("Generando catálogo unificado..."):
                try:
                    with engine.connect() as conn:
                        q_feed = text("""
                            SELECT 
                                v.sku, p.macro_categoria, p.categoria, p.marca, p.modelo, p.nombre, 
                                COALESCE(foto_publica(v.url_imagen), foto_publica(p.url_imagen)) AS url_imagen, 
                                v.precio, (v.stock_interno + v.stock_externo) as stock_total 
                            FROM Variantes v 
                            JOIN Productos p ON v.id_producto = p.id_producto 
                            WHERE COALESCE(foto_publica(v.url_imagen), foto_publica(p.url_imagen)) IS NOT NULL
                        """)
                        df_raw = pd.read_sql(q_feed, conn)

                    if df_raw.empty: st.error("⚠️ No hay productos con imagen guardada.")
                    else:
                        df_feed = pd.DataFrame()
                        df_feed['id'] = df_raw['sku']
                        df_feed['title'] = (df_raw['marca'].fillna('') + " " + df_raw['modelo'].fillna('') + " - " + df_raw['nombre'].fillna('') + " (" + df_raw['sku'].fillna('') + ")").str.strip()
                        df_feed['description'] = desc_default + " " + df_feed['title']
                        df_feed['availability'] = df_raw['stock_total'].apply(lambda x: 'in_stock' if x > 0 else 'out_of_stock')
                        df_feed['condition'] = 'new'
                        df_feed['price'] = df_raw['precio'].astype(str) + ' PEN'
                        # URL real de la ficha (la guarda sync_woo.py; las variantes con medida apuntan a su padre).
                        # Si aún no está guardada, se usa el formato de la tienda: /product/<sku en minúsculas>/
                        try:
                            with engine.connect() as conn:
                                mapa_links = dict(conn.execute(text("SELECT sku, permalink FROM woo_permalinks")).fetchall())
                        except Exception:
                            mapa_links = {}
                        def _link(r):
                            if r['sku'] in mapa_links:
                                return mapa_links[r['sku']]
                            dominio = "pelucat.pe" if r['macro_categoria'] == 'Pelucas' else "kmlentes.pe"
                            return f"https://{dominio}/product/{str(r['sku']).strip().lower()}/"
                        df_feed['link'] = df_raw.apply(_link, axis=1)
                        df_feed['image_link'] = df_raw['url_imagen']
                        df_feed['brand'] = df_raw['marca'].fillna('K&M')
                        df_feed['custom_label_0'] = df_raw['macro_categoria'].fillna('Lentes')
                        df_feed['product_type'] = df_raw['categoria'].fillna('General')

                        st.success(f"✅ Feed generado con {len(df_feed)} variantes.")
                        st.dataframe(df_feed.head(3), use_container_width=True)
                        csv = df_feed.to_csv(index=False).encode('utf-8')
                        st.download_button("📥 DESCARGAR FEED META (CSV)", data=csv, file_name="feed_meta_unificado.csv", mime="text/csv")

                except Exception as e: st.error(f"Error generando feed: {e}")

# ==============================================================================
# TAB 3: SEO DE KMLENTES.PE (títulos, meta descripciones, alts y noindex)
# ==============================================================================
def seccion_fotos_web(curr):
    """Fotos del producto en kmlentes.pe: ver, ordenar, quitar y agregar desde una foto RAW con formato KM."""
    import imagenes_producto as ip

    base = ip.sku_base(curr['sku'])
    clave = f"galeria_{base}"
    st.markdown(f"#### 🖼️ Fotos en la web · {base}")

    c_rec, c_nas = st.columns([1, 3])
    if c_rec.button("🔄 Recargar de la web", key=f"rec_{base}") or clave not in st.session_state:
        try:
            prod, gal = ip.leer_galeria(curr['sku'])
        except Exception as e:
            st.error(f"No se pudo leer la web: {e}")
            return
        st.session_state[clave] = {"prod": prod, "gal": gal, "orden": [g["id"] for g in gal]}
    pend = ip.pendientes_nas()
    if pend:
        if c_nas.button(f"☁️ Reintentar Synology ({pend} archivo(s) pendientes)", key=f"nas_{base}"):
            c_nas.info(ip.subir_pendientes_nas())

    datos = st.session_state[clave]
    prod, gal = datos["prod"], datos["gal"]
    if not prod:
        st.warning("Este SKU todavía no existe en kmlentes.pe.")
        return
    por_id = {g["id"]: g for g in gal}
    orden = [i for i in datos["orden"] if i in por_id]
    estado = "✅ Publicado" if prod["status"] == "publish" else f"📝 {prod['status']} (no publicado)"
    st.caption(f"{prod['name']} · {estado} · la 1ª foto es la principal")

    # --- galería con orden ---
    if not orden:
        st.info("Este producto no tiene fotos en la web.")
    else:
        con_raw = ip.fotos_con_raw(orden)
        de_caja = ip.cajas(orden)
        por_fila = 5
        for ini in range(0, len(orden), por_fila):
            cols = st.columns(por_fila)
            for k, iid in enumerate(orden[ini:ini + por_fila]):
                n = ini + k
                with cols[k]:
                    st.image(por_id[iid]["src"], caption=("⭐ Principal" if n == 0 else f"Foto {n + 1}"), width='stretch')
                    if iid in con_raw:
                        st.badge("RAW", icon="📷", color="green", help="Tiene su foto RAW guardada: se puede regenerar con otro diseño")
                    es_caja = st.checkbox("📦 Caja", value=iid in de_caja, key=f"caja_{base}_{iid}_{iid in de_caja}",
                                          help="Foto de la caja o del blíster: se ve en la tienda y va a Google, pero no se usa en "
                                               "estados, videos, mensajes, publicaciones ni catálogos")
                    if es_caja != (iid in de_caja):
                        ip.marcar_caja(iid, base, por_id[iid]["src"], es_caja)
                        ip.sincronizar_publicidad(ip.leer_galeria(curr['sku'])[0])
                        st.rerun()
                    b1, b2, b3, b4 = st.columns(4)
                    if b1.button("⬅️", key=f"izq_{base}_{iid}", disabled=n == 0, help="Mover antes"):
                        orden[n - 1], orden[n] = orden[n], orden[n - 1]
                        datos["orden"] = orden
                        st.rerun()
                    if b2.button("➡️", key=f"der_{base}_{iid}", disabled=n == len(orden) - 1, help="Mover después"):
                        orden[n + 1], orden[n] = orden[n], orden[n + 1]
                        datos["orden"] = orden
                        st.rerun()
                    if b3.button("⭐", key=f"pri_{base}_{iid}", disabled=n == 0, help="Poner como principal"):
                        datos["orden"] = [iid] + [x for x in orden if x != iid]
                        st.rerun()
                    if b4.button("🗑️", key=f"del_{base}_{iid}", help="Quitar de la galería (no se borra de la biblioteca de medios)"):
                        datos["orden"] = [x for x in orden if x != iid]
                        st.rerun()
    if orden != [g["id"] for g in gal]:
        c1, c2 = st.columns([1, 1])
        if c1.button("💾 Guardar orden en la web", type="primary", key=f"guardar_{base}"):
            try:
                nuevo = ip.guardar_orden(prod, orden)
                st.session_state[clave] = {"prod": nuevo, "gal": [{"id": i["id"], "src": i["src"], "alt": i.get("alt", ""), "name": i.get("name", "")} for i in nuevo["images"]],
                                           "orden": [i["id"] for i in nuevo["images"]]}
                st.success("✅ Orden guardado en kmlentes.pe")
                st.rerun()
            except Exception as e:
                st.error(f"Error: {e}")
        if c2.button("↩️ Deshacer cambios", key=f"deshacer_{base}"):
            datos["orden"] = [g["id"] for g in gal]
            st.rerun()

    # --- agregar desde foto RAW ---
    with st.expander("➕ Agregar foto desde imagen RAW (se genera con el formato KM)", expanded=not orden):
        vision = (curr['detalles_tecnicos'] or {}).get('vision') if isinstance(curr['detalles_tecnicos'], dict) else None
        if vision in ("Sin visión", "Visión parcial"):
            st.warning(f"**{vision}**: la foto saldrá con esta advertencia. Se cambia arriba, en «Visión».", icon="⚠️")
        archivo = st.file_uploader("Foto RAW (jpg, png o webp):", type=["jpg", "jpeg", "png", "webp"], key=f"raw_{base}")
        if not archivo:
            return
        raw = archivo.getvalue()
        try:
            im = ip.abrir_raw(raw)
        except Exception as e:
            st.error(f"No se pudo abrir la imagen: {e}")
            return
        c_pos, c_modo = st.columns(2)
        opciones = ["⭐ Principal (1ª)"] + [f"Foto {n + 1}" for n in range(1, len(orden))] + ([f"Al final (foto {len(orden) + 1})"] if orden else [])
        pos_txt = c_pos.selectbox("Ubicación:", opciones, key=f"pos_{base}")
        posicion = opciones.index(pos_txt)
        puede_reemplazar = posicion < len(orden)
        reemplazar = c_modo.radio("Si ya hay una foto ahí:", ["Insertar (la actual se corre)", "Reemplazar la actual"],
                                  key=f"modo_{base}", disabled=not puede_reemplazar) == "Reemplazar la actual" and puede_reemplazar

        c_t, c_d = st.columns([3, 1])
        titulo_def = " ".join(f"{curr['modelo'] or ''} {curr['nombre_prod'] or ''}".split())
        titulo = c_t.text_input("Título en la imagen:", value=titulo_def, key=f"tit_{base}")
        diametro = c_d.text_input("Diámetro (mm):", value=str(curr['diametro'] or "14.2"), key=f"dia_{base}")

        clave_auto = f"auto_{base}_{archivo.file_id if hasattr(archivo, 'file_id') else archivo.name}"
        if clave_auto not in st.session_state:
            st.session_state[clave_auto] = ip.centro_auto(im)
        auto = st.session_state[clave_auto]
        encuadre = st.radio("Encuadre:", ["🤖 Automático (centrado en los ojos)", "✋ Manual"], horizontal=True, key=f"enc_{base}")
        centro, zoom = None, 1.0
        if encuadre.startswith("✋"):
            fx, fy = auto or (0.5, 0.40)
            m1, m2, m3 = st.columns(3)
            cx = m1.slider("Horizontal (%)", 0, 100, int(fx * 100), key=f"cx_{base}")
            cy = m2.slider("Vertical (%)", 0, 100, int(fy * 100), key=f"cy_{base}")
            zoom = m3.slider("Acercar", 1.0, 2.5, 1.0, 0.05, key=f"zm_{base}")
            centro = (cx / 100, cy / 100)
        elif not auto:
            st.caption("No se detectaron ojos: se centra a la altura típica de los ojos. Usa ✋ Manual si no queda bien.")

        try:
            km, modo = ip.generar_km(im, curr['sku'], titulo, diametro, centro=centro, zoom=zoom)
        except Exception as e:
            st.error(f"No se pudo generar la imagen: {e}")
            return
        v1, v2 = st.columns(2)
        v1.image(im, caption=f"RAW ({im.size[0]}×{im.size[1]})", width='stretch')
        v2.image(km, caption=f"Vista previa KM 1500×1500 · recorte: {modo}", width='stretch')

        nueva_caja = st.checkbox("📦 Es foto de la caja (no usar en publicidad)", key=f"nueva_caja_{base}")
        publicar = False
        if prod["status"] != "publish":
            publicar = st.checkbox("📢 Publicar el producto en la web al subir esta foto", value=True, key=f"pub_{base}")
        if st.button("🚀 Generar y publicar en la web", type="primary", key=f"subir_{base}"):
            with st.spinner("Subiendo a kmlentes.pe y guardando en el Synology..."):
                try:
                    ext = os.path.splitext(archivo.name)[1].lower() or ".jpg"
                    nuevo, url, msg_nas = ip.publicar_foto(prod, orden, posicion, km, raw, ext,
                                                           reemplazar=reemplazar, publicar=publicar,
                                                           centro=centro, zoom=zoom,
                                                           titulo=titulo if titulo != titulo_def else None,
                                                           es_caja=nueva_caja)
                except Exception as e:
                    st.error(f"Error al publicar: {e}")
                    return
            st.session_state[clave] = {"prod": nuevo, "gal": [{"id": i["id"], "src": i["src"], "alt": i.get("alt", ""), "name": i.get("name", "")} for i in nuevo["images"]],
                                       "orden": [i["id"] for i in nuevo["images"]]}
            st.session_state.pop(f"raw_{base}", None)
            st.success(f"✅ Foto publicada en la posición {posicion + 1}. {msg_nas}")
            time.sleep(1.5)
            st.rerun()


def render_seo_web():
    import seo_woo
    st.header("🌐 SEO de kmlentes.pe")
    st.caption("Genera en español el título SEO, la meta descripción (Rank Math) y el texto alternativo de las "
               "imágenes de cada producto, y marca como *noindex* los productos ocultos (agotados). "
               "No modifica títulos ni descripciones que se hayan escrito a mano en Rank Math.")

    skus_txt = st.text_input("Limitar a SKUs (opcional, separados por coma):", placeholder="Ej: NL001A, FL027I",
                             key="seo_skus")
    skus = [s for s in skus_txt.split(",") if s.strip()] or None

    c1, c2 = st.columns(2)
    if c1.button("🔎 Previsualizar cambios", use_container_width=True):
        with st.spinner("Leyendo catálogo de kmlentes.pe..."):
            try:
                st.session_state["seo_preview"] = seo_woo.ejecutar(aplicar=False, skus=skus, log=st.write)
            except Exception as e:
                st.error(f"Error: {e}")

    prev = st.session_state.get("seo_preview")
    if prev is not None:
        if not prev:
            st.success("✅ Todo al día: no hay mejoras pendientes.")
        else:
            df = pd.DataFrame(prev)
            columnas = [c for c in ["sku", "nombre_web", "titulo_nuevo", "descripcion_nueva", "robots_nuevo", "alts_nuevos"] if c in df]
            st.dataframe(df[columnas], hide_index=True, use_container_width=True)
            confirmar = c2.checkbox(f"Confirmo aplicar {len(prev)} cambios en la web", key="seo_confirmar")
            if c2.button("🚀 Aplicar en kmlentes.pe", type="primary", disabled=not confirmar, use_container_width=True):
                with st.spinner("Escribiendo en WooCommerce (puede tardar unos minutos)..."):
                    try:
                        seo_woo.ejecutar(aplicar=True, skus=skus, log=st.write)
                        st.session_state.pop("seo_preview", None)
                    except Exception as e:
                        st.error(f"Error: {e}")
