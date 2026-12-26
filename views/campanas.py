import streamlit as st
import pandas as pd
from sqlalchemy import text
from database import engine
import datetime
import json
from marketing_grupos import asegurar_esquema, leer_limites, NOMBRE_GRUPO, SESIONES, ZOMBIE_VENTANAS, ZOMBIE_DIA_SALIDA

# ==============================================================================
# 🧩 FUNCIONES AUXILIARES VISUALES
# ==============================================================================
def mostrar_indicador_suma(df, col_pri, col_len):
    """Muestra un indicador visual en vivo de la suma de porcentajes para WhatsApp"""
    suma_pri = df[col_pri].sum()
    suma_len = df[col_len].sum()
    
    col1, col2 = st.columns(2)
    with col1:
        if suma_pri == 100: st.success(f"🟢 **Suma Principal: {suma_pri}%** (Perfecto)")
        else: st.warning(f"⚠️ **Suma Principal: {suma_pri}%** (Recomendado: 100%)")
            
    with col2:
        if suma_len == 100: st.success(f"🟢 **Suma Lentes: {suma_len}%** (Perfecto)")
        else: st.warning(f"⚠️ **Suma Lentes: {suma_len}%** (Recomendado: 100%)")

def mostrar_indicador_suma_fb(df, col_gen, col_pel, col_len):
    """Muestra un indicador visual en vivo de la suma de porcentajes para Facebook Multi-Página"""
    s_gen = df[col_gen].sum()
    s_pel = df[col_pel].sum()
    s_len = df[col_len].sum()
    
    col1, col2, col3 = st.columns(3)
    with col1:
        if s_gen == 100: st.success(f"🟢 **FB General: {s_gen}%** (Perfecto)")
        else: st.warning(f"⚠️ **FB General: {s_gen}%** (Rec: 100%)")
            
    with col2:
        if s_pel == 100: st.success(f"🟢 **FB Pelucas: {s_pel}%** (Perfecto)")
        else: st.warning(f"⚠️ **FB Pelucas: {s_pel}%** (Rec: 100%)")

    with col3:
        if s_len == 100: st.success(f"🟢 **FB Lentes: {s_len}%** (Perfecto)")
        else: st.warning(f"⚠️ **FB Lentes: {s_len}%** (Rec: 100%)")

# ==============================================================================
# 📨 REPORTE: ENVÍOS POR GRUPO (mensajes directos) Y POR TAREA ZOMBIE
# ==============================================================================
def render_reporte_envios_por_grupo():
    st.markdown("**👥 Envíos del bot por grupo y Zombies**")
    periodo = st.radio("Periodo", ["Hoy", "Últimos 7 días", "Últimos 30 días"], horizontal=True,
                       key="periodo_envios_grupo", label_visibility="collapsed")
    dias = {"Hoy": 0, "Últimos 7 días": 6, "Últimos 30 días": 29}[periodo]

    with engine.connect() as conn:
        # Un «envío» = un cliente contactado en un día (evita contar doble el eco del webhook)
        filas = conn.execute(text("""
            SELECT TRIM(COALESCE(session_name, 'default')) AS sesion,
                   COALESCE(origen_bot, 'SIN') AS origen,
                   COUNT(DISTINCT (telefono, fecha::date)) AS envios
            FROM mensajes
            WHERE tipo = 'SALIENTE_BOT' AND fecha >= CURRENT_DATE - (:d * INTERVAL '1 day')
            GROUP BY 1, 2
        """), {"d": dias}).fetchall()
        limites = leer_limites(conn)

    conteo = {}
    for sesion, origen, n in filas:
        conteo[(sesion, origen)] = conteo.get((sesion, origen), 0) + int(n)

    filas_directos, filas_zombie = [], []
    for g, nombre in NOMBRE_GRUPO.items():
        lim = limites.get(g, {})
        fila = {"Grupo": f"G{g} · {lim.get('nombre', nombre)}" + ("" if lim.get("activo", True) else " (apagado)")}
        for ses, vis in SESIONES.items():
            n = conteo.get((ses, f"G{g}"), 0)
            fila[vis] = f"{n} / {lim.get(ses, 0)}" if dias == 0 else str(n)
        fila["Total"] = sum(conteo.get((ses, f"G{g}"), 0) for ses in SESIONES)
        filas_directos.append(fila)
    for nivel in (1, 2, 3):
        fila = {"Nivel": f"🧟 Zombie Lvl {nivel}"}
        for ses, vis in SESIONES.items():
            fila[vis] = conteo.get((ses, f"Z{nivel}"), 0)
        fila["Total"] = sum(conteo.get((ses, f"Z{nivel}"), 0) for ses in SESIONES)
        filas_zombie.append(fila)

    tot_dir = sum(f["Total"] for f in filas_directos)
    tot_zom = sum(f["Total"] for f in filas_zombie)
    tot_sin = sum(conteo.get((ses, "SIN"), 0) for ses in SESIONES)

    k1, k2, k3 = st.columns(3)
    k1.metric("📨 Mensajes directos (grupos)", tot_dir)
    k2.metric("🧟 Reactivación Zombie", tot_zom)
    k3.metric("✍️ Otros salientes sin etiqueta", tot_sin,
              help="Mensajes salientes que NO envió el bot: escritos desde el teléfono, o enviados antes de "
                   "que el bot empezara a etiquetar cada mensaje con su grupo.")

    c_dir, c_zom = st.columns([3, 2])
    with c_dir:
        st.caption("Mensajes directos por grupo" + (" (enviados / límite diario)" if dias == 0 else ""))
        st.dataframe(pd.DataFrame(filas_directos), hide_index=True, use_container_width=True)
    with c_zom:
        st.caption("Tarea Zombie (nivel del cliente al enviar)")
        st.dataframe(pd.DataFrame(filas_zombie), hide_index=True, use_container_width=True)


# ==============================================================================
# 📈 REPORTE: AVANCE DE CADA GRUPO (cuántos ya recibieron mensaje dentro de su espera)
# ==============================================================================
SQL_AVANCE_GRUPOS = """
    WITH base AS (
        -- mismos filtros de cliente que usa el bot (recurrente/bot_marketing.py → SQL_PROSPECTOS)
        SELECT bg.grupo, bg.espera_dias, c.id_cliente,
               COALESCE(NULLIF(TRIM(t.telefono), ''), t.lid) AS destino
        FROM bot_grupos bg
        JOIN clientes c ON c.id_cliente = bg.id_cliente
        JOIN telefonoscliente t ON t.id_cliente = c.id_cliente AND t.activo = TRUE AND t.es_principal = TRUE
        WHERE c.activo = TRUE AND c.estado = 'Sin empezar'
          AND COALESCE(c.excluir_publicidad, FALSE) = FALSE
          AND COALESCE(c.nivel_zombie, 0) = 0
          AND length(COALESCE(NULLIF(TRIM(t.telefono), ''), t.lid)) > 6
    ),
    det AS (
        SELECT b.grupo, b.espera_dias, b.id_cliente,
               ub.ult_bot,
               EXISTS (SELECT 1 FROM mensajes m WHERE m.telefono = b.destino
                        AND m.fecha > NOW() - INTERVAL '14 days') AS conversa_14d,
               EXISTS (SELECT 1 FROM ventas v WHERE v.id_cliente = b.id_cliente
                        AND COALESCE(v.anulado, FALSE) = FALSE
                        AND v.fecha_venta > NOW() - INTERVAL '60 days') AS venta_60d
        FROM base b
        LEFT JOIN LATERAL (SELECT MAX(m.fecha) AS ult_bot FROM mensajes m
                           WHERE m.telefono = b.destino AND m.tipo = 'SALIENTE_BOT') ub ON TRUE
    )
    SELECT grupo, MAX(espera_dias) AS espera,
           COUNT(DISTINCT id_cliente) AS total,
           COUNT(DISTINCT id_cliente) FILTER (WHERE ult_bot > NOW() - espera_dias * INTERVAL '1 day') AS contactados,
           COUNT(DISTINCT id_cliente) FILTER (WHERE (ult_bot IS NULL OR ult_bot <= NOW() - espera_dias * INTERVAL '1 day')
                                                AND NOT conversa_14d AND NOT venta_60d) AS disponibles,
           COUNT(DISTINCT id_cliente) FILTER (WHERE (ult_bot IS NULL OR ult_bot <= NOW() - espera_dias * INTERVAL '1 day')
                                                AND (conversa_14d OR venta_60d)) AS en_pausa,
           COUNT(DISTINCT id_cliente) FILTER (WHERE ult_bot > NOW() - espera_dias * INTERVAL '1 day'
                                                AND ult_bot + espera_dias * INTERVAL '1 day' <= NOW() + INTERVAL '7 days') AS libres_7d,
           MIN(ult_bot + espera_dias * INTERVAL '1 day') FILTER (WHERE ult_bot > NOW() - espera_dias * INTERVAL '1 day') AS proxima
    FROM det GROUP BY grupo ORDER BY grupo
"""


def leer_avance_grupos(conn):
    try:
        return pd.read_sql(text(SQL_AVANCE_GRUPOS), conn)
    except Exception as e:
        st.warning(f"No se pudo calcular el avance por grupo: {e}")
        return pd.DataFrame()


def render_avance_grupos(df):
    st.markdown("**📈 Avance de cada grupo** · clientes que el bot puede contactar ('Sin empezar', con publicidad)")
    if df.empty:
        st.info("Aún no hay grupos calculados (los arma el reporte semanal cada domingo).")
        return

    tot = int(df["total"].sum())
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Clientes en grupos", tot)
    k2.metric("Ya contactados", int(df["contactados"].sum()),
              help="Recibieron mensaje del bot y todavía no se cumple la espera de su grupo.")
    k3.metric("Disponibles ahora", int(df["disponibles"].sum()),
              help="El bot les puede escribir hoy (si el grupo tiene cupo).")
    k4.metric("Avance total", f"{(df['contactados'].sum() / tot * 100) if tot else 0:.1f}%")

    hoy = datetime.date.today()
    filas = []
    for r in df.itertuples(index=False):
        g, total = int(r.grupo), int(r.total)
        if int(r.disponibles) > 0:
            prox = "Ahora"
        elif pd.notna(r.proxima):
            f = pd.Timestamp(r.proxima).date()
            prox = f"{f:%d/%m/%Y} ({(f - hoy).days} días)" if f > hoy else "Hoy"
        else:
            prox = "—"
        filas.append({
            "Grupo": f"G{g} · {NOMBRE_GRUPO.get(g, '')}",
            "Espera": f"{int(r.espera)} días",
            "Clientes": total,
            "Ya contactados": int(r.contactados),
            "Disponibles ahora": int(r.disponibles),
            "En pausa": int(r.en_pausa),
            "Se liberan en 7 días": int(r.libres_7d),
            "Avance": (int(r.contactados) / total) if total else 0.0,
            "Próximo disponible": prox,
        })
    st.dataframe(pd.DataFrame(filas), hide_index=True, width="stretch", column_config={
        "Avance": st.column_config.ProgressColumn("Avance", min_value=0, max_value=1, format="percent"),
        "Ya contactados": st.column_config.NumberColumn(help="Recibieron mensaje del bot dentro de la espera de su grupo."),
        "En pausa": st.column_config.NumberColumn(help="Ya cumplieron la espera, pero conversaron en los últimos 14 días o compraron en los últimos 60: el bot no les escribe todavía."),
        "Próximo disponible": st.column_config.TextColumn(help="Si no queda nadie disponible, cuándo se libera el primero."),
    })
    st.caption("Un grupo al 100% no es un error: ya se le escribió a todos y el bot espera a que se cumpla su plazo. "
               "Los grupos se recalculan cada domingo (reporte semanal).")


# ==============================================================================
# 📊 PESTAÑA 1: GENERAL
# ==============================================================================
def render_tab_general(config):
    if config and config.bot_activo: 
        st.success("🟢 **ESTADO GLOBAL: BOT ACTIVO Y DISPARANDO**")
    else: 
        st.error("🔴 **ESTADO GLOBAL: BOT APAGADO**")

    # --- CONSULTAS DE MÉTRICAS ---
    with engine.connect() as conn:
        est_counts = {str(row[0]): int(row[1]) for row in conn.execute(text("""
            SELECT TRIM(LOWER(COALESCE(session_name, 'principal'))) as sesion, COUNT(*) as total
            FROM Historial_Estados 
            WHERE fecha_publicacion >= CURRENT_DATE
            GROUP BY 1
        """)).fetchall()}

        fb_counts = {str(row[0]): int(row[1]) for row in conn.execute(text("""
            SELECT TRIM(LOWER(COALESCE(pagina, 'general'))) as pagina, COUNT(*) as total
            FROM Historial_Facebook 
            WHERE fecha >= CURRENT_DATE
            GROUP BY 1
        """)).fetchall()}

        avance_grupos = leer_avance_grupos(conn)

    # ==================================================================
    # 📊 1.1 REPORTE DE OPERACIONES DIARIAS
    # ==================================================================
    with st.container(border=True):
        st.subheader("📊 1.1 Reporte de Operaciones Diarias")
        render_reporte_envios_por_grupo()

        st.write("")
        render_avance_grupos(avance_grupos)

    # ==================================================================
    # 📱 1.2 ESTADOS DE WHATSAPP Y FACEBOOK
    # ==================================================================
    with st.container(border=True):
        st.subheader("📱 1.2 Estados de WhatsApp y 📘 Facebook (hoy)")
        c_wsp, c_fb = st.columns(2)
        with c_wsp:
            st.markdown("**📱 Estados de WhatsApp**")
            e1, e2, e3 = st.columns(3)
            e1.metric("Principal", est_counts.get("principal", 0))
            e2.metric("Lentes", est_counts.get("default", 0))
            e3.metric("Total", sum(est_counts.values()))
        with c_fb:
            st.markdown("**📘 Posts de Facebook / Instagram**")
            f1, f2, f3 = st.columns(3)
            f1.metric("Pelucas", fb_counts.get("pelucas", 0))
            f2.metric("Lentes", fb_counts.get("lentes", 0))
            f3.metric("Total", sum(fb_counts.values()))
        st.write("")
        from views.campanas_videos import render_resumen_general
        render_resumen_general()

    st.write("")

    # ==================================================================
    # ⚙️ 2. CONFIGURACIÓN GENERAL
    # ==================================================================
    st.subheader("⚙️ 2. Configuración General")
    with st.form("form_config_general"):
        nuevo_estado = st.toggle("Activar Francotirador Automático Global", value=config.bot_activo if config else False)
        
        c_hor1, c_hor2 = st.columns(2)
        nuevo_inicio = c_hor1.time_input("⏰ Hora de Inicio", value=config.hora_inicio if config else datetime.time(9,0))
        nuevo_fin = c_hor2.time_input("⏰ Hora Límite", value=config.hora_fin if config else datetime.time(20,0))

        if st.form_submit_button("💾 Guardar Configuración General", type="primary") and config:
            with engine.begin() as conn_w:
                conn_w.execute(text("""
                    UPDATE Configuracion_Campanas 
                    SET bot_activo = :act, hora_inicio = :hini, hora_fin = :hfin 
                    WHERE id = :id
                """), {"act": nuevo_estado, "hini": nuevo_inicio, "hfin": nuevo_fin, "id": config.id})
            st.toast("✅ Configuración general actualizada.")
            st.rerun()

    # --- TABLAS ADMINISTRATIVAS ---
    st.write("")
    st.markdown("**🎉 Fechas Festivas y Eventos Especiales**")
    with engine.connect() as conn:
        # Se extrae día, mes y anticipación
        df_fest = pd.read_sql(text("SELECT id, dia, mes, dias_anticipacion, nombre_evento, descripcion, activo FROM Festividades ORDER BY mes ASC, dia ASC"), conn)

    df_edit_fest = st.data_editor(
        df_fest,
        column_config={
            "id": None,
            "dia": st.column_config.NumberColumn("Día", min_value=1, max_value=31, required=True),
            "mes": st.column_config.NumberColumn("Mes", min_value=1, max_value=12, required=True),
            "dias_anticipacion": st.column_config.NumberColumn("Días Anticipación", min_value=0, required=True, help="Días antes del evento en que la IA empezará a usarlo"),
            "nombre_evento": st.column_config.TextColumn("Evento (ej: Halloween)", required=True),
            "descripcion": st.column_config.TextColumn("Instrucción IA"),
            "activo": st.column_config.CheckboxColumn("Activo")
        },
        num_rows="dynamic", hide_index=True, key="editor_fest", use_container_width=True
    )
    
    if st.button("💾 Guardar Fechas Festivas", type="primary"):
        with engine.begin() as conn_f:
            conn_f.execute(text("DELETE FROM Festividades"))
            for idx, row in df_edit_fest.iterrows():
                if pd.notna(row['dia']) and pd.notna(row['mes']) and pd.notna(row['nombre_evento']):
                    conn_f.execute(text("""
                        INSERT INTO Festividades (dia, mes, dias_anticipacion, nombre_evento, descripcion, activo) 
                        VALUES (:d, :m, :ant, :nom, :desc, :act)
                    """), {
                        "d": int(row['dia']), 
                        "m": int(row['mes']), 
                        "ant": int(row['dias_anticipacion']) if pd.notna(row['dias_anticipacion']) else 0,
                        "nom": row['nombre_evento'], 
                        "desc": row['descripcion'] if pd.notna(row['descripcion']) else "", 
                        "act": bool(row['activo'])
                    })
        st.success("✅ Calendario festivo actualizado.")

    st.write("")
    st.markdown("**📝 Descripciones de Subcategorías (Lectura IA)**")
    with engine.connect() as conn:
        df_desc = pd.read_sql(text("SELECT id, macro_categoria, subcategoria, descripcion_ia FROM Subcategorias_Sistema ORDER BY macro_categoria, subcategoria"), conn)
    if not df_desc.empty:
        df_edit_desc = st.data_editor(
            df_desc,
            column_config={
                "id": None, 
                "macro_categoria": st.column_config.TextColumn("Línea Mayor", disabled=True), 
                "subcategoria": st.column_config.TextColumn("Subcategoría", disabled=True), 
                "descripcion_ia": st.column_config.TextColumn("Enfoque/Beneficios para la IA")
            },
            hide_index=True, key="editor_desc", use_container_width=True
        )
        if st.button("💾 Guardar Descripciones", type="primary"):
            with engine.begin() as conn:
                for idx, row in df_edit_desc.iterrows():
                    conn.execute(text("UPDATE Subcategorias_Sistema SET descripcion_ia = :desc WHERE id = :id"), {
                        "desc": row['descripcion_ia'] if pd.notna(row['descripcion_ia']) else "", 
                        "id": row['id']
                    })
            st.success("✅ Descripciones guardadas.")
# ==============================================================================
# 👥 LÍMITES DIARIOS POR GRUPO (mensajes directos)
# ==============================================================================
def render_limites_por_grupo():
    st.markdown("**👥 Límites diarios por grupo**")
    st.caption(
        "Cuántos clientes de cada grupo puede contactar cada cuenta por día (el total diario de la cuenta es la suma "
        "de sus grupos activos). El bot reparte el día dando prioridad al grupo con menos avance respecto a su límite. "
        "G3 y G4 son los contactos fríos (nunca escribieron): mantenlos bajos para cuidar la cuenta ante Meta. "
        "Los grupos los recalcula el agente semanal cada domingo."
    )
    with engine.connect() as conn:
        df_lim = pd.read_sql(text("""
            SELECT l.grupo, l.nombre, l.activo, l.limite_principal, l.limite_default,
                   (SELECT COUNT(*) FROM bot_grupos bg WHERE bg.grupo = l.grupo) AS clientes
            FROM bot_grupos_limites l ORDER BY l.grupo
        """), conn)

    df_edit_lim = st.data_editor(
        df_lim,
        column_config={
            "grupo": st.column_config.NumberColumn("Grupo", disabled=True),
            "nombre": st.column_config.TextColumn("Nombre", disabled=True),
            "activo": st.column_config.CheckboxColumn("Activo"),
            "limite_principal": st.column_config.NumberColumn("Límite/día Principal", min_value=0, max_value=500, step=1),
            "limite_default": st.column_config.NumberColumn("Límite/día Lentes", min_value=0, max_value=500, step=1),
            "clientes": st.column_config.NumberColumn("Clientes en el grupo", disabled=True),
        },
        hide_index=True, key="editor_limites_grupo", use_container_width=True
    )
    if st.button("💾 Guardar Límites por Grupo", type="primary"):
        with engine.begin() as conn:
            for _, row in df_edit_lim.iterrows():
                conn.execute(text("""
                    UPDATE bot_grupos_limites
                    SET activo = :a, limite_principal = :lp, limite_default = :ld
                    WHERE grupo = :g
                """), {
                    "a": bool(row["activo"]),
                    "lp": int(row["limite_principal"]) if pd.notna(row["limite_principal"]) else 0,
                    "ld": int(row["limite_default"]) if pd.notna(row["limite_default"]) else 0,
                    "g": int(row["grupo"]),
                })
        st.success("✅ Límites por grupo guardados.")


# ==============================================================================
# 💬 2PESTAÑA: CONFIGURACIÓN DE MENSAJES
# ==============================================================================
def render_tab_mensajes(config):
    st.subheader("💬 Configuración de Mensajes Directos")
    
    with st.form("form_config_mensajes"):
        st.markdown("**🎲 Probabilidad de disparo por ejecución**")
        st.caption("El bot se ejecuta cada 30 min; en cada ejecución cada cuenta tira un dado y solo envía si cae dentro de este %.")
        c_p, c_l = st.columns(2)

        val_prob_pri = getattr(config, 'intervalo_mensajes_principal', config.intervalo_mensajes) if config else 100
        val_prob_pri = int(val_prob_pri) if str(val_prob_pri).isdigit() else 100
        nuevo_int_pri = c_p.number_input("📱 Principal (KM) %", min_value=0, max_value=100, value=val_prob_pri)

        val_prob_len = getattr(config, 'intervalo_mensajes_default', config.intervalo_mensajes) if config else 100
        val_prob_len = int(val_prob_len) if str(val_prob_len).isdigit() else 100
        nuevo_int_len = c_l.number_input("👓 Lentes %", min_value=0, max_value=100, value=val_prob_len)

        if st.form_submit_button("💾 Guardar Probabilidades por Cuenta", type="primary") and config:
            with engine.begin() as conn_w:
                conn_w.execute(text("""
                    UPDATE Configuracion_Campanas 
                    SET intervalo_mensajes_principal = :int_pri,
                        intervalo_mensajes_default = :int_len
                    WHERE id = :id
                """), {"int_pri": str(nuevo_int_pri), "int_len": str(nuevo_int_len), "id": config.id})
            st.toast("✅ Probabilidades por cuenta actualizadas.")
            st.rerun()

    st.divider()
    render_limites_por_grupo()

    st.divider()
    st.markdown("**🎯 Probabilidad de Envío por Subcategoría**")
    with engine.connect() as conn:
        df_prob_msg = pd.read_sql(text("SELECT id, macro_categoria, subcategoria, prob_msg_principal, prob_msg_default FROM Subcategorias_Sistema ORDER BY macro_categoria, subcategoria"), conn)
        
    if not df_prob_msg.empty:
        df_edit_msg = st.data_editor(
            df_prob_msg,
            column_config={"id": None, "macro_categoria": st.column_config.TextColumn("Línea Mayor", disabled=True), "subcategoria": st.column_config.TextColumn("Subcategoría", disabled=True), "prob_msg_principal": st.column_config.NumberColumn("Principal %", min_value=0, max_value=100, step=5), "prob_msg_default": st.column_config.NumberColumn("Lentes %", min_value=0, max_value=100, step=5)},
            hide_index=True, key="editor_prob_msg", use_container_width=True
        )
        
        # Validar si existe la función mostrar_indicador_suma antes de llamarla para evitar errores visuales
        try:
            mostrar_indicador_suma(df_edit_msg, 'prob_msg_principal', 'prob_msg_default')
        except NameError:
            pass 
        
        if st.button("💾 Guardar Probabilidades (Mensajes)", type="primary"):
            with engine.begin() as conn:
                for idx, row in df_edit_msg.iterrows():
                    conn.execute(text("UPDATE Subcategorias_Sistema SET prob_msg_principal = :p1, prob_msg_default = :p2 WHERE id = :id"), {"p1": row['prob_msg_principal'], "p2": row['prob_msg_default'], "id": row['id']})
            st.success("✅ Probabilidades guardadas.")

    st.divider()
    st.markdown("**🧠 Personalidad de IA para Mensajes**")
    val_dm = getattr(config, 'prompt_dm', "Eres un experto en ventas.")
    with st.form("form_prompt_dm"):
        p_dm = st.text_area("Instrucciones base para redactar DMs:", value=val_dm, height=120)
        if st.form_submit_button("💾 Guardar Personalidad DM", type="primary"):
            with engine.begin() as conn:
                conn.execute(text("UPDATE Configuracion_Campanas SET prompt_dm = :pdm"), {"pdm": p_dm})
            st.toast("✅ ¡Personalidad actualizada!")
            st.rerun()
# ==============================================================================
# 📱 PESTAÑA 3: ESTADOS
# ==============================================================================
def render_tab_estados(config):
    from views.campanas_videos import render_tab_videos
    try:
        render_tab_videos()
    except Exception as e:
        st.error(f"🎬 No se pudo cargar la sección de videos automáticos: {e}")
    st.divider()
    st.subheader("📱 Estados con foto (bot)")
    st.caption("Con los videos automáticos activos, los lentes van por video: Principal publica fotos solo de pelucas "
               "y Lentes no publica fotos (salvo que se marque lo contrario en Videos automáticos).")
    
    with st.form("form_config_estados"):
        val_actual_est = int(config.intervalo_estados) if config and str(config.intervalo_estados).isdigit() else 100
        nuevo_int_est = st.number_input("🎲 Probabilidad de Subida (Cada 30 min):", min_value=0, max_value=100, value=val_actual_est)

        if st.form_submit_button("💾 Guardar Tiempos de Estados", type="primary") and config:
            with engine.begin() as conn_w:
                conn_w.execute(text("UPDATE Configuracion_Campanas SET intervalo_estados = :int_est WHERE id = :id"), {"int_est": str(nuevo_int_est), "id": config.id})
            st.toast("✅ Frecuencia actualizada.")
            st.rerun()

    st.divider()
    st.markdown("**🎯 Probabilidad de Envío por Subcategoría**")
    with engine.connect() as conn:
        df_prob_est = pd.read_sql(text("SELECT id, macro_categoria, subcategoria, prob_est_principal, prob_est_default FROM Subcategorias_Sistema ORDER BY macro_categoria, subcategoria"), conn)
        
    if not df_prob_est.empty:
        df_edit_est = st.data_editor(
            df_prob_est,
            column_config={"id": None, "macro_categoria": st.column_config.TextColumn("Línea Mayor", disabled=True), "subcategoria": st.column_config.TextColumn("Subcategoría", disabled=True), "prob_est_principal": st.column_config.NumberColumn("Principal %", min_value=0, max_value=100, step=5), "prob_est_default": st.column_config.NumberColumn("Lentes %", min_value=0, max_value=100, step=5)},
            hide_index=True, key="editor_prob_est", use_container_width=True
        )
        mostrar_indicador_suma(df_edit_est, 'prob_est_principal', 'prob_est_default')
        
        if st.button("💾 Guardar Probabilidades (Estados)", type="primary"):
            with engine.begin() as conn:
                for idx, row in df_edit_est.iterrows():
                    conn.execute(text("UPDATE Subcategorias_Sistema SET prob_est_principal = :p1, prob_est_default = :p2 WHERE id = :id"), {"p1": row['prob_est_principal'], "p2": row['prob_est_default'], "id": row['id']})
            st.success("✅ Probabilidades guardadas.")

    st.divider()
    st.markdown("**🧠 Personalidad de IA para Estados**")
    val_estado = getattr(config, 'prompt_estado', "Eres un experto copywriter.")
    with st.form("form_prompt_estado"):
        p_estado = st.text_area("Instrucciones base para historias cortas:", value=val_estado, height=120)
        if st.form_submit_button("💾 Guardar Personalidad Estados", type="primary"):
            with engine.begin() as conn:
                conn.execute(text("UPDATE Configuracion_Campanas SET prompt_estado = :pe"), {"pe": p_estado})
            st.toast("✅ ¡Personalidad actualizada!")
            st.rerun()
# ==============================================================================
# 🎁 PESTAÑA 6: PROMOCIONES (packs de lentes, p. ej. Navidad)
# ==============================================================================
def render_plantillas_temporada():
    """Plantillas completas (promo + estilo web + página /promociones/ + videos y música) para cada temporada."""
    import promos
    import temporadas as tp
    st.subheader("🗂️ Plantillas de temporada")
    st.caption("Cada plantilla guarda junto todo lo que cambia en un evento: precios y textos de la promo, estilo y banner de la web, "
               "página /promociones/, y videos, música y texto de los estados. Al terminar el evento se vuelve solo a la Estándar.")
    lista = tp.listar()
    e = tp.estado()
    nombres = {p["clave"]: p["nombre"] for p in lista}
    if not lista:
        st.info("Todavía no hay plantillas.")
        return
    st.markdown(f"Activa ahora: **{nombres.get(e['activa'], e['activa'])}**")
    if e["pagina_pendiente"]:
        st.warning("La web no respondió bien en el último cambio. Se reintenta solo a las 5:35 am.")
    prog = e["programada"]
    if prog:
        c1, c2 = st.columns([3, 1])
        c1.info(f"📅 Programada: **{nombres.get(prog['clave'], prog['clave'])}** del {prog['desde']} al {prog['hasta']} (empieza a las 5:35 am).")
        if c2.button("Cancelar programación"):
            tp.cancelar_programada()
            st.rerun()

    def tras_cambio(res, msg):
        ok, det = res
        st.session_state.pop("promo_borrador", None)
        st.session_state["promo_ver"] = st.session_state.get("promo_ver", 0) + 1
        st.session_state["tp_aviso"] = (ok, msg if ok else f"Guardado en el panel, pero la web no respondió bien: {det}")
        st.rerun()

    aviso = st.session_state.pop("tp_aviso", None)
    if aviso:
        (st.success if aviso[0] else st.warning)(aviso[1])

    for p in lista:
        clave, pr, vid = p["clave"], p["datos"]["promo"], p["datos"]["videos"]
        with st.expander(("🟢 " if clave == e["activa"] else "") + p["nombre"]):
            packs = " · ".join(f"{x['n']} pares {promos.soles(x['precio'])}" for x in promos.packs_ordenados(pr)) if pr.get("activo") else ""
            st.markdown(f"- **Precios:** 1 par {promos.soles(pr['precio_base'])}" + (f" · {packs}" if packs else " (sin descuento)")
                        + f"\n- **Estilo de la web:** {promos.TEMAS.get(pr.get('tema', ''), pr.get('tema'))}"
                        + f"\n- **Videos:** {', '.join(vid.get('plantillas', []))} · **Estados:** {vid.get('texto_estado', '')}"
                        + f"\n- **Página /promociones/:** {tp._rellenar((p['datos'].get('pagina') or {}).get('titulo', '—'), pr)}")
            if p["datos"].get("notas"):
                st.info(p["datos"]["notas"])
            if clave == tp.ESTANDAR:
                if clave != e["activa"] and st.button("↩️ Volver a la Estándar ahora", key="tp_std"):
                    tras_cambio(tp.aplicar(clave), "✅ Plantilla Estándar puesta en el panel y en la web.")
            else:
                d0, h0 = tp.fechas_sugeridas(p)
                c1, c2, c3 = st.columns([1, 1, 1.4], vertical_alignment="bottom")
                d1 = c1.date_input("Desde", d0, key=f"tp_d_{clave}")
                h1 = c2.date_input("Hasta (inclusive)", h0, key=f"tp_h_{clave}")
                if c3.button("🚀 Usar o programar", key=f"tp_usar_{clave}", type="primary", disabled=clave == e["activa"],
                             help="Si la fecha de inicio ya llegó se aplica al momento; si no, queda programada."):
                    try:
                        res = tp.programar(clave, d1, h1)
                    except ValueError as err:
                        st.error(str(err))
                    else:
                        tras_cambio(res, f"✅ {p['nombre']}: del {d1:%d/%m/%Y} al {h1:%d/%m/%Y}.")
            c1, c2, c3 = st.columns(3)
            if clave == e["activa"] and c1.button("💾 Guardar en ella lo que hay ahora", key=f"tp_act_{clave}",
                                                  help="Copia a la plantilla la promo y los videos configurados en este momento."):
                tp.actualizar_desde_vivo(clave)
                st.toast("✅ Plantilla actualizada")
                st.rerun()
            c2.download_button("⬇️ Descargar (JSON)", json.dumps(p["datos"], ensure_ascii=False, indent=2), key=f"tp_dl_{clave}",
                               file_name=f"plantilla_{clave}.json", mime="application/json")
            if clave not in (tp.ESTANDAR, e["activa"], (prog or {}).get("clave")) and c3.button("🗑️ Borrar plantilla", key=f"tp_del_{clave}"):
                tp.borrar(clave)
                st.rerun()

    with st.form("form_tp_nueva", clear_on_submit=True):
        c1, c2 = st.columns([3, 1], vertical_alignment="bottom")
        nuevo = c1.text_input("Guardar lo que hay ahora como plantilla nueva", placeholder="Ej.: San Valentín")
        if c2.form_submit_button("➕ Crear"):
            try:
                tp.crear_desde_vivo(nuevo)
            except ValueError as err:
                st.error(str(err))
            else:
                st.rerun()


def render_tab_promociones():
    import promos
    render_plantillas_temporada()
    st.divider()
    st.subheader("🎁 Promoción de packs de lentes")
    borrador = st.session_state.get("promo_borrador")
    d = dict(promos.DEFECTO, **borrador) if borrador else promos.leer_promo()
    ver = st.session_state.get("promo_ver", 0)
    if borrador:
        st.warning("📂 Cargaste una promo guardada en el formulario. Revísala y pulsa **Guardar y publicar** "
                   "para aplicarla (todavía no cambió nada en la web).")
        if st.button("Descartar y volver a la promo actual"):
            st.session_state.pop("promo_borrador", None)
            st.session_state["promo_ver"] = ver + 1
            st.rerun()
    est = "🟢 Vigente hoy" if promos.vigente(d) else "⚪ No vigente hoy (apagada o fuera de fechas)"
    st.caption(f"{est}. Aplica a lentes naturales y de fantasía cuyo precio no pase del precio base. "
               "En la web el descuento se aplica solo en el carrito; los mensajes, estados y posts la mencionan si el producto entra.")

    with st.form("form_promo"):
        c1, c2, c3 = st.columns([2, 1, 1])
        nombre = c1.text_input("Nombre de la promo", d.get("nombre", ""))
        desde = c2.date_input("Desde", datetime.date.fromisoformat(d["desde"]) if d.get("desde") else None)
        hasta = c3.date_input("Hasta (inclusive)", datetime.date.fromisoformat(d["hasta"]) if d.get("hasta") else None)
        activo = st.toggle("Promo activa", value=bool(d.get("activo")))

        st.markdown("**Precios**")
        packs = promos.packs_ordenados(d)
        p2 = next((p["precio"] for p in packs if p["n"] == 2), 0.0)
        p3 = next((p["precio"] for p in packs if p["n"] == 3), 0.0)
        c1, c2, c3 = st.columns(3)
        base = c1.number_input("1 par (precio base, S/)", min_value=1.0, value=float(d.get("precio_base", 55)), step=1.0)
        n2 = c2.number_input("2 pares (S/, 0 = sin pack)", min_value=0.0, value=float(p2), step=1.0)
        n3 = c3.number_input("3 pares (S/, 0 = sin pack)", min_value=0.0, value=float(p3), step=1.0)

        st.markdown("**Textos**")
        regalo = st.text_input("Regalo", d.get("regalo", ""))
        envio = st.text_input("Envío y pago (solo para mensajes)", d.get("envio", ""))
        barra = st.text_input("Barra superior de la web (vacío = no cambiarla)", d.get("barra", ""))
        frase_ia = st.text_area("Frase de la promo para mensajes, estados y posts (vacío = automática)",
                                d.get("frase_ia", ""), height=90,
                                help="La IA la usa con estos precios exactos. Si la dejas vacía se arma sola con los datos de arriba.")

        st.markdown("**Dónde usarla**")
        c1, c2, c3 = st.columns(3)
        u_msg = c1.checkbox("💬 Mensajes", value=d.get("usar_mensajes", True))
        u_est = c2.checkbox("📱 Estados", value=d.get("usar_estados", True))
        u_fb = c3.checkbox("📘 Facebook / Instagram", value=d.get("usar_facebook", True))

        st.markdown("**🎨 Estilo de la web mientras la promo esté vigente**")
        st.caption("Se aplica a todo kmlentes.pe solo entre las fechas de arriba (y con la promo activa). "
                   "Al terminar, la web vuelve sola a su estilo normal y la portada recupera su imagen de siempre.")
        temas = list(promos.TEMAS)
        c1, c2, c3 = st.columns([2, 1, 1])
        tema = c1.selectbox("Tema", temas, index=temas.index(d.get("tema", "")) if d.get("tema", "") in temas else 0,
                            format_func=promos.TEMAS.get)
        nieve = c2.checkbox("❄️ Nieve cayendo", value=bool(d.get("tema_nieve", True)))
        imgs_tema = c3.checkbox("🖼️ Fichas de categoría del tema", value=bool(d.get("tema_imagenes", True)),
                                help="Cambia las imágenes de Naturales, Fantasía, colores y marcas por su versión del tema "
                                     "(ya guardadas en la web). Al apagar el tema vuelven las normales.")
        banner = st.text_input("Banner de la portada (URL de la imagen; vacío = dejar la imagen normal)", d.get("banner", ""),
                               help="Sube la imagen a la biblioteca de medios de WordPress y pega aquí su URL.")
        c1, c2, c3, c4 = st.columns([3, 2, 1, 1])
        banner_alt = c1.text_input("Texto alternativo del banner (SEO)", d.get("banner_alt", ""))
        banner_enlace = c2.text_input("Enlace al hacer clic", d.get("banner_enlace", "/promociones/"))
        banner_w = c3.number_input("Ancho px", min_value=0, value=int(d.get("banner_w") or 0), step=1)
        banner_h = c4.number_input("Alto px", min_value=0, value=int(d.get("banner_h") or 0), step=1)

        st.markdown("**Registro sanitario por marca** (solo marcas con número confirmado en el empaque)")
        rs_df = pd.DataFrame([{"marca": k, "texto": v} for k, v in (d.get("registro_sanitario") or {}).items()] or [{"marca": "", "texto": ""}])
        rs_ed = st.data_editor(rs_df, num_rows="dynamic", hide_index=True, use_container_width=True, key=f"promo_rs_{ver}",
                               column_config={"marca": "Marca (como en el panel)", "texto": "Texto (ej. R.S. DM23897E …)"})

        guardar = st.form_submit_button("💾 Guardar y publicar en la web", type="primary")

    if guardar:
        if desde and hasta and hasta < desde:
            st.error("La fecha 'Hasta' es anterior a 'Desde'.")
            return
        nuevos = [{"n": 2, "precio": n2}, {"n": 3, "precio": n3}]
        d.update({
            "activo": activo, "nombre": nombre.strip() or "Promo",
            "desde": desde.isoformat() if desde else "", "hasta": hasta.isoformat() if hasta else "",
            "precio_base": base, "packs": [p for p in nuevos if p["precio"] > 0],
            "regalo": regalo.strip(), "envio": envio.strip(), "barra": barra.strip(), "frase_ia": frase_ia.strip(),
            "usar_mensajes": u_msg, "usar_estados": u_est, "usar_facebook": u_fb,
            "tema": tema, "tema_nieve": nieve, "tema_imagenes": imgs_tema, "banner": banner.strip(), "banner_alt": banner_alt.strip(),
            "banner_enlace": banner_enlace.strip(), "banner_w": int(banner_w), "banner_h": int(banner_h),
            "registro_sanitario": {str(r["marca"]).strip(): str(r["texto"]).strip() for _, r in rs_ed.iterrows()
                                   if str(r["marca"] or "").strip() and str(r["texto"] or "").strip()},
        })
        promos.guardar_promo(d)
        promos.registrar_historial(d, "Cargada de una promo guardada" if borrador else "")
        st.session_state.pop("promo_borrador", None)
        ok, det = promos.publicar_en_web(d)
        if ok:
            st.success("✅ Guardado en el panel (y en el historial) y publicado en kmlentes.pe.")
        else:
            st.warning(f"Guardado en el panel y en el historial, pero la web no respondió bien: {det}")

    st.divider()
    st.markdown("**Vista previa de la frase que usará la IA**")
    st.info(promos.frase(promos.leer_promo()))

    render_historial_promos(promos)


def render_historial_promos(promos):
    """Promos guardadas: cada 'Guardar y publicar' deja una copia completa para reutilizarla."""
    st.divider()
    st.markdown("**📚 Promos guardadas**")
    st.caption("Cada vez que guardas queda una copia con todos los datos (precios, textos, estilo, banner…). "
               "Cárgala en el formulario para repetirla, por ejemplo la Navidad del próximo año.")
    hist = promos.listar_historial()
    if not hist:
        st.info("Todavía no hay promos guardadas.")
        return
    tabla = pd.DataFrame([{
        "Guardada": h["guardado_en"].strftime("%d/%m/%Y %H:%M") if h["guardado_en"] else "",
        "Promo": h["nombre"], "Desde": h["desde"], "Hasta": h["hasta"],
        "Precios": " · ".join([f"1 par {promos.soles(h['datos'].get('precio_base', 0))}"]
                              + [f"{p['n']} pares {promos.soles(p['precio'])}" for p in promos.packs_ordenados(h["datos"])]),
        "Tema": promos.TEMAS.get(h["datos"].get("tema", ""), h["datos"].get("tema", "")),
        "Nota": h.get("nota") or "",
    } for h in hist])
    st.dataframe(tabla, hide_index=True, use_container_width=True)

    opciones = {h["id"]: f"{h['nombre']} ({h['desde']} → {h['hasta']}) · guardada "
                         f"{h['guardado_en'].strftime('%d/%m/%Y %H:%M') if h['guardado_en'] else ''}" for h in hist}
    sel = st.selectbox("Promo", list(opciones), format_func=opciones.get, key="promo_hist_sel")
    h = next(x for x in hist if x["id"] == sel)
    c1, c2, c3, c4 = st.columns(4)
    if c1.button("📅 Cargar para el próximo año", type="primary", help="Mismos datos con las fechas corridas un año"):
        st.session_state["promo_borrador"] = promos.mover_anios(h["datos"], 1)
        st.session_state["promo_ver"] = st.session_state.get("promo_ver", 0) + 1
        st.rerun()
    if c2.button("📂 Cargar con las mismas fechas"):
        st.session_state["promo_borrador"] = h["datos"]
        st.session_state["promo_ver"] = st.session_state.get("promo_ver", 0) + 1
        st.rerun()
    c3.download_button("⬇️ Descargar (JSON)", json.dumps(h["datos"], ensure_ascii=False, indent=2),
                       file_name=f"promo_{(h['nombre'] or 'promo').replace(' ', '_')}_{h['desde']}.json",
                       mime="application/json")
    if c4.button("🗑️ Borrar del historial"):
        promos.borrar_historial(sel)
        st.rerun()

# ==============================================================================
# 📘 PESTAÑA 4: FACEBOOK
# ==============================================================================
def estimar_posts_fb(prob, config):
    """Texto con cuántas publicaciones salen al día con esa probabilidad, según el horario de trabajo del bot.
    El bot corre cada 30 min (cron :00 y :30) y solo publica dentro de hora_inicio–hora_fin."""
    from math import comb
    ini = getattr(config, 'hora_inicio', None) or datetime.time(9, 0)
    fin = getattr(config, 'hora_fin', None) or datetime.time(20, 0)
    minutos = (fin.hour * 60 + fin.minute) - (ini.hour * 60 + ini.minute)
    if minutos <= 0:
        minutos += 24 * 60
    # el turno de la hora límite no cuenta: el bot espera unos minutos al arrancar y ya queda fuera de horario
    a = ini.hour * 60 + ini.minute
    turnos = sum(1 for m in range(0, 48 * 60, 30) if a <= m < a + minutos)
    p = max(0, min(100, int(prob))) / 100
    media = turnos * p
    # rango típico (80 % de los días) con la distribución binomial
    acum, bajo, alto = 0.0, None, None
    for k in range(turnos + 1):
        acum += comb(turnos, k) * p ** k * (1 - p) ** (turnos - k)
        if bajo is None and acum >= .10:
            bajo = k
        if alto is None and acum >= .90:
            alto = k
            break
    cero = (1 - p) ** turnos * 100
    if p == 0:
        return (f"📊 Con **0 %** el dado nunca sale: solo se publicará la forzada, una cada 12 h sin publicar "
                f"(entre {ini:%H:%M} y {fin:%H:%M}).")
    txt = (f"📊 Con **{int(prob)} %** saldrán en promedio **≈ {str(round(media, 1)).replace('.', ',')} publicaciones por día** "
           f"({turnos} revisiones del bot entre {ini:%H:%M} y {fin:%H:%M}). "
           f"La mayoría de los días: **entre {bajo} y {alto}**.")
    if 0 < p < 1 and cero >= 1:
        txt += f" Sin el mínimo, {cero:.0f} % de los días no saldría ninguna."
    txt += (" Además, si pasan 12 h sin publicar se fuerza una. Cada publicación sale en su página "
            "(Lentes o Pelucat) y en K&M Ventas Virtuales, en Facebook e Instagram.")
    return txt


def render_tab_facebook(config):
    st.subheader("📘 Configuración Multi-Página de Facebook")
    # Sin st.form: así el cálculo de publicaciones por día se actualiza apenas se cambia la probabilidad.
    with st.container(border=True):
        c_activo, c_freq = st.columns([1, 2])
        nuevo_fb_activo = c_activo.toggle("Activar Auto-Publicación FB", value=bool(getattr(config, 'fb_activo', False)))
        val_actual_fb = int(getattr(config, 'intervalo_fb', '100')) if str(getattr(config, 'intervalo_fb', '100')).isdigit() else 100
        nuevo_int_fb = c_freq.number_input("🎲 Probabilidad de Posteo FB (Cada 30 min):", min_value=0, max_value=100, value=val_actual_fb)
        st.info(estimar_posts_fb(nuevo_int_fb, config))

        # Se han retirado los campos de Webhook ya que ahora operan globalmente desde el .env

        if st.button("💾 Guardar Configuración", type="primary", key="fb_guardar") and config:
            with engine.begin() as conn_w:
                # 🛠️ CORRECCIÓN: Se retiraron las columnas de webhook_fb_... del UPDATE
                conn_w.execute(text("""
                    UPDATE Configuracion_Campanas 
                    SET fb_activo = :act, intervalo_fb = :int_fb
                    WHERE id = :id
                """), {"act": nuevo_fb_activo, "int_fb": str(nuevo_int_fb), "id": config.id})
            st.toast("✅ Configuración FB actualizada.")
            st.rerun()

    st.divider()
    st.markdown("**🎯 Probabilidad de Envío por Página de Facebook**")
    with engine.connect() as conn:
        df_prob_fb = pd.read_sql(text("SELECT id, macro_categoria, subcategoria, prob_fb_general, prob_fb_pelucas, prob_fb_lentes FROM Subcategorias_Sistema ORDER BY macro_categoria, subcategoria"), conn)
        
    if not df_prob_fb.empty:
        df_edit_fb = st.data_editor(
            df_prob_fb,
            column_config={"id": None, "macro_categoria": st.column_config.TextColumn("Línea Mayor", disabled=True), "subcategoria": st.column_config.TextColumn("Subcategoría", disabled=True), "prob_fb_general": st.column_config.NumberColumn("FB General %", min_value=0, max_value=100, step=5), "prob_fb_pelucas": st.column_config.NumberColumn("FB Pelucas %", min_value=0, max_value=100, step=5), "prob_fb_lentes": st.column_config.NumberColumn("FB Lentes %", min_value=0, max_value=100, step=5)},
            hide_index=True, key="editor_prob_fb", use_container_width=True
        )
        
        try:
            mostrar_indicador_suma_fb(df_edit_fb, 'prob_fb_general', 'prob_fb_pelucas', 'prob_fb_lentes')
        except NameError:
            pass
        
        if st.button("💾 Guardar Probabilidades (Facebook)", type="primary"):
            with engine.begin() as conn:
                for idx, row in df_edit_fb.iterrows():
                    conn.execute(text("UPDATE Subcategorias_Sistema SET prob_fb_general = :p1, prob_fb_pelucas = :p2, prob_fb_lentes = :p3 WHERE id = :id"), {"p1": row['prob_fb_general'], "p2": row['prob_fb_pelucas'], "p3": row['prob_fb_lentes'], "id": row['id']})
            st.success("✅ Probabilidades de FB guardadas.")

    st.divider()
    st.markdown("**🧠 Personalidad de IA para Facebook**")
    val_fb_prompt = getattr(config, 'prompt_fb', "Eres un experto en redes sociales.")
    with st.form("form_prompt_fb"):
        p_fb = st.text_area("Instrucciones base para posts de Facebook:", value=val_fb_prompt, height=120)
        if st.form_submit_button("💾 Guardar Personalidad Facebook", type="primary"):
            with engine.begin() as conn:
                conn.execute(text("UPDATE Configuracion_Campanas SET prompt_fb = :pfb"), {"pfb": p_fb})
            st.toast("✅ ¡Personalidad FB actualizada!")
            st.rerun()
# ==============================================================================
# 🧟 PESTAÑA 5: ZOMBIES
# ==============================================================================
def render_tab_zombies(config):
    st.subheader("🧟 Configuración de Reactivación Zombie")
    
    # --- 1. CONFIGURACIÓN DE NIVELES ZOMBIE ---
    with st.form("form_config_zombies"):
        st.markdown("**⚙️ Límites y Probabilidades por Nivel**")
        st.caption(
            "Un cliente queda como Zombie cuando su primer mensaje es una frase clave (tabla de abajo). El nivel lo "
            "decide la antigüedad en días calendario y las ventanas no se cruzan; si vuelve a enviar la frase, reinicia "
            f"en Lvl 1, y si escribe texto propio o multimedia deja de ser zombie. Desde el día {ZOMBIE_DIA_SALIDA} sale solo. "
            "«Límite diario» = máximo de mensajes por cliente al día en ese nivel; «Probabilidad» = dado en cada ejecución (cada 30 min)."
        )
        
        c1, c2, c3 = st.columns(3)
        
        with c1:
            st.markdown(f"**Lvl 1 · {ZOMBIE_VENTANAS[1]}**")
            m_z1 = st.number_input("Límite Diario Lvl 1", min_value=0, value=getattr(config, 'max_zombies_lvl1', 10))
            p_z1 = st.number_input("Probabilidad Lvl 1 (%)", min_value=0, max_value=100, value=getattr(config, 'prob_zombie_lvl1', 10))
            
        with c2:
            st.markdown(f"**Lvl 2 · {ZOMBIE_VENTANAS[2]}**")
            m_z2 = st.number_input("Límite Diario Lvl 2", min_value=0, value=getattr(config, 'max_zombies_lvl2', 10))
            p_z2 = st.number_input("Probabilidad Lvl 2 (%)", min_value=0, max_value=100, value=getattr(config, 'prob_zombie_lvl2', 20))
            
        with c3:
            st.markdown(f"**Lvl 3 · {ZOMBIE_VENTANAS[3]}**")
            m_z3 = st.number_input("Límite Diario Lvl 3", min_value=0, value=getattr(config, 'max_zombies_lvl3', 10))
            p_z3 = st.number_input("Probabilidad Lvl 3 (%)", min_value=0, max_value=100, value=getattr(config, 'prob_zombie_lvl3', 30))
            
        if st.form_submit_button("💾 Guardar Parámetros Zombie", type="primary") and config:
            with engine.begin() as conn_w:
                conn_w.execute(text("""
                    UPDATE Configuracion_Campanas 
                    SET max_zombies_lvl1 = :m1, prob_zombie_lvl1 = :p1,
                        max_zombies_lvl2 = :m2, prob_zombie_lvl2 = :p2,
                        max_zombies_lvl3 = :m3, prob_zombie_lvl3 = :p3
                    WHERE id = :id
                """), {"m1": m_z1, "p1": p_z1, "m2": m_z2, "p2": p_z2, "m3": m_z3, "p3": p_z3, "id": config.id})
            st.toast("✅ Parámetros Zombie actualizados.")
            st.rerun()

    st.divider()

    # --- 2. PROBABILIDADES POR SUBCATEGORÍA ---
    st.markdown("**🎯 Probabilidad de Envío por Subcategoría (Zombies)**")
    with engine.connect() as conn:
        df_prob_zom = pd.read_sql(text("SELECT id, macro_categoria, subcategoria, prob_zombie_principal, prob_zombie_default FROM Subcategorias_Sistema ORDER BY macro_categoria, subcategoria"), conn)
    
    if not df_prob_zom.empty:
        df_edit_zom = st.data_editor(
            df_prob_zom,
            column_config={
                "id": None, 
                "macro_categoria": st.column_config.TextColumn("Línea Mayor", disabled=True), 
                "subcategoria": st.column_config.TextColumn("Subcategoría", disabled=True), 
                "prob_zombie_principal": st.column_config.NumberColumn("Principal %", min_value=0, max_value=100, step=5), 
                "prob_zombie_default": st.column_config.NumberColumn("Lentes %", min_value=0, max_value=100, step=5)
            },
            hide_index=True, key="editor_prob_zom", use_container_width=True
        )
        
        try:
            mostrar_indicador_suma(df_edit_zom, 'prob_zombie_principal', 'prob_zombie_default')
        except NameError:
            pass 
        
        if st.button("💾 Guardar Probabilidades (Zombies)", type="primary"):
            with engine.begin() as conn:
                for idx, row in df_edit_zom.iterrows():
                    conn.execute(text("""
                        UPDATE Subcategorias_Sistema 
                        SET prob_zombie_principal = :p1, prob_zombie_default = :p2 
                        WHERE id = :id
                    """), {"p1": row['prob_zombie_principal'], "p2": row['prob_zombie_default'], "id": row['id']})
            st.success("✅ Probabilidades Zombie guardadas.")

    st.divider()

    # --- 3. PERSONALIDAD DE IA ZOMBIE ---
    st.markdown("**🧠 Personalidad de IA para Reactivación Zombie**")
    val_zom = getattr(config, 'prompt_zombie', "Eres un asesor empático intentando reactivar a un cliente que dejó de responder. Sé cálido y no seas insistente.")
    with st.form("form_prompt_zombie"):
        p_zom = st.text_area("Instrucciones base para redactar mensajes a Zombies:", value=val_zom, height=120)
        if st.form_submit_button("💾 Guardar Personalidad Zombie", type="primary"):
            with engine.begin() as conn:
                conn.execute(text("UPDATE Configuracion_Campanas SET prompt_zombie = :pz"), {"pz": p_zom})
            st.toast("✅ ¡Personalidad Zombie actualizada!")
            st.rerun()
            
    st.divider()

    # --- 4. RESPUESTAS AUTOMÁTICAS (FRASES CLAVE) ---
    st.markdown("**📝 Frases Clave y Respuestas Automáticas (Webhooks)**")
    st.caption("Añade, edita o elimina las frases que catalogarán a un cliente como Zombie. El webhook leerá estas reglas en vivo. "
               "La respuesta rápida acepta {promo}, {packs}, {precio}, {hasta} y {regalo}: se llenan con la promoción vigente.")
    
    with engine.connect() as conn:
        df_resp = pd.read_sql(text("SELECT id, frase_clave, respuesta_nivel_1, respuesta_nivel_2 FROM respuestas_automaticas ORDER BY id"), conn)
    
    df_edit_resp = st.data_editor(
        df_resp,
        column_config={
            "id": None,
            "frase_clave": st.column_config.TextColumn("Frase Clave (Activador)", required=True),
            "respuesta_nivel_1": st.column_config.TextColumn("Respuesta Rápida 30s (Obligatorio)"),
            "respuesta_nivel_2": st.column_config.TextColumn("Respuesta Extra (Opcional)")
        },
        num_rows="dynamic", hide_index=True, key="editor_resp_auto", use_container_width=True
    )
    
    if st.button("💾 Guardar Respuestas Automáticas", type="primary"):
        with engine.begin() as conn_r:
            # Borramos y re-insertamos para soportar la creación/eliminación dinámica desde Streamlit
            conn_r.execute(text("DELETE FROM respuestas_automaticas"))
            for idx, row in df_edit_resp.iterrows():
                if pd.notna(row['frase_clave']) and str(row['frase_clave']).strip() != "":
                    conn_r.execute(text("""
                        INSERT INTO respuestas_automaticas (frase_clave, respuesta_nivel_1, respuesta_nivel_2)
                        VALUES (:f, :r1, :r2)
                    """), {
                        "f": str(row['frase_clave']).strip().lower(), # Forzamos minúsculas para el Webhook
                        "r1": str(row['respuesta_nivel_1']) if pd.notna(row['respuesta_nivel_1']) else "",
                        "r2": str(row['respuesta_nivel_2']) if pd.notna(row['respuesta_nivel_2']) else ""
                    })
        st.success("✅ Frases y respuestas actualizadas correctamente.")

# ==============================================================================
# 🚀 ORQUESTADOR PRINCIPAL DE LA VISTA
# ==============================================================================
def render_campanas():
    st.title("🎯 Gestión de Campañas y Automatizaciones")
    
    # 1. LECTURA ÚNICA GLOBAL DE LA CONFIGURACIÓN BASE
    with engine.begin() as conn:
        asegurar_esquema(conn)  # columna mensajes.origen_bot y tabla bot_grupos_limites
    with engine.connect() as conn:
        config = conn.execute(text("SELECT * FROM Configuracion_Campanas LIMIT 1")).fetchone()

    # 2. RENDERIZADO MODULAR DE PESTAÑAS
    tab_general, tab_mensajes, tab_estados, tab_fb, tab_zombies, tab_promos, tab_tiktok, tab_respuestas = st.tabs([
        "📊 1. General", 
        "💬 2. Mensajes", 
        "📱 3. Estados",
        "📘 4. Facebook",
        "🧟 5. Zombies",
        "🎁 6. Promociones",
        "🎵 7. TikTok",
        "⚡ 8. Respuestas"
    ])

    with tab_general:
        render_tab_general(config)

    with tab_mensajes:
        render_tab_mensajes(config)

    with tab_estados:
        render_tab_estados(config)

    with tab_fb:
        render_tab_facebook(config)
        
    with tab_zombies:
        render_tab_zombies(config)

    with tab_promos:
        render_tab_promociones()

    with tab_tiktok:
        try:
            from views.campanas_tiktok import render_tab_tiktok
            render_tab_tiktok()
        except Exception as e:
            st.error(f"🎵 No se pudo cargar TikTok: {e}")

    with tab_respuestas:
        try:
            from views.respuestas_view import render_tab_respuestas
            render_tab_respuestas()
        except Exception as e:
            st.error(f"⚡ No se pudieron cargar las respuestas: {e}")