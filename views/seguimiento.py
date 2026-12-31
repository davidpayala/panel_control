import streamlit as st
import pandas as pd
import time
from sqlalchemy import text
from database import engine
from datetime import datetime, timedelta
import envios_moto
import eservice_salida
import estado_cliente
import fecha_entrega

class _FilaEnvio:
    """Fila de pandas → objeto con los campos de envios_moto (para envios_moto.resumen_texto)."""
    def __init__(self, row):
        g = lambda k: row.get(k) if pd.notna(row.get(k)) else None
        self.courier, self.estado, self.envio_paga = g('courier'), g('estado_envio'), g('envio_paga')
        self.costo_servicio = g('costo_servicio')
        self.costo_real, self.cobrado_cliente = g('costo_real'), g('cobrado_cliente')
        f = g('fecha_programada')
        self.fecha_programada = pd.to_datetime(f).date() if f is not None else None


# Lista de respaldo por seguridad si la base de datos está vacía
ESTADOS_FALLBACK = [
    "Sin empezar", "Responder duda", "Interesado en venta", "Venta - Reservado", "Proveedor nacional", 
    "Proveedor internacional", "Venta motorizado", "Venta agencia", "Venta express moto", 
    "En camino moto", "En camino agencia", "Contraentrega agencia", "Pendiente agradecer", "Problema post"
]

def _form_agencia(prefijo, row, todos_los_estados, guardar, boton):
    """Edición de un envío por agencia (fuera de st.form para que al elegir Shalom aparezcan sus agencias)."""
    from views import agencia_shalom
    v = lambda c: row[c] if c in row and pd.notna(row[c]) else ""
    with st.container(border=True):
        c1, c2, c3 = st.columns(3)
        n_nom = c1.text_input("Recibe", v('nombre_receptor'), key=f"{prefijo}_nom")
        n_dni = c2.text_input("DNI", v('dni_receptor'), key=f"{prefijo}_dni")
        n_tel = c3.text_input("Telf", v('telefono_receptor'), key=f"{prefijo}_tel")
        ag = agencia_shalom.editor_agencia(prefijo, v('agencia_nombre'), v('sede_entrega'), v('shalom_destino') or None)
        n_obs = st.text_input("Observación Extra", v('observacion'), key=f"{prefijo}_obs")
        col_st, col_btn = st.columns([2, 1])
        idx_estado = todos_los_estados.index(row['estado']) if row['estado'] in todos_los_estados else 0
        nuevo_estado = col_st.selectbox("Mover a Estado:", todos_los_estados, index=idx_estado, key=f"est_{prefijo}")
        if col_btn.button(boton, key=f"{prefijo}_guardar", type="primary", use_container_width=True):
            if ag["falta"]:
                st.error(f"Agencia: {ag['falta']}.")
                return
            guardar(int(row['id_direccion']), row['id_cliente'], {
                "nombre_receptor": n_nom, "dni_receptor": n_dni, "telefono_receptor": n_tel,
                "agencia_nombre": ag["agencia_nombre"], "sede_entrega": ag["sede_entrega"], "shalom_destino": ag["shalom_destino"],
                "observacion": n_obs, "tipo_envio": "AGENCIA", "nuevo_estado": nuevo_estado})


def _olvidar_listas():
    """El texto de «Generar lista para mañana» ya generado lleva el cobro anterior: se quita para que se genere de nuevo."""
    for k in [k for k in st.session_state if str(k).startswith("texto_ruta_")]:
        del st.session_state[k]


def _manana():
    return (datetime.now() - timedelta(hours=5) + timedelta(days=1)).date()


def _cobros_actuales(ids_venta):
    """{id_venta: saldo por cobrar} leído ahora de la base (la tabla en pantalla puede tener horas)."""
    with engine.connect() as conn:
        return {r.id_venta: float(r.pendiente_pago or 0) for r in conn.execute(
            text("SELECT id_venta, NULLIF(TRIM(pendiente_pago), '')::numeric AS pendiente_pago FROM Ventas WHERE id_venta = ANY(:i)"),
            {"i": [int(v) for v in ids_venta]})}


def _enviar_lista_eservice(pref):
    """Botón «Enviar al grupo de E-service» (callback: corre entero antes de redibujar, así un doble clic no la manda dos veces)."""
    import eservice
    import grupos_wsp
    texto, meta = st.session_state.get(f"texto_ruta_{pref}"), st.session_state.get(f"texto_ruta_meta_{pref}")
    if not texto or not meta or meta.get("enviada"):
        return
    try:
        if meta["fecha"] != _manana():
            meta["error"] = "La lista es de otro día: genérala de nuevo."
            return
        if _cobros_actuales(meta["cobros"]) != meta["cobros"]:
            meta["error"] = "El monto por cobrar de algún pedido cambió después de generar la lista: genérala de nuevo."
            return
        with engine.connect() as conn:
            gid = eservice.grupo_id(conn, eservice.NOMBRE_GRUPO) or '120363214414129932@g.us'
        ok, err = grupos_wsp.enviar_texto_grupo(gid, texto, "principal")
    except Exception as e:
        ok, err = False, str(e)
    if ok:
        meta["enviada"] = datetime.now()
        meta.pop("error", None)
    else:
        meta["error"] = f"WhatsApp no confirmó el envío ({str(err)[:150]}). Mira el grupo antes de reintentar, por si llegó."


def panel_lista_eservice(pref):
    """Lista generada: texto para copiar y botón para mandarla al grupo de E-service."""
    texto, meta = st.session_state.get(f"texto_ruta_{pref}"), st.session_state.get(f"texto_ruta_meta_{pref}")
    if not texto or not meta:
        return
    st.code(texto, language=None)
    for a in meta["avisos"]:
        st.warning(a)
    if meta.get("error"):
        st.error(meta["error"])
    if meta.get("enviada"):
        st.success(f"✅ Enviada al grupo de E-service a las {meta['enviada']:%H:%M}.")
        return
    confirmado = True
    try:
        ya = eservice_salida.lista(meta["fecha"])[0]
        repetidos = [ya[t]["recibe"] or t for t in meta["telefonos"] if t in ya]
    except Exception as e:
        repetidos = []
        st.warning(f"No se pudo revisar si ya se había enviado: {e}")
    if repetidos:
        st.warning(f"Ya se informó al grupo para el {meta['fecha']:%d-%m}: {', '.join(repetidos)}.")
        confirmado = st.checkbox("Enviar de todos modos (p. ej. para corregir un monto; vale la última versión)", key=f"reenviar_{pref}")
    st.button("📤 Enviar al grupo de E-service", type="primary", key=f"enviar_lista_{pref}", disabled=not confirmado,
              on_click=_enviar_lista_eservice, args=(pref,), help="Sale por la línea principal (KM).")


def panel_pago(row, pref):
    """Corregir lo que el cliente pagó de su última venta (p. ej. se registró «pagó todo» y paga al recibir)."""
    if pd.isna(row.get('id_venta')):
        return
    id_venta = int(row['id_venta'])
    total = float(row['total_venta']) if pd.notna(row['total_venta']) else 0.0
    antes = row['pendiente_pago'] if pd.notna(row['pendiente_pago']) else None
    pend = float(antes or 0)
    if total <= 0:
        return

    def guardar(nuevo):
        with engine.begin() as conn:       # solo si nadie lo cambió desde que se cargó la lista (p. ej. un Yape que llegó)
            n = conn.execute(text("""UPDATE Ventas SET pendiente_pago = :n
                WHERE id_venta = :v AND NOT COALESCE(anulado, FALSE) AND pendiente_pago IS NOT DISTINCT FROM CAST(:a AS varchar)"""),
                {"n": f"{nuevo:.2f}", "v": id_venta, "a": None if antes is None else str(antes)}).rowcount
        st.session_state.pop('df_seguimiento_cache', None)
        if n:
            _olvidar_listas()
            st.toast(f"✅ Venta #{id_venta}: por cobrar S/ {nuevo:.2f}", icon="💵")
        else:
            st.toast(f"⚠️ El saldo de la venta #{id_venta} cambió mientras tanto: no se guardó. Revisa el monto actual.")
        time.sleep(1)
        st.rerun()

    with st.container(border=True):
        st.markdown(f"**💵 Pago de la venta #{id_venta}** — total S/ {total:.2f} · pagado S/ {max(total - pend, 0):.2f} · "
                    f"**por cobrar S/ {pend:.2f}**")
        c1, c2, c3, c4 = st.columns([1.4, 1, 1, 1], vertical_alignment="bottom")
        pagado = c1.number_input("Pagado hasta ahora (S/)", min_value=0.0, max_value=total, step=1.0,
                                 value=min(max(total - pend, 0.0), total), key=f"pago_{pref}_{id_venta}_{antes}")
        if c2.button("💾 Guardar monto", key=f"pago_g_{pref}_{id_venta}", use_container_width=True):
            guardar(round(total - pagado, 2))
        if c3.button("❌ No pagó nada", key=f"pago_n_{pref}_{id_venta}", use_container_width=True, disabled=abs(pend - total) < 0.01):
            guardar(total)
        if c4.button("✅ Pagó todo", key=f"pago_t_{pref}_{id_venta}", use_container_width=True, disabled=abs(pend) < 0.01):
            guardar(0.0)
        if row.get('estado_envio') in ('programado', 'en_ruta') and row.get('courier') == 'ESERVICE':
            st.caption("Si la lista ya se envió al grupo de E-service, avisa ahí el nuevo cobro: el mensaje enviado no se corrige solo.")


def panel_fecha(row, pref):
    """Día acordado con el cliente para el envío de su última venta."""
    if pd.isna(row.get('id_venta')):
        return
    id_venta = int(row['id_venta'])
    act = pd.to_datetime(row['fecha_entrega']).date() if pd.notna(row.get('fecha_entrega')) else None
    hoy = datetime.now().date()
    with st.container(border=True):
        c1, c2, c3 = st.columns([1.4, 1, 2], vertical_alignment="bottom")
        nueva = c1.date_input("📅 Fecha de envío acordada", value=act, format="DD/MM/YYYY", min_value=min(act, hoy) if act else hoy,
                              key=f"fe_{pref}_{id_venta}_{act}")
        if c2.button("💾 Guardar fecha", key=f"fe_g_{pref}_{id_venta}", use_container_width=True, disabled=nueva == act):
            fecha_entrega.poner(id_venta, nueva)
            _olvidar_listas()
            st.session_state.pop('df_seguimiento_cache', None)
            st.toast(f"📅 Venta #{id_venta}: " + (f"envío el {fecha_entrega.texto(nueva)}" if nueva else "sin fecha, sale en la próxima lista"))
            time.sleep(1)
            st.rerun()
        c3.caption(f"Se envía el **{fecha_entrega.texto(act)}**. Vacíala para que salga en la próxima lista." if act
                   else "Sin fecha: sale en la próxima lista.")


def render_seguimiento():
    # CSS para ajustar altura de filas
    st.markdown("""
        <style>
            div[data-testid="stDataEditor"] td {
                white-space: pre-wrap !important;
                vertical-align: top !important;
            }
        </style>
    """, unsafe_allow_html=True)

    c_titulo, c_refresh = st.columns([4, 1])
    c_titulo.subheader("🎯 Tablero de Seguimiento Logístico")
    
    # BOTÓN MANUAL DE RECARGA
    if c_refresh.button("🔄 Recargar Datos"):
        if 'df_seguimiento_cache' in st.session_state:
            del st.session_state['df_seguimiento_cache']
        st.rerun()

    # --- 1. CARGA DINÁMICA DE ETAPAS ---
    try:
        with engine.connect() as conn:
            df_etapas = pd.read_sql(text("SELECT id_etapa, grupo, subgrupo FROM EtapasCliente WHERE activo = TRUE"), conn)
        
        if not df_etapas.empty:
            todos_los_estados = df_etapas['subgrupo'].tolist()
            mapa_subgrupo_id = dict(zip(df_etapas['subgrupo'], df_etapas['id_etapa']))
            
            # Agrupar por bloques dinámicos mapeando las hileras de la DB
            etapa_1_etapas = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 1']['subgrupo'].tolist()
            etapa_2_etapas = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 2']['subgrupo'].tolist()
            etapa_3_etapas = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 3']['subgrupo'].tolist()
            etapa_4_etapas = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 4']['subgrupo'].tolist()
        else:
            todos_los_estados = ESTADOS_FALLBACK
            mapa_subgrupo_id = {}
            etapa_1_etapas, etapa_2_etapas, etapa_3_etapas, etapa_4_etapas = [], [], [], []
    except Exception as e:
        todos_los_estados = ESTADOS_FALLBACK
        mapa_subgrupo_id = {}
        etapa_1_etapas, etapa_2_etapas, etapa_3_etapas, etapa_4_etapas = [], [], [], []

    # --- 2. CARGA DE DATOS CONTROLADA ---
    # Huella de los estados de los clientes: si cambia desde que se cargó la lista (guía Shalom enviada, rastreo,
    # otra persona), se avisa para recargar. No se recarga sola para no mover lo que se esté editando en el cuadro.
    try:
        with engine.connect() as conn:
            huella_bd = conn.execute(text("""SELECT md5(string_agg(id_cliente::text || ':' || COALESCE(estado, ''), ',' ORDER BY id_cliente))
                                             FROM clientes WHERE activo""")).scalar()
    except Exception:
        huella_bd = None
    fecha_entrega.asegurar()
    if 'df_seguimiento_cache' not in st.session_state:
        try:
            envios_moto.sincronizar()          # ficha de envío para ventas por motorizado nuevas (p. ej. de la web)
        except Exception as e:
            st.warning(f"No se pudieron preparar los envíos por motorizado: {e}")
        with engine.connect() as conn:
            query_seg = text("""
                WITH ClientesActivos AS (
                    SELECT id_cliente, nombre_corto, estado, fecha_seguimiento
                    FROM Clientes
                    WHERE activo = TRUE 
                      AND (estado IS NULL OR TRIM(estado) NOT ILIKE 'sin empezar')
                    ORDER BY fecha_seguimiento ASC
                    LIMIT 500
                ),
                TelefonoPrincipal AS (
                    SELECT DISTINCT ON (t.id_cliente) 
                        t.id_cliente, t.telefono
                    FROM telefonoscliente t
                    INNER JOIN ClientesActivos ca ON t.id_cliente = ca.id_cliente
                    WHERE t.activo = TRUE AND t.es_principal = TRUE
                    ORDER BY t.id_cliente, t.id_telefono DESC
                ),
                UltimaVenta AS (
                    SELECT DISTINCT ON (v2.id_cliente) 
                        v2.id_cliente, v2.id_venta, v2.total_venta, v2.clave_seguridad, 
                        v2.fecha_venta, v2.pendiente_pago, v2.fecha_entrega
                    FROM Ventas v2
                    INNER JOIN ClientesActivos ca ON v2.id_cliente = ca.id_cliente
                    WHERE v2.anulado = FALSE
                    ORDER BY v2.id_cliente, v2.id_venta DESC
                ),
                ResumenItems AS (
                    SELECT 
                        d.id_venta,
                        STRING_AGG(d.cantidad || 'x ' || d.descripcion
                                   || COALESCE(' 📍' || ue.nombre || COALESCE(' · ' || um.marca, ''), ''), ', ') AS resumen_items
                    FROM DetalleVenta d
                    INNER JOIN UltimaVenta uv ON d.id_venta = uv.id_venta
                    LEFT JOIN Ubicaciones_Estandar ue ON ue.id_ubicacion = d.id_ubicacion
                    LEFT JOIN Ubicacion_Marca um ON um.sku = d.sku AND um.id_ubicacion = d.id_ubicacion
                    GROUP BY d.id_venta
                ),
                UltimaDireccion AS (
                    SELECT DISTINCT ON (d2.id_cliente)
                        d2.id_cliente, d2.id_direccion, d2.tipo_envio, d2.nombre_receptor, 
                        d2.telefono_receptor, d2.direccion_texto, d2.distrito, d2.referencia, 
                        d2.gps_link, d2.observacion, d2.dni_receptor, d2.agencia_nombre, d2.sede_entrega, d2.shalom_destino
                    FROM Direcciones d2
                    INNER JOIN ClientesActivos ca ON d2.id_cliente = ca.id_cliente
                    WHERE d2.activo = TRUE
                    ORDER BY d2.id_cliente, d2.es_principal DESC, d2.id_direccion DESC
                )
                SELECT 
                    c.id_cliente, c.nombre_corto, c.estado, c.fecha_seguimiento,
                    COALESCE(tc.telefono, 'Sin Contacto') AS telefono,
                    v.id_venta, v.total_venta, v.clave_seguridad, v.fecha_venta, v.pendiente_pago, v.fecha_entrega,
                    ri.resumen_items,
                    dir.id_direccion, dir.tipo_envio, dir.nombre_receptor, dir.telefono_receptor,
                    dir.direccion_texto, dir.distrito, dir.referencia, dir.gps_link,
                    dir.observacion, dir.dni_receptor, dir.agencia_nombre, dir.sede_entrega, dir.shalom_destino,
                    em.courier, em.estado AS estado_envio, em.fecha_programada, em.envio_paga, em.costo_servicio, em.costo_real, em.cobrado_cliente
                FROM ClientesActivos c
                LEFT JOIN TelefonoPrincipal tc ON c.id_cliente = tc.id_cliente
                LEFT JOIN UltimaVenta v ON c.id_cliente = v.id_cliente
                LEFT JOIN ResumenItems ri ON v.id_venta = ri.id_venta
                LEFT JOIN UltimaDireccion dir ON c.id_cliente = dir.id_cliente
                LEFT JOIN envios_moto em ON em.id_venta = v.id_venta
                ORDER BY c.fecha_seguimiento ASC
            """)
            df_loaded = pd.read_sql(query_seg, conn)
            st.session_state['df_seguimiento_cache'] = df_loaded
            st.session_state['df_seguimiento_huella'] = huella_bd
    
    df_seg = st.session_state['df_seguimiento_cache']
    if huella_bd and st.session_state.get('df_seguimiento_huella') not in (None, huella_bd):
        c_av, c_bt = st.columns([4, 1])
        c_av.info("🔄 El estado de algún cliente cambió desde que abriste esta lista (guía Shalom, rastreo u otra persona).")
        if c_bt.button("Recargar lista", key="recargar_huella", use_container_width=True):
            st.session_state.pop('df_seguimiento_cache', None)
            st.rerun()

    # --- PARCHE DE SEGURIDAD PARA CACHÉ DESACTUALIZADO ---
    if 'tipo_envio' not in df_seg.columns or 'courier' not in df_seg.columns or 'fecha_entrega' not in df_seg.columns:
        del st.session_state['df_seguimiento_cache']
        st.rerun()

    # --- 3. FUNCIONES DE GUARDADO ---
    def guardar_edicion_rapida(df_editado, tipo_tabla):
        # Solo se escribe lo que la persona cambió en el cuadro (comparado con lo que se cargó). Antes se reescribían
        # TODAS las filas con los datos cargados al abrir la pantalla, y eso deshacía cambios hechos mientras tanto
        # (p. ej. el cliente que la guía Shalom acababa de pasar a «En camino» volvía a «Venta»).
        original = st.session_state.get('df_seguimiento_cache')
        orig_por_id = {int(r['id_cliente']): r for _, r in original.iterrows()} if original is not None else {}
        distinto = lambda a, b: (pd.isna(a) and pd.isna(b)) is False and str(a) != str(b)
        try:
            cambios = 0
            with engine.begin() as conn:
                estado_cliente.origen(conn, "Seguimiento · tabla")
                for index, row in df_editado.iterrows():
                    id_cliente_nativo = int(row['id_cliente'])
                    o = orig_por_id.get(id_cliente_nativo)
                    cambia_estado = o is None or distinto(row['estado'], o['estado'])
                    cambia_fecha = o is None or distinto(row['fecha_seguimiento'], o['fecha_seguimiento'])
                    if cambia_estado:
                        id_etapa_val = mapa_subgrupo_id.get(row['estado'])
                        id_etapa_nativo = int(id_etapa_val) if pd.notnull(id_etapa_val) else None
                        conn.execute(text("UPDATE Clientes SET estado = :est, id_etapa = :id_etapa WHERE id_cliente = :id"),
                                     {"est": row['estado'], "id_etapa": id_etapa_nativo, "id": id_cliente_nativo})
                        cambios += 1
                    if cambia_fecha:
                        conn.execute(text("UPDATE Clientes SET fecha_seguimiento = :fec WHERE id_cliente = :id"),
                                     {"fec": row['fecha_seguimiento'], "id": id_cliente_nativo})
                        cambios += 1
                    
                    if pd.notnull(row['id_venta']) and (o is None or distinto(row['pendiente_pago'], o['pendiente_pago'])):
                        id_venta_nativo = int(row['id_venta'])
                        pendiente_nativo = float(row['pendiente_pago']) if pd.notnull(row['pendiente_pago']) else 0.0
                        conn.execute(text("UPDATE Ventas SET pendiente_pago = :pen WHERE id_venta = :idv"),
                                        {"pen": pendiente_nativo, "idv": id_venta_nativo})
                        _olvidar_listas()
                        cambios += 1
            
            if 'df_seguimiento_cache' in st.session_state:
                del st.session_state['df_seguimiento_cache']
            st.toast("✅ Cambios guardados correctamente", icon="💾")
            time.sleep(1)
            st.rerun()
        except Exception as e:
            st.error(f"Error: {e}")

    def guardar_datos_envio_completo(id_direccion, id_cliente, datos):
        try:
            with engine.begin() as conn:
                if pd.notna(id_direccion) and str(id_direccion).strip().lower() not in ['', 'nan', 'none'] and int(id_direccion) > 0:
                    conn.execute(text("""
                        UPDATE Direcciones SET 
                            nombre_receptor = :nom, telefono_receptor = :tel, distrito = :dist,
                            direccion_texto = :dir, referencia = :ref, gps_link = :gps,
                            observacion = :obs, dni_receptor = :dni, agencia_nombre = :anom, 
                            sede_entrega = :sede, tipo_envio = :tipo
                        WHERE id_direccion = :id_dir
                    """), {
                        "nom": datos['nombre_receptor'], "tel": datos['telefono_receptor'], "dist": datos.get('distrito'),
                        "dir": datos.get('direccion_texto'), "ref": datos.get('referencia'), "gps": datos.get('gps_link'),
                        "obs": datos['observacion'], "dni": datos.get('dni_receptor'), "anom": datos.get('agencia_nombre'),
                        "sede": datos.get('sede_entrega'), "tipo": datos['tipo_envio'], "id_dir": int(id_direccion)
                    })
                else:
                    conn.execute(text("""
                        INSERT INTO Direcciones (id_cliente, tipo_envio, nombre_receptor, telefono_receptor, distrito, 
                                                 direccion_texto, referencia, gps_link, dni_receptor, agencia_nombre, 
                                                 sede_entrega, observacion, activo, es_principal)
                        VALUES (:idc, :tipo, :nom, :tel, :dist, :dir, :ref, :gps, :dni, :anom, :sede, :obs, TRUE, TRUE)
                    """), {
                        "idc": int(id_cliente), "tipo": datos['tipo_envio'], "nom": datos['nombre_receptor'], "tel": datos['telefono_receptor'],
                        "dist": datos.get('distrito'), "dir": datos.get('direccion_texto'), "ref": datos.get('referencia'),
                        "gps": datos.get('gps_link'), "dni": datos.get('dni_receptor'), "anom": datos.get('agencia_nombre'), "sede": datos.get('sede_entrega'), "obs": datos['observacion']
                    })
                
                if 'shalom_destino' in datos:
                    # agencia exacta de Shalom (None si la agencia no es Shalom)
                    conn.execute(text("""
                        UPDATE Direcciones SET shalom_destino_auto = FALSE, shalom_destino = :sd WHERE id_direccion = COALESCE(:id_dir,
                            (SELECT MAX(id_direccion) FROM Direcciones WHERE id_cliente = :idc AND activo = TRUE))
                    """), {"sd": datos['shalom_destino'], "idc": int(id_cliente),
                           "id_dir": int(id_direccion) if pd.notna(id_direccion) and str(id_direccion).strip().lower() not in ['', 'nan', 'none'] and int(id_direccion) > 0 else None})

                cargado = st.session_state.get('df_seguimiento_cache')
                fila = cargado[cargado['id_cliente'] == id_cliente] if cargado is not None else None
                # el formulario trae siempre un estado: solo se escribe si lo cambiaron aquí
                if datos.get('nuevo_estado') and (fila is None or fila.empty or datos['nuevo_estado'] != fila.iloc[0]['estado']):
                    estado_cliente.origen(conn, "Seguimiento · datos de envío")
                    id_etapa_val = mapa_subgrupo_id.get(datos['nuevo_estado'])
                    id_etapa_nativo = int(id_etapa_val) if pd.notnull(id_etapa_val) else None
                    conn.execute(text("""
                        UPDATE Clientes 
                        SET estado = :e, id_etapa = :id_etapa, fecha_seguimiento = NOW() 
                        WHERE id_cliente = :id
                    """), {"e": datos['nuevo_estado'], "id_etapa": id_etapa_nativo, "id": int(id_cliente)})
                                
            st.toast("✅ Datos de envío registrados correctamente.", icon="💾")
            if 'df_seguimiento_cache' in st.session_state:
                del st.session_state['df_seguimiento_cache']
            time.sleep(1)
            st.rerun()
        except Exception as e:
            st.error(f"Error guardando formulario: {e}")

    # --- 4. RENDERIZADO Y FILTRADO INTELIGENTE ---
    if not df_seg.empty:
        
        # CORRECCIÓN 3: Aislar "Venta - Reservado" primero para que tenga su propia pestaña
        df_reservado = df_seg[df_seg['estado'] == 'Venta - Reservado'].copy()
        
        # Filtramos etapa 2 omitiendo los reservados para evitar duplicados en por registrar/otros
        df_etapa2 = df_seg[df_seg['estado'].isin(etapa_2_etapas) & (df_seg['estado'] != 'Venta - Reservado')].copy()
        
        # Separación Inicial: Con dirección vs Sin dirección registrada
        df_por_registrar = df_etapa2[pd.isna(df_etapa2['id_direccion'])].copy()
        df_con_direccion = df_etapa2[pd.notna(df_etapa2['id_direccion'])].copy()
        
        # Segmentación Etapa 2 por columna tipo_envio
        df_moto = df_con_direccion[df_con_direccion['tipo_envio'] == 'MOTO'].copy()
        es_eservice = df_moto['courier'].isna() | (df_moto['courier'] == 'ESERVICE')
        df_moto_es = df_moto[es_eservice].copy()
        df_moto_ot = df_moto[~es_eservice].copy()
        df_agencia = df_con_direccion[df_con_direccion['tipo_envio'] == 'AGENCIA'].copy()
        df_otros = df_con_direccion[df_con_direccion['tipo_envio'] == 'OTROS'].copy()
        
        # Segmentación Etapa 3 (En Ruta) por columna tipo_envio
        df_ruta_general = df_seg[df_seg['estado'].isin(etapa_3_etapas)]
        df_ruta_moto = df_ruta_general[df_ruta_general['tipo_envio'] == 'MOTO'].copy()
        df_ruta_agencia = df_ruta_general[df_ruta_general['tipo_envio'] == 'AGENCIA'].copy()
        df_ruta_otros = df_ruta_general[df_ruta_general['tipo_envio'] == 'OTROS'].copy()
        
        df_e1 = df_seg[df_seg['estado'].isin(etapa_1_etapas)].copy()
        df_e4 = df_seg[df_seg['estado'].isin(etapa_4_etapas)].copy()

        # Métricas (6 Columnas)
        c1, c2, c3, c4, c5, c6 = st.columns(6)
        c1.metric("🛵 Moto", len(df_moto))
        c2.metric("🏢 Agencia", len(df_agencia))
        c3.metric("📦 Otros", len(df_otros))
        c4.metric("📝 P. Registrar", len(df_por_registrar))
        c5.metric("⏳ Reservados", len(df_reservado))
        c6.metric("🚚 En Ruta", len(df_ruta_general))
        
        st.divider()
        
        tab_moto, tab_agencia, tab_otros, tab_por_registrar, tab_reservado, tab_guias = st.tabs([
            "🛵 MOTORIZADO / INTERNO", "🏢 AGENCIA", "📦 OTROS", "📝 POR REGISTRAR", "⏳ RESERVADOS", "🚚 SHALOM"
        ])

        with tab_guias:
            from views.guias_shalom_view import render_guias
            try:
                render_guias()
            except Exception as e:
                st.error(f"Error en Guías Shalom: {e}")

        # --- FORMATOS VISUALES ---
        def formatear_entrega_moto(row):
            envio = envios_moto.resumen_texto(_FilaEnvio(row)) if pd.notna(row.get('courier')) else '🛵 (sin courier: E-service por defecto)'
            return (f"{envio}\n"
                    f"👤 {row['nombre_receptor'] or ''}\n"
                    f"📞 {row['telefono_receptor'] or ''}\n"
                    f"📍 {row['direccion_texto'] or ''} ({row['distrito'] or ''})\n"
                    f"🏠 Ref: {row['referencia'] or ''}\n"
                    f"🗺️ GPS: {row['gps_link'] or ''}\n"
                    f"📝 Obs: {row['observacion'] or ''}")

        def formatear_entrega_agencia(row):
            return (f"👤 {row['nombre_receptor'] or ''}\n"
                    f"🆔 DNI: {row['dni_receptor'] or ''}\n"
                    f"📞 {row['telefono_receptor'] or ''}\n"
                    f"🏢 {row['agencia_nombre'] or ''} - {row['sede_entrega'] or ''}\n"
                    f"🔐 Clave: {row['clave_seguridad'] or ''}")

        def formatear_entrega_otros(row):
            return (f"👤 {row['nombre_receptor'] or ''}\n"
                    f"📞 {row['telefono_receptor'] or ''}\n"
                    f"📝 Obs: {row['observacion'] or ''}")

        def formatear_venta_resumen(row):
            if pd.isnull(row['id_venta']): return ""
            fecha_str = row['fecha_venta'].strftime('%d/%m %H:%M') if pd.notnull(row['fecha_venta']) else "--"
            total = float(row['total_venta']) if pd.notnull(row['total_venta']) else 0.0
            f_ent = pd.to_datetime(row['fecha_entrega']).date() if pd.notnull(row.get('fecha_entrega')) else None
            return ((f"⏰ ENVIAR EL {fecha_entrega.texto(f_ent).upper()}\n" if f_ent else "") + f"📅 {fecha_str}\n"
                    f"🛒 {row['resumen_items']}\n"
                    f"💰 Total: S/ {total:.2f}")

        cols_show = ["Seleccionar", "id_cliente", "estado", "fecha_seguimiento", "nombre_corto", "telefono", 
                     "resumen_venta", "datos_entrega", "pendiente_pago"]

        # >>>>>>>>>>>>>>>>>>>>>>>>> PESTAÑA MOTO (E-service | InDriver y otros) <<<<<<<<<<<<<<<<<<<<<<<<<
        def tabla_moto(df_m, pref, es_eservice):
            """Tabla de pedidos por motorizado de un courier. pref distingue las claves de Streamlit."""
            if df_m.empty:
                st.caption("No hay pedidos para este courier.")
                return
            df_m["datos_entrega"] = df_m.apply(formatear_entrega_moto, axis=1)
            df_m["resumen_venta"] = df_m.apply(formatear_venta_resumen, axis=1)
            df_view = df_m.copy()
            df_view.insert(0, "Seleccionar", False)
            event_m = st.data_editor(
                df_view[cols_show], key=f"ed_{pref}",
                column_config={
                    "Seleccionar": st.column_config.CheckboxColumn("👉", width="small"),
                    "estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados, width="medium"),
                    "fecha_seguimiento": st.column_config.DateColumn("📅 Fecha", format="DD/MM/YYYY", width="medium"),
                    "nombre_corto": st.column_config.TextColumn("Cliente", disabled=True),
                    "telefono": st.column_config.TextColumn("📞 Telf.", disabled=True),
                    "resumen_venta": st.column_config.TextColumn("🧾 Venta", width="medium", disabled=True),
                    "datos_entrega": st.column_config.TextColumn("📦 Entrega", width="large", disabled=True),
                    "pendiente_pago": st.column_config.NumberColumn("❗ Cobrar", format="S/ %.2f"),
                    "id_cliente": None
                }, hide_index=True, use_container_width=True
            )
            c_btn1, c_btn2 = st.columns([1, 1])
            if c_btn1.button("💾 Guardar Cambios", type="primary", key=f"guardar_{pref}"):
                df_save = df_m.loc[event_m.index].copy()
                df_save['estado'] = event_m['estado']
                df_save['fecha_seguimiento'] = event_m['fecha_seguimiento']
                df_save['pendiente_pago'] = event_m['pendiente_pago']
                guardar_edicion_rapida(df_save, "MOTO")

            if es_eservice and c_btn2.button("📋 Generar lista para mañana", key=f"lista_{pref}",
                                             help="Arma el texto para el grupo de E-service y deja los pedidos marcados (👉) "
                                                  "como programados para mañana. Sin ninguno marcado, toma todos los que ya tocan (no los acordados para después)."):
                manana = _manana()
                marcadas = event_m[event_m["Seleccionar"] == True]
                df_rut = df_m.loc[marcadas.index] if not marcadas.empty else df_m.loc[event_m.index]
                df_rut = df_rut[df_rut['id_venta'].notna()]
                fechas = fecha_entrega.de_ventas(df_rut['id_venta'])
                despues = df_rut[[bool(fechas.get(int(v)) and fechas[int(v)] > manana) for v in df_rut['id_venta']]]
                nota_fe = [f"{r['nombre_corto']} (el {fecha_entrega.texto(fechas[int(r['id_venta'])])})" for _, r in despues.iterrows()]
                if marcadas.empty and nota_fe:          # los acordados para otro día no salen solos
                    df_rut = df_rut.drop(despues.index)
                    if df_rut.empty:
                        st.info("Para mañana no hay pedidos. Acordados para después: " + ", ".join(nota_fe) + ".")
                        return
                if df_rut.empty:
                    st.warning("Ninguno de esos clientes tiene una venta registrada.")
                    return
                cobros = _cobros_actuales(df_rut['id_venta'])
                n_ped, avisos, telefonos = len(df_rut), [], []
                if nota_fe:
                    avisos.append(("Fuera de esta lista, acordados para después: " if marcadas.empty else
                                   "⚠️ Marcaste pedidos acordados para otro día: ") + ", ".join(nota_fe) + ".")
                texto_ruta = (f"Buenas, queremos enviar {n_ped} pedido{'s' if n_ped != 1 else ''} para mañana:\n"
                              f"*Fecha {manana:%d/%m/%Y}*\n----------------\n\n")
                for count, (idx, row) in enumerate(df_rut.iterrows(), 1):
                    monto = cobros.get(int(row['id_venta']), 0.0)
                    tel = eservice_salida._tel9(str(row['telefono_receptor'] or ''))
                    if tel:
                        telefonos.append(tel)
                    falta = ([] if tel else ["teléfono"]) + [n for n, k in (("dirección", 'direccion_texto'), ("distrito", 'distrito'))
                                                              if not str(row[k] or '').strip()]
                    if falta:
                        avisos.append(f"Pedido {count} ({row['nombre_corto']}): falta {', '.join(falta)}.")
                    str_cobro = "Pagó todo" if monto <= 0 else f"S/ {monto:.2f}"
                    texto_ruta += f"*Pedido {count}*\n*Recibe:* {row['nombre_receptor'] or ''}\n*Dirección:* {row['direccion_texto'] or ''}\n*Ref:* {row['referencia'] or ''}\n*Distrito:* {row['distrito'] or ''}\n*GPS:* {row['gps_link'] or ''}\n*Telf:* {row['telefono_receptor'] or ''}\n*Cobrar:* {str_cobro}\n*Observación:* {row['observacion'] or ''}\n----------------------------------\n"
                st.session_state[f"texto_ruta_meta_{pref}"] = {"fecha": manana, "cobros": cobros, "avisos": avisos, "telefonos": telefonos}
                st.session_state.pop(f"reenviar_{pref}", None)
                envios_moto.programar([int(v) for v in df_rut['id_venta'].dropna()], manana)
                st.session_state[f"texto_ruta_{pref}"] = texto_ruta
                st.session_state.pop('df_seguimiento_cache', None)
                st.toast(f"📅 {len(df_rut)} pedidos programados para el {manana:%d-%m}")
            panel_lista_eservice(pref)

            filas_sel = event_m[event_m["Seleccionar"] == True]
            if filas_sel.empty:
                return
            row_full = df_m.loc[filas_sel.index[0]]
            st.divider()
            panel_pago(row_full, pref)
            panel_fecha(row_full, pref)
            panel_envio(row_full, pref)
            with st.form(f"form_{pref}_dir"):
                c1, c2, c3 = st.columns(3)
                n_nom = c1.text_input("Recibe", row_full['nombre_receptor'])
                n_tel = c2.text_input("Teléfono", row_full['telefono_receptor'])
                n_dist = c3.text_input("Distrito", row_full['distrito'])
                n_dir = st.text_input("Dirección Exacta", row_full['direccion_texto'])
                c4, c5, c6 = st.columns(3)
                n_ref = c4.text_input("Referencia", row_full['referencia'])
                n_gps = c5.text_input("Link GPS", row_full['gps_link'])
                n_obs = c6.text_input("Observaciones", row_full['observacion'])
                col_st, col_btn = st.columns([2, 1])
                idx_estado = todos_los_estados.index(row_full['estado']) if row_full['estado'] in todos_los_estados else 0
                nuevo_estado = col_st.selectbox("Mover a Estado:", todos_los_estados, index=idx_estado, key=f"est_{pref}_ind")
                if col_btn.form_submit_button("💾 Guardar Guía Moto", type="primary"):
                    datos_form = {"nombre_receptor": n_nom, "telefono_receptor": n_tel, "distrito": n_dist, "direccion_texto": n_dir, "referencia": n_ref, "gps_link": n_gps, "observacion": n_obs, "tipo_envio": "MOTO", "nuevo_estado": nuevo_estado}
                    guardar_datos_envio_completo(int(row_full['id_direccion']), row_full['id_cliente'], datos_form)

        def panel_envio(row, pref):
            """Courier y estado del envío de la última venta del cliente seleccionado."""
            if pd.isna(row.get('id_venta')):
                st.caption("Este cliente no tiene una venta registrada.")
                return
            id_venta = int(row['id_venta'])
            courier_act = row.get('courier') if pd.notna(row.get('courier')) else 'ESERVICE'
            with st.container(border=True):
                st.markdown(f"**🛵 Envío de la venta #{id_venta}** — {envios_moto.resumen_texto(_FilaEnvio(row)) or 'sin ficha'}")
                a1, a2, a3 = st.columns([1.2, 1.4, 1])
                opciones = list(envios_moto.COURIERS)
                nuevo_c = a1.selectbox("Courier", opciones, index=opciones.index(courier_act),
                                       format_func=envios_moto.COURIERS.get, key=f"courier_{pref}_{id_venta}")
                extra = {}
                if nuevo_c == 'ESERVICE':
                    extra['tarifa'] = a2.number_input("Tarifa E-service (S/)", min_value=0.0, step=1.0, key=f"tarifa_{pref}_{id_venta}",
                        value=float(row['costo_servicio']) if courier_act == 'ESERVICE' and pd.notna(row.get('costo_servicio'))
                        else envios_moto.TARIFA_ESERVICE)
                else:
                    paga = a2.selectbox("Envío", ['cliente', 'incluido'], format_func=envios_moto.ENVIO_PAGA.get,
                                        index=1 if row.get('envio_paga') == 'incluido' else 0, key=f"paga_{pref}_{id_venta}")
                    extra['envio_paga'] = paga
                    if paga == 'incluido':
                        extra['cobrado_cliente'] = a2.number_input("Cobrado al cliente por el envío (S/)", min_value=0.0, step=1.0,
                            value=float(row['cobrado_cliente']) if pd.notna(row.get('cobrado_cliente')) else 0.0, key=f"cob_{pref}_{id_venta}")
                        extra['costo_estimado'] = a2.number_input("Pagaremos al conductor, aprox. (S/)", min_value=0.0, step=1.0,
                            value=float(row['costo_servicio']) if pd.notna(row.get('costo_servicio')) else 0.0, key=f"est_{pref}_{id_venta}")
                if a3.button("💾 Guardar courier", key=f"gc_{pref}_{id_venta}"):
                    envios_moto.cambiar_courier(id_venta, nuevo_c, **extra)
                    st.session_state.pop('df_seguimiento_cache', None)
                    st.rerun()

                if courier_act != 'ESERVICE':      # InDriver / otro: se marca a mano
                    b1, b2, b3, b4 = st.columns(4)
                    costo_real = b1.number_input("Pagado al conductor (S/)", min_value=0.0, step=1.0, key=f"cr_{pref}_{id_venta}",
                        value=float(row['costo_real']) if pd.notna(row.get('costo_real')) else 0.0,
                        help="Lo que de verdad le pagaste al conductor (si el cliente nos pagó el envío). "
                             "La diferencia con lo cobrado al cliente queda como ganancia o costo.")
                    if b2.button("🛣️ En camino", key=f"ruta_{pref}_{id_venta}"):
                        envios_moto.marcar(id_venta, 'en_ruta', fecha_programada=datetime.now().date())
                        st.session_state.pop('df_seguimiento_cache', None)
                        st.rerun()
                    if b3.button("✅ Entregado", key=f"ent_{pref}_{id_venta}"):
                        envios_moto.marcar(id_venta, 'entregado', costo_real=costo_real or None)
                        st.session_state.pop('df_seguimiento_cache', None)
                        st.rerun()
                    if b4.button("⚠️ No entregado", key=f"noent_{pref}_{id_venta}"):
                        envios_moto.marcar(id_venta, 'no_entregado')
                        st.session_state.pop('df_seguimiento_cache', None)
                        st.rerun()
                else:
                    st.caption("En E-service el estado lo actualiza solo el grupo (fichas y cuadre). "
                               "La lista para mañana deja el pedido como programado y, a las 11:30 del día de salida, "
                               "lo informado en el grupo pasa solo a «En camino».")

        def cuenta_eservice():
            try:
                import eservice
                saldo = eservice.saldo()
                with engine.connect() as c:
                    cuadres = pd.read_sql(text("""SELECT fecha_cuadre AS "Día", jsonb_array_length(filas) AS "Pedidos",
                        resultado AS "Resultado" FROM eservice_cuadres WHERE vigente AND origen = 'imagen'
                        ORDER BY fecha_cuadre DESC LIMIT 7"""), c)
                    revisar = pd.read_sql(text("""SELECT dia AS "Día", cliente AS "Cliente", detalle AS "Diferencia"
                        FROM eservice_entregas WHERE verificacion = 'revisar' AND dia >= CURRENT_DATE - 14 ORDER BY dia DESC"""), c)
                    sin_noticias = pd.read_sql(text("""SELECT e.fecha_programada AS "Programado", cl.nombre_corto AS "Cliente"
                        FROM envios_moto e JOIN ventas v USING (id_venta) JOIN clientes cl ON cl.id_cliente = v.id_cliente
                        WHERE e.courier = 'ESERVICE' AND e.estado = 'programado' AND e.fecha_programada < CURRENT_DATE
                        ORDER BY 1"""), c)
            except Exception as e:
                st.caption(f"Cuenta E-service no disponible: {e}")
                return
            with st.expander(f"📒 Cuenta E-service — saldo {'a tu favor' if saldo > 0 else 'en contra' if saldo < 0 else ''} "
                             f"S/{abs(saldo):.2f}", expanded=False):
                k1, k2 = st.columns(2)
                k1.markdown("**Últimos cuadres**")
                k1.dataframe(cuadres, hide_index=True, use_container_width=True)
                k2.markdown("**Diferencias (14 días)**")
                k2.dataframe(revisar, hide_index=True, use_container_width=True) if not revisar.empty else k2.caption("Sin diferencias ✅")
                if not sin_noticias.empty:
                    st.warning("Programados en días pasados sin ficha del motorizado:")
                    st.dataframe(sin_noticias, hide_index=True, use_container_width=True)

        with tab_moto:
            sub_es, sub_ot = st.tabs([f"🛵 E-SERVICE ({len(df_moto_es)})", f"🚗 INDRIVER Y OTROS ({len(df_moto_ot)})"])
            with sub_es:
                cuenta_eservice()
                tabla_moto(df_moto_es, "moto_es", True)
            with sub_ot:
                tabla_moto(df_moto_ot, "moto_ot", False)

        # >>>>>>>>>>>>>>>>>>>>>>>>> PESTAÑA AGENCIA <<<<<<<<<<<<<<<<<<<<<<<<<
        with tab_agencia:
            if not df_agencia.empty:
                df_agencia["datos_entrega"] = df_agencia.apply(formatear_entrega_agencia, axis=1)
                df_agencia["resumen_venta"] = df_agencia.apply(formatear_venta_resumen, axis=1)
                df_view_a = df_agencia.copy()
                df_view_a.insert(0, "Seleccionar", False)
                
                event_agencia = st.data_editor(
                    df_view_a[cols_show], key="ed_age", 
                    column_config={
                        "Seleccionar": st.column_config.CheckboxColumn("👉", width="small"),
                        "estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados, width="medium"),
                        "fecha_seguimiento": st.column_config.DateColumn("📅 Fecha", format="DD/MM/YYYY", width="medium"),
                        "nombre_corto": st.column_config.TextColumn("Cliente", disabled=True),
                        "telefono": st.column_config.TextColumn("Telf.", disabled=True),
                        "resumen_venta": st.column_config.TextColumn("Resumen", width="medium", disabled=True),
                        "datos_entrega": st.column_config.TextColumn("Envío", width="large", disabled=True),
                        "pendiente_pago": st.column_config.NumberColumn("Cobrar", format="S/ %.2f"),
                        "id_cliente": None
                    }, hide_index=True, use_container_width=True
                )
                
                if st.button("💾 Guardar Cambios Agencia", type="primary"): 
                    df_save_a = df_agencia.loc[event_agencia.index].copy()
                    df_save_a['estado'] = event_agencia['estado']
                    df_save_a['fecha_seguimiento'] = event_agencia['fecha_seguimiento'] 
                    df_save_a['pendiente_pago'] = event_agencia['pendiente_pago']
                    guardar_edicion_rapida(df_save_a, "AGENCIA")

                filas_sel_a = event_agencia[event_agencia["Seleccionar"] == True]
                if not filas_sel_a.empty:
                    row_full_a = df_agencia.loc[filas_sel_a.index[0]]
                    st.divider()
                    panel_pago(row_full_a, "age")
                    panel_fecha(row_full_a, "age")
                    _form_agencia("age_ind", row_full_a, todos_los_estados, guardar_datos_envio_completo, "Actualizar Agencia")
            else:
                st.caption("No hay envíos por agencia.")

        # >>>>>>>>>>>>>>>>>>>>>>>>> PESTAÑA OTROS <<<<<<<<<<<<<<<<<<<<<<<<<
        with tab_otros:
            if not df_otros.empty:
                df_otros["datos_entrega"] = df_otros.apply(formatear_entrega_otros, axis=1)
                df_otros["resumen_venta"] = df_otros.apply(formatear_venta_resumen, axis=1)
                df_view_o = df_otros.copy()
                df_view_o.insert(0, "Seleccionar", False)

                event_otros = st.data_editor(
                    df_view_o[cols_show], key="ed_otros",
                    column_config={
                        "Seleccionar": st.column_config.CheckboxColumn("👉", width="small"),
                        "estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados, width="medium"),
                        "fecha_seguimiento": st.column_config.DateColumn("📅 Fecha", format="DD/MM/YYYY", width="medium"),
                        "nombre_corto": st.column_config.TextColumn("Cliente", disabled=True),
                        "telefono": st.column_config.TextColumn("📞 Telf.", disabled=True),
                        "resumen_venta": st.column_config.TextColumn("🧾 Venta", width="medium", disabled=True),
                        "datos_entrega": st.column_config.TextColumn("📦 Entrega", width="large", disabled=True),
                        "pendiente_pago": st.column_config.NumberColumn("❗ Cobrar", format="S/ %.2f"),
                        "id_cliente": None
                    }, hide_index=True, use_container_width=True
                )

                if st.button("💾 Guardar Cambios Otros", type="primary"):
                    df_save_o = df_otros.loc[event_otros.index].copy()
                    df_save_o['estado'] = event_otros['estado']
                    df_save_o['fecha_seguimiento'] = event_otros['fecha_seguimiento']
                    df_save_o['pendiente_pago'] = event_otros['pendiente_pago']
                    guardar_edicion_rapida(df_save_o, "OTROS")

                filas_sel_o = event_otros[event_otros["Seleccionar"] == True]
                if not filas_sel_o.empty:
                    row_full_o = df_otros.loc[filas_sel_o.index[0]]
                    st.divider()
                    panel_pago(row_full_o, "otros")
                    panel_fecha(row_full_o, "otros")
                    with st.form("form_otros_ind"):
                        c1, c2 = st.columns(2)
                        n_nom = c1.text_input("Recibe", row_full_o['nombre_receptor'])
                        n_tel = c2.text_input("Teléfono", row_full_o['telefono_receptor'])
                        n_obs = st.text_area("Observación / Lugar", row_full_o['observacion'])
                        col_st, col_btn = st.columns([2, 1])
                        idx_estado = todos_los_estados.index(row_full_o['estado']) if row_full_o['estado'] in todos_los_estados else 0
                        nuevo_estado = col_st.selectbox("Mover a Estado:", todos_los_estados, index=idx_estado, key="est_otros_ind")
                        if col_btn.form_submit_button("💾 Guardar Guía Otros", type="primary"):
                            datos_form = {"nombre_receptor": n_nom, "telefono_receptor": n_tel, "observacion": n_obs, "tipo_envio": "OTROS", "nuevo_estado": nuevo_estado}
                            guardar_datos_envio_completo(int(row_full_o['id_direccion']), row_full_o['id_cliente'], datos_form)
            else:
                st.caption("No hay pedidos en Otros.")

        # >>>>>>>>>>>>>>>>>>>>>>>>> PESTAÑA POR REGISTRAR <<<<<<<<<<<<<<<<<<<<<<<<<
        with tab_por_registrar:
            if not df_por_registrar.empty:
                df_por_registrar["resumen_venta"] = df_por_registrar.apply(formatear_venta_resumen, axis=1)
                df_por_registrar["datos_entrega"] = "⚠️ Sin dirección registrada en el sistema"
                df_view_pr = df_por_registrar.copy()
                df_view_pr.insert(0, "Seleccionar", False)

                event_pr = st.data_editor(
                    df_view_pr[cols_show], key="ed_pr",
                    column_config={
                        "Seleccionar": st.column_config.CheckboxColumn("👉", width="small"),
                        "estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados, width="medium"),
                        "fecha_seguimiento": st.column_config.DateColumn("📅 Fecha", format="DD/MM/YYYY", width="medium"),
                        "nombre_corto": st.column_config.TextColumn("Cliente", disabled=True),
                        "telefono": st.column_config.TextColumn("📞 Telf.", disabled=True),
                        "resumen_venta": st.column_config.TextColumn("🧾 Venta", width="medium", disabled=True),
                        "datos_entrega": st.column_config.TextColumn("📦 Entrega", width="large", disabled=True),
                        "pendiente_pago": st.column_config.NumberColumn("❗ Cobrar", format="S/ %.2f"),
                        "id_cliente": None
                    }, hide_index=True, use_container_width=True
                )

                if st.button("💾 Guardar Cambios Rápidos Pendientes", type="primary"):
                    df_save_pr = df_por_registrar.loc[event_pr.index].copy()
                    df_save_pr['estado'] = event_pr['estado']
                    df_save_pr['fecha_seguimiento'] = event_pr['fecha_seguimiento']
                    df_save_pr['pendiente_pago'] = event_pr['pendiente_pago']
                    guardar_edicion_rapida(df_save_pr, "PR")

                filas_sel_pr = event_pr[event_pr["Seleccionar"] == True]
                if not filas_sel_pr.empty:
                    row_full_pr = df_por_registrar.loc[filas_sel_pr.index[0]]
                    st.divider()
                    panel_pago(row_full_pr, "pr")
                    panel_fecha(row_full_pr, "pr")
                    st.warning(f"📝 Registrar Primera Dirección para: **{row_full_pr['nombre_corto']}**")
                    
                    tipo_nuevo_ui = st.selectbox("Tipo de Envío a Registrar", ["Motorizado", "Agencia", "Otros"], key="tipo_envio_pr_sb")
                    mapa_ui_to_db = {"Motorizado": "MOTO", "Agencia": "AGENCIA", "Otros": "OTROS"}
                    tipo_nuevo_db = mapa_ui_to_db[tipo_nuevo_ui]

                    if tipo_nuevo_db == "AGENCIA":
                        # fuera del formulario para que al elegir Shalom aparezcan sus agencias
                        from views import agencia_shalom
                        st.session_state["_ag_pr_ind"] = agencia_shalom.editor_agencia("pr_ind")
                    with st.form("form_pr_dir_ind"):
                        c1, c2 = st.columns(2)
                        n_nom = c1.text_input("Nombre Receptor", value=row_full_pr['nombre_corto'])
                        n_tel = c2.text_input("Telf. Receptor", value=row_full_pr['telefono'])
                        
                        n_dist, n_dir, n_ref, n_gps = "", "", "", ""
                        n_dni, n_age, n_sede = "", "", ""
                        n_sh = None
                        
                        if tipo_nuevo_db == "MOTO":
                            d1, d2 = st.columns(2)
                            n_dist = d1.text_input("Distrito")
                            n_dir = d2.text_input("Dirección Exacta")
                            n_ref = st.text_input("Referencia")
                            n_gps = st.text_input("Link GPS")
                        elif tipo_nuevo_db == "AGENCIA":
                            n_dni = st.text_input("DNI Receptor")
                            ag_pr = st.session_state.get("_ag_pr_ind") or {}
                            n_age, n_sede, n_sh = ag_pr.get("agencia_nombre"), ag_pr.get("sede_entrega"), ag_pr.get("shalom_destino")
                            if ag_pr.get("falta"):
                                st.caption(f"⚠️ Falta: {ag_pr['falta']} (arriba)")
                            
                        n_obs = st.text_area("Observación")
                        col_st, col_btn = st.columns([2, 1])
                        idx_estado = todos_los_estados.index(row_full_pr['estado']) if row_full_pr['estado'] in todos_los_estados else 0
                        nuevo_estado = col_st.selectbox("Mover a Estado:", todos_los_estados, index=idx_estado, key="est_pr_ind")
                        
                        if col_btn.form_submit_button("💾 Guardar y Registrar Dirección", type="primary"):
                            if tipo_nuevo_db == "AGENCIA" and (st.session_state.get("_ag_pr_ind") or {}).get("falta"):
                                st.error(f"Agencia: {st.session_state['_ag_pr_ind']['falta']}.")
                                st.stop()
                            datos_form = {"nombre_receptor": n_nom, "telefono_receptor": n_tel, "distrito": n_dist, "direccion_texto": n_dir, "referencia": n_ref, "gps_link": n_gps, "dni_receptor": n_dni, "agencia_nombre": n_age, "sede_entrega": n_sede, "shalom_destino": n_sh, "observacion": n_obs, "tipo_envio": tipo_nuevo_db, "nuevo_estado": nuevo_estado}
                            guardar_datos_envio_completo(None, row_full_pr['id_cliente'], datos_form)
            else:
                st.caption("No hay clientes de Etapa 2 pendientes de dirección.")

        # >>>>>>>>>>>>>>>>>>>>>>>>> PESTAÑA RESERVADOS <<<<<<<<<<<<<<<<<<<<<<<<<
        with tab_reservado:
            if not df_reservado.empty:
                # Los reservados pueden tener o no tener una dirección configurada
                def formatear_entrega_reservado(row):
                    if pd.isna(row['id_direccion']):
                        return "⚠️ Sin dirección registrada"
                    t = str(row['tipo_envio']).upper()
                    if t == 'MOTO': return formatear_entrega_moto(row)
                    elif t == 'AGENCIA': return formatear_entrega_agencia(row)
                    else: return formatear_entrega_otros(row)

                df_reservado["datos_entrega"] = df_reservado.apply(formatear_entrega_reservado, axis=1)
                df_reservado["resumen_venta"] = df_reservado.apply(formatear_venta_resumen, axis=1)
                df_view_res = df_reservado.copy()
                df_view_res.insert(0, "Seleccionar", False)

                event_res = st.data_editor(
                    df_view_res[cols_show], key="ed_res",
                    column_config={
                        "Seleccionar": st.column_config.CheckboxColumn("👉", width="small"),
                        "estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados, width="medium"),
                        "fecha_seguimiento": st.column_config.DateColumn("📅 Fecha", format="DD/MM/YYYY", width="medium"),
                        "nombre_corto": st.column_config.TextColumn("Cliente", disabled=True),
                        "telefono": st.column_config.TextColumn("📞 Telf.", disabled=True),
                        "resumen_venta": st.column_config.TextColumn("🧾 Venta", width="medium", disabled=True),
                        "datos_entrega": st.column_config.TextColumn("📦 Entrega", width="large", disabled=True),
                        "pendiente_pago": st.column_config.NumberColumn("❗ Cobrar", format="S/ %.2f"),
                        "id_cliente": None
                    }, hide_index=True, use_container_width=True
                )

                if st.button("💾 Guardar Cambios Reservados", type="primary"):
                    df_save_res = df_reservado.loc[event_res.index].copy()
                    df_save_res['estado'] = event_res['estado']
                    df_save_res['fecha_seguimiento'] = event_res['fecha_seguimiento']
                    df_save_res['pendiente_pago'] = event_res['pendiente_pago']
                    guardar_edicion_rapida(df_save_res, "RESERVADO")

                filas_sel_res = event_res[event_res["Seleccionar"] == True]
                if not filas_sel_res.empty:
                    row_full_res = df_reservado.loc[filas_sel_res.index[0]]
                    st.divider()
                    panel_pago(row_full_res, "res")
                    panel_fecha(row_full_res, "res")
                    st.info(f"💡 Para editar los detalles de dirección de **{row_full_res['nombre_corto']}**, por favor cambia su estado a 'Venta motorizado', 'Venta agencia' u 'Otros' (según corresponda) y edítalo en su respectiva pestaña.")
            else:
                st.caption("No hay ventas en estado de reserva.")

        # >>>>>>>>>>>>>>>>>>>>>>>>> SECCIÓN EN RUTA (ETAPA 3 SEGMENTADA) <<<<<<<<<<<<<<<<<<<<<<<<<
        st.divider()
        st.markdown("### 🚚 En Ruta Logística")
        
        if not df_ruta_general.empty:
            tab_r_moto, tab_r_agencia, tab_r_otros = st.tabs([
                "🛵 EN RUTA MOTORIZADO", "🏢 EN RUTA AGENCIA", "📦 EN RUTA OTROS"
            ])
            
            with tab_r_moto:
                if not df_ruta_moto.empty:
                    df_ruta_moto["datos_entrega"] = df_ruta_moto.apply(formatear_entrega_moto, axis=1)
                    df_ruta_moto["resumen_venta"] = df_ruta_moto.apply(formatear_venta_resumen, axis=1)
                    df_view_rm = df_ruta_moto.copy()
                    df_view_rm.insert(0, "Seleccionar", False)
                    
                    event_rm = st.data_editor(
                        df_view_rm[cols_show], key="ed_r_moto",
                        column_config={
                            "Seleccionar": st.column_config.CheckboxColumn("👉", width="small"),
                            "estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados, width="medium"),
                            "fecha_seguimiento": st.column_config.DateColumn("📅 Fecha", format="DD/MM/YYYY", width="medium"),
                            "nombre_corto": st.column_config.TextColumn("Cliente", disabled=True),
                            "telefono": st.column_config.TextColumn("📞 Telf.", disabled=True),
                            "resumen_venta": st.column_config.TextColumn("🧾 Venta", width="medium", disabled=True),
                            "datos_entrega": st.column_config.TextColumn("📦 Entrega", width="large", disabled=True),
                            "pendiente_pago": st.column_config.NumberColumn("❗ Cobrar", format="S/ %.2f"),
                            "id_cliente": None
                        }, hide_index=True, use_container_width=True
                    )
                    
                    if st.button("💾 Guardar Ruta Moto", type="primary"):
                        df_save_rm = df_ruta_moto.loc[event_rm.index].copy()
                        df_save_rm['estado'] = event_rm['estado']
                        df_save_rm['fecha_seguimiento'] = event_rm['fecha_seguimiento']
                        df_save_rm['pendiente_pago'] = event_rm['pendiente_pago']
                        guardar_edicion_rapida(df_save_rm, "R_MOTO")
                        
                    filas_sel_rm = event_rm[event_rm["Seleccionar"] == True]
                    if not filas_sel_rm.empty:
                        row_full_rm = df_ruta_moto.loc[filas_sel_rm.index[0]]
                        st.divider()
                        panel_pago(row_full_rm, "r_moto")
                        panel_fecha(row_full_rm, "r_moto")
                        panel_envio(row_full_rm, "r_moto")
                        with st.form("form_r_moto_dir"):
                            c1, c2, c3 = st.columns(3)
                            n_nom = c1.text_input("Recibe", row_full_rm['nombre_receptor'])
                            n_tel = c2.text_input("Teléfono", row_full_rm['telefono_receptor'])
                            n_dist = c3.text_input("Distrito", row_full_rm['distrito'])
                            n_dir = st.text_input("Dirección Exacta", row_full_rm['direccion_texto'])
                            c4, c5, c6 = st.columns(3)
                            n_ref = c4.text_input("Referencia", row_full_rm['referencia'])
                            n_gps = c5.text_input("Link GPS", row_full_rm['gps_link'])
                            n_obs = c6.text_input("Observaciones", row_full_rm['observacion']) 
                            col_st, col_btn = st.columns([2, 1])
                            idx_estado = todos_los_estados.index(row_full_rm['estado']) if row_full_rm['estado'] in todos_los_estados else 0
                            nuevo_estado = col_st.selectbox("Mover a Estado:", todos_los_estados, index=idx_estado, key="est_rm_ind")
                            if col_btn.form_submit_button("💾 Actualizar Envió Moto", type="primary"):
                                datos_form = {"nombre_receptor": n_nom, "telefono_receptor": n_tel, "distrito": n_dist, "direccion_texto": n_dir, "referencia": n_ref, "gps_link": n_gps, "observacion": n_obs, "tipo_envio": "MOTO", "nuevo_estado": nuevo_estado}
                                guardar_datos_envio_completo(int(row_full_rm['id_direccion']), row_full_rm['id_cliente'], datos_form)
                else:
                    st.caption("No hay envíos motorizados en ruta.")
                    
            with tab_r_agencia:
                if not df_ruta_agencia.empty:
                    df_ruta_agencia["datos_entrega"] = df_ruta_agencia.apply(formatear_entrega_agencia, axis=1)
                    df_ruta_agencia["resumen_venta"] = df_ruta_agencia.apply(formatear_venta_resumen, axis=1)
                    df_view_ra = df_ruta_agencia.copy()
                    df_view_ra.insert(0, "Seleccionar", False)
                    
                    event_ra = st.data_editor(
                        df_view_ra[cols_show], key="ed_r_age",
                        column_config={
                            "Seleccionar": st.column_config.CheckboxColumn("👉", width="small"),
                            "estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados, width="medium"),
                            "fecha_seguimiento": st.column_config.DateColumn("📅 Fecha", format="DD/MM/YYYY", width="medium"),
                            "nombre_corto": st.column_config.TextColumn("Cliente", disabled=True),
                            "telefono": st.column_config.TextColumn("Telf.", disabled=True),
                            "resumen_venta": st.column_config.TextColumn("Resumen", width="medium", disabled=True),
                            "datos_entrega": st.column_config.TextColumn("Envío", width="large", disabled=True),
                            "pendiente_pago": st.column_config.NumberColumn("Cobrar", format="S/ %.2f"),
                            "id_cliente": None
                        }, hide_index=True, use_container_width=True
                    )
                    
                    if st.button("💾 Guardar Ruta Agencia", type="primary"):
                        df_save_ra = df_ruta_agencia.loc[event_ra.index].copy()
                        df_save_ra['estado'] = event_ra['estado']
                        df_save_ra['fecha_seguimiento'] = event_ra['fecha_seguimiento']
                        df_save_ra['pendiente_pago'] = event_ra['pendiente_pago']
                        guardar_edicion_rapida(df_save_ra, "R_AGENCIA")
                        
                    filas_sel_ra = event_ra[event_ra["Seleccionar"] == True]
                    if not filas_sel_ra.empty:
                        row_full_ra = df_ruta_agencia.loc[filas_sel_ra.index[0]]
                        st.divider()
                        panel_pago(row_full_ra, "r_age")
                        panel_fecha(row_full_ra, "r_age")
                        _form_agencia("ra_ind", row_full_ra, todos_los_estados, guardar_datos_envio_completo, "Actualizar Envío Agencia")
                else:
                    st.caption("No hay envíos en agencia en ruta.")
                    
            with tab_r_otros:
                if not df_ruta_otros.empty:
                    df_ruta_otros["datos_entrega"] = df_ruta_otros.apply(formatear_entrega_otros, axis=1)
                    df_ruta_otros["resumen_venta"] = df_ruta_otros.apply(formatear_venta_resumen, axis=1)
                    df_view_ro = df_ruta_otros.copy()
                    df_view_ro.insert(0, "Seleccionar", False)
                    
                    event_ro = st.data_editor(
                        df_view_ro[cols_show], key="ed_r_otros",
                        column_config={
                            "Seleccionar": st.column_config.CheckboxColumn("👉", width="small"),
                            "estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados, width="medium"),
                            "fecha_seguimiento": st.column_config.DateColumn("📅 Fecha", format="DD/MM/YYYY", width="medium"),
                            "nombre_corto": st.column_config.TextColumn("Cliente", disabled=True),
                            "telefono": st.column_config.TextColumn("📞 Telf.", disabled=True),
                            "resumen_venta": st.column_config.TextColumn("🧾 Venta", width="medium", disabled=True),
                            "datos_entrega": st.column_config.TextColumn("📦 Entrega", width="large", disabled=True),
                            "pendiente_pago": st.column_config.NumberColumn("❗ Cobrar", format="S/ %.2f"),
                            "id_cliente": None
                        }, hide_index=True, use_container_width=True
                    )
                    
                    if st.button("💾 Guardar Ruta Otros", type="primary"):
                        df_save_ro = df_ruta_otros.loc[event_ro.index].copy()
                        df_save_ro['estado'] = event_ro['estado']
                        df_save_ro['fecha_seguimiento'] = event_ro['fecha_seguimiento']
                        df_save_ro['pendiente_pago'] = event_ro['pendiente_pago']
                        guardar_edicion_rapida(df_save_ro, "R_OTROS")
                        
                    filas_sel_ro = event_ro[event_ro["Seleccionar"] == True]
                    if not filas_sel_ro.empty:
                        row_full_ro = df_ruta_otros.loc[filas_sel_ro.index[0]]
                        st.divider()
                        panel_pago(row_full_ro, "r_otros")
                        panel_fecha(row_full_ro, "r_otros")
                        with st.form("form_r_otros_ind"):
                            c1, c2 = st.columns(2)
                            n_nom = c1.text_input("Recibe", row_full_ro['nombre_receptor'])
                            n_tel = c2.text_input("Teléfono", row_full_ro['telefono_receptor'])
                            n_obs = st.text_area("Observación / Lugar", row_full_ro['observacion'])
                            col_st, col_btn = st.columns([2, 1])
                            idx_estado = todos_los_estados.index(row_full_ro['estado']) if row_full_ro['estado'] in todos_los_estados else 0
                            nuevo_estado = col_st.selectbox("Mover a Estado:", todos_los_estados, index=idx_estado, key="est_ro_ind")
                            if col_btn.form_submit_button("💾 Guardar Guía Otros", type="primary"):
                                datos_form = {"nombre_receptor": n_nom, "telefono_receptor": n_tel, "observacion": n_obs, "tipo_envio": "OTROS", "nuevo_estado": nuevo_estado}
                                guardar_datos_envio_completo(int(row_full_ro['id_direccion']), row_full_ro['id_cliente'], datos_form)
                else:
                    st.caption("No hay envíos en Otros en ruta.")
        else:
            st.caption("Nada en ruta por despachar.")

        # --- OTRAS BANDEJAS EXPANDIBLES ---
        st.divider()
        with st.expander(f"💬 Conversación / Cotizando ({len(df_e1)})"):
            if not df_e1.empty:
                cols_e1 = ["id_cliente", "estado", "nombre_corto", "telefono", "resumen_items", "fecha_seguimiento"]
                event_e1 = st.data_editor(df_e1[cols_e1], key="ed_e1", column_config={"estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados), "id_cliente": None}, hide_index=True, use_container_width=True)
                if st.button("💾 Guardar Conversación"):
                    df_save_e1 = df_e1.loc[event_e1.index].copy()
                    df_save_e1['estado'] = event_e1['estado']
                    df_save_e1['fecha_seguimiento'] = event_e1['fecha_seguimiento']
                    guardar_edicion_rapida(df_save_e1, "E1")
            else:
                st.caption("Vacío.")

        with st.expander(f"✨ Post-Venta ({len(df_e4)})"):
            if not df_e4.empty:
                cols_e4 = ["id_cliente", "estado", "nombre_corto", "telefono", "resumen_items", "fecha_seguimiento"]
                event_e4 = st.data_editor(df_e4[cols_e4], key="ed_e4", column_config={"estado": st.column_config.SelectboxColumn("Estado", options=todos_los_estados), "id_cliente": None}, hide_index=True, use_container_width=True)
                if st.button("💾 Guardar Post-Venta"):
                    df_save_e4 = df_e4.loc[event_e4.index].copy()
                    df_save_e4['estado'] = event_e4['estado']
                    df_save_e4['fecha_seguimiento'] = event_e4['fecha_seguimiento']
                    guardar_edicion_rapida(df_save_e4, "E4")
            else:
                st.caption("Vacío.")
    else:
        st.info("No se encontraron clientes.")