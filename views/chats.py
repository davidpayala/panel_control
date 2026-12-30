import streamlit as st
import pandas as pd
from sqlalchemy import text
from marketing_grupos import ZOMBIE_VENTANAS, fecha_inicio_para_nivel
import time
import os
import threading
import base64
import zipfile
import io
import requests
from collections import OrderedDict
from datetime import datetime, timedelta

from streamlit.config import cat
from database import engine 
import estado_cliente
import re 
from views.chats_grupos import contenido_html

# --- CONFIGURACIÓN ---
WAHA_URL = os.getenv("WAHA_URL")
WAHA_KEY = os.getenv("WAHA_KEY")
from waha_motor import url_waha  # motor (NOWEB/WEBJS) por acción, configurable en Opciones

try:
    from utils import marcar_chat_como_leido_waha as marcar_leido_waha
    from utils import normalizar_telefono_maestro, obtener_historial_compras, es_lid, lid_canonico
    from utils import nombre_con_marcas, aplicar_marcas_cliente, asegurar_columnas_perfil, REGLA_COMPRADOR
except ImportError:
    def es_lid(v): return str(v or "").strip().lower().endswith("@lid") or str(v or "").startswith("LID_")
    def lid_canonico(v): return str(v)
    def marcar_leido_waha(*args): pass
    def normalizar_telefono_maestro(t): return {"db": "".join(filter(str.isdigit, str(t)))}

# ==========================================
# 🗃️ CACHÉ DE ARCHIVOS MULTIMEDIA (compartida entre usuarios, con tope de RAM)
# ==========================================
# Un archivo de WhatsApp nunca cambia una vez guardado, así que se lee de la base una sola vez.
# Se descartan los menos usados al superar el tope.
_CACHE_MEDIA_MAX_BYTES = 64 * 1024 * 1024
_cache_media = OrderedDict()   # (tabla, id_mensaje) -> bytes
_cache_media_bytes = 0
_cache_media_lock = threading.Lock()


def obtener_archivos_mensajes(conn, ids, tabla="mensajes"):
    """Devuelve {id_mensaje: bytes} solo para los ids pedidos; consulta la base solo los que faltan en caché.
    tabla: 'mensajes' (chats) o 'mensajes_grupo' (grupos); la caché distingue ambas."""
    global _cache_media_bytes
    assert tabla in ("mensajes", "mensajes_grupo")
    ids = [int(i) for i in ids]
    if not ids:
        return {}
    with _cache_media_lock:
        res = {}
        for i in ids:
            if (tabla, i) in _cache_media:
                _cache_media.move_to_end((tabla, i))
                res[i] = _cache_media[(tabla, i)]
        faltan = [i for i in ids if i not in res]
    if faltan:
        filas = conn.execute(text(f"SELECT id_mensaje, archivo_data FROM {tabla} WHERE id_mensaje = ANY(:ids)"),
                             {"ids": faltan}).fetchall()
        with _cache_media_lock:
            for id_m, data in filas:
                if data is None:
                    continue
                b = bytes(data)
                res[id_m] = b
                if (tabla, id_m) not in _cache_media and len(b) <= _CACHE_MEDIA_MAX_BYTES // 8:
                    _cache_media[(tabla, id_m)] = b
                    _cache_media_bytes += len(b)
            while _cache_media_bytes > _CACHE_MEDIA_MAX_BYTES and _cache_media:
                _, viejo = _cache_media.popitem(last=False)
                _cache_media_bytes -= len(viejo)
    return res


def guardar_perfil_cliente(id_cliente, conflictivo, detalle):
    """Guarda el detalle y la marca ♦️ (la 🌟 es automática según las compras)."""
    with engine.begin() as conn:
        conn.execute(text("UPDATE clientes SET detalle_personalidad = :d WHERE id_cliente = :id"),
                     {"d": (detalle or "").strip() or None, "id": id_cliente})
        comprador = bool(conn.execute(text("SELECT COALESCE(es_comprador, FALSE) FROM clientes WHERE id_cliente = :id"),
                                      {"id": id_cliente}).scalar())
    return aplicar_marcas_cliente(id_cliente, conflictivo, comprador)


def mostrar_resumen_compras_chat(telefono_activo):
    st.markdown("##### 🛍️ Historial de Compras")
    
    query = """
        SELECT v.fecha_venta, v.id_venta, substring(v.nota from '^Web #([0-9]+)') AS pedido_web,
               d.sku, d.descripcion as producto, 
               COALESCE(p.categoria, d.macro_categoria, 'Otros') as categoria, 
               d.precio_unitario, d.cantidad, d.subtotal
        FROM Ventas v
        JOIN DetalleVenta d ON v.id_venta = d.id_venta
        LEFT JOIN Variantes var ON d.sku = var.sku
        LEFT JOIN Productos p ON var.id_producto = p.id_producto
        JOIN Clientes c ON v.id_cliente = c.id_cliente
        WHERE (
            CAST(c.id_cliente AS VARCHAR) = :t OR 
            c.telefono = :t OR 
            EXISTS (SELECT 1 FROM telefonoscliente tc WHERE tc.id_cliente = c.id_cliente AND (tc.telefono = :t OR tc.lid = :t))
        )
          AND v.anulado = FALSE
        ORDER BY v.fecha_venta DESC
    """
    try:
        with engine.connect() as conn:
            df = pd.read_sql(text(query), conn, params={"t": str(telefono_activo)})
            
        if df.empty:
            st.info("Sin compras previas.")
            return

        df['fecha_venta'] = pd.to_datetime(df['fecha_venta'])
        # N° del pedido: la venta del panel y, si vino de kmlentes.pe, también el N° de la web
        df['pedido'] = df.apply(lambda r: f"{int(r['id_venta'])}" + (f" · Web #{r['pedido_web']}" if pd.notna(r['pedido_web']) else ""), axis=1)
        current_year = datetime.now().year
        
        df_current = df[df['fecha_venta'].dt.year == current_year]
        df_past = df[df['fecha_venta'].dt.year < current_year]
        
        if not df_current.empty:
            st.markdown(f"**Detalle del Año Actual ({current_year})**")
            df_show = df_current[['fecha_venta', 'pedido', 'sku', 'producto', 'categoria', 'precio_unitario', 'cantidad', 'subtotal']].copy()
            df_show['fecha_venta'] = df_show['fecha_venta'].dt.strftime('%d/%m/%Y')
            df_show.rename(columns={
                'fecha_venta': 'Fecha', 
                'pedido': 'N° pedido',
                'sku': 'SKU',
                'producto': 'Producto', 
                'categoria': 'Categoría', 
                'precio_unitario': 'Precio Unit.', 
                'cantidad': 'Cant.', 
                'subtotal': 'Subtotal'
            }, inplace=True)
            st.dataframe(df_show, use_container_width=True, hide_index=True)
            
        if not df_past.empty:
            st.markdown("**Resumen de Años Anteriores**")
            df_past['Año'] = df_past['fecha_venta'].dt.year
            df_summary = df_past.groupby(['Año', 'categoria'])['subtotal'].sum().reset_index()
            df_summary.rename(columns={'categoria': 'Categoría', 'subtotal': 'Total Ventas (S/)'}, inplace=True)
            df_summary = df_summary.sort_values(by=['Año'], ascending=False)
            st.dataframe(df_summary, use_container_width=True, hide_index=True)
            
    except Exception as e:
        st.error(f"Error al obtener historial: {e}")

# ==========================================
# 📡 RESOLUTOR API PARA LIDs E INTENTO DE VERIFICACIÓN
# ==========================================
def resolver_telefono_api(lid, session):
    if not lid: return None
    try:
        lid_safe = lid.replace('@', '%40')
        url = f"{url_waha('contactos')}/api/{session}/lids/{lid_safe}"
        headers = {"Content-Type": "application/json"}
        if WAHA_KEY: headers["X-Api-Key"] = WAHA_KEY
        
        r = requests.get(url, headers=headers, timeout=5)
        if r.status_code == 200:
            data = r.json()
            pn = data.get('pn')
            if pn:
                pn_clean = pn.split('@')[0]
                url_check = f"{url_waha('contactos')}/api/contacts/check-exists"
                params = {"session": session, "phone": pn_clean}
                r_check = requests.get(url_check, params=params, headers=headers, timeout=5)
                
                if r_check.status_code == 200 and r_check.json().get('numberExists', False):
                    return pn_clean
                return pn_clean 
    except: pass
    return None

def mandar_mensaje_api(telefono, texto, sesion):
    try:
        telefono_str = str(telefono).strip()
        
        if telefono_str.endswith("@lid") or telefono_str.startswith("LID_"):
            lid_number = telefono_str.replace("LID_", "").replace("@lid", "")
            chat_id = f"{lid_number}@lid"
        else:
            res_norm = normalizar_telefono_maestro(telefono_str)
            if isinstance(res_norm, dict):
                telefono_final = res_norm.get('db') 
            else:
                telefono_final = str(res_norm) if res_norm else "".join(filter(str.isdigit, str(telefono)))
                
            if not telefono_final: return False, "Número inválido"
            chat_id = f"{telefono_final}@c.us"

        url = f"{url_waha('enviar_texto')}/api/sendText"
        headers = {"Content-Type": "application/json"}
        if WAHA_KEY: headers["X-Api-Key"] = WAHA_KEY
        
        payload = {"session": sesion, "chatId": chat_id, "text": texto}
        r = requests.post(url, json=payload, headers=headers, timeout=10)
        
        if r.status_code in [200, 201]: return True, ""
        return False, r.text
    except Exception as e:
        return False, str(e)
    
def _enviar_desde_chat(chat_actual, destino, sesion, texto):
    """Envía y deja constancia del fallo en session_state (con el texto) para reintentar."""
    k_fallo = f"chat_fallido_{chat_actual}"
    ok, res = mandar_mensaje_api(destino, texto, sesion)
    if ok:
        st.session_state.pop(k_fallo, None)
    else:
        print(f"[chat] fallo al enviar a {destino} ({sesion}): {res}", flush=True)
        st.session_state[k_fallo] = {"texto": texto, "error": str(res) or "sin respuesta",
                                     "destino": destino, "sesion": sesion}
    return ok

def _on_submit_chat(chat_actual, destino, sesion):
    texto = st.session_state.get(f"chatin_{chat_actual}")
    if texto and texto.strip():
        _enviar_desde_chat(chat_actual, destino, sesion, texto)

def icono_ack(estado):
    """Check de WhatsApp de un mensaje nuestro según mensajes.estado_waha (lo actualiza el webhook con cada ack)."""
    clase, icono, ayuda = {
        'enviado': ('check-sent', '✓', 'Enviado'),
        'recibido': ('check-sent', '✓✓', 'Entregado'),
        'leido': ('check-read', '✓✓', 'Leído'),
        'reproducido': ('check-read', '✓✓', 'Reproducido'),
        'error': ('check-sent', '⚠️', 'WhatsApp no pudo enviarlo'),
    }.get(estado, ('check-sent', '🕒', 'Sin confirmación de WhatsApp'))
    return f"<span class='{clase}' title='{ayuda}'>{icono}</span>"

def get_table_name(conn):
    try:
        conn.execute(text("SELECT 1 FROM clientes LIMIT 1"))
        return "clientes"
    except:
        return "\"Clientes\""

# ==========================================
# 🕵️ VIGÍA INVISIBLE
# ==========================================
try:
    run_poller = st.fragment(run_every=3) 
except AttributeError:
    run_poller = lambda f: f

@run_poller
def poller_cambios_db():
    st.markdown("<div style='display:none;'>vigia_activo</div>", unsafe_allow_html=True)
    try:
        with engine.connect() as conn: 
            conn.commit() 
            version_actual = conn.execute(text("SELECT version FROM sync_estado WHERE id = 1")).scalar() or 0
            if 'db_version' not in st.session_state:
                st.session_state['db_version'] = version_actual
            elif st.session_state['db_version'] != version_actual:
                st.session_state['db_version'] = version_actual
                st.rerun()
    except Exception: pass

def _panel_envio_chat(e):
    """Courier y estado del envío por motorizado de la última venta (se cambia por pedido)."""
    import envios_moto
    st.markdown(f"##### 🛵 Envío del pedido #{e.id_venta}")
    st.caption(envios_moto.resumen_texto(e))
    k = f"chat_envio_{e.id_venta}"
    c1, c2, c3 = st.columns([1.2, 1.2, 1])
    opciones = list(envios_moto.COURIERS)
    nuevo = c1.selectbox("Courier", opciones, index=opciones.index(e.courier) if e.courier in opciones else 0,
                         format_func=envios_moto.COURIERS.get, key=f"{k}_c")
    extra = {}
    if nuevo == 'ESERVICE':
        extra['tarifa'] = c2.number_input("Tarifa E-service (S/)", min_value=0.0, step=1.0, key=f"{k}_t",
                                          value=float(e.costo_servicio) if e.courier == 'ESERVICE' and e.costo_servicio is not None
                                          else envios_moto.TARIFA_ESERVICE)
    else:
        extra['envio_paga'] = c2.selectbox("Envío", ['cliente', 'incluido'], format_func=envios_moto.ENVIO_PAGA.get,
                                           index=1 if e.envio_paga == 'incluido' else 0, key=f"{k}_p")
        if extra['envio_paga'] == 'incluido':
            cob = getattr(e, 'cobrado_cliente', None)
            extra['cobrado_cliente'] = c2.number_input("Cobrado al cliente por el envío (S/)", min_value=0.0, step=1.0,
                                                       value=float(cob) if cob is not None else 0.0, key=f"{k}_cob")
            extra['costo_estimado'] = c2.number_input("Pagaremos al conductor, aprox. (S/)", min_value=0.0, step=1.0,
                                                      value=float(e.costo_servicio) if e.costo_servicio is not None and e.courier != 'ESERVICE'
                                                      else 0.0, key=f"{k}_est")
    if c3.button("💾 Guardar", key=f"{k}_g"):
        envios_moto.cambiar_courier(e.id_venta, nuevo, **extra)
        st.rerun()
    if e.courier != 'ESERVICE' and e.estado not in ('entregado', 'devuelto'):
        d1, d2 = st.columns(2)
        if d1.button("🛣️ En camino", key=f"{k}_r"):
            envios_moto.marcar(e.id_venta, 'en_ruta')
            st.rerun()
        if d2.button("✅ Entregado", key=f"{k}_e"):
            envios_moto.marcar(e.id_venta, 'entregado')
            st.rerun()


def render_boton_chat(row, cat, chat_actual, cambiar_chat_func):
    c_id = row['chat_id']
    c_leidos = row['no_leidos']
    icono = "🔴" if c_leidos > 0 else "👤"
    texto_leidos = f" **({c_leidos})**" if c_leidos > 0 else ""
    
    indicador_envio = ""
    if 'tipo_envio' in row and pd.notna(row['tipo_envio']):
        te = str(row['tipo_envio']).upper()
        if te == 'MOTO': indicador_envio = " 🟢(Moto)"
        elif te == 'AGENCIA': indicador_envio = " 🔵(Age)"
        else: indicador_envio = " 🟣(Otro)"
        
    extra = f" [{row['estado']}]" if cat in ["📁 Otros Estados", "🔴 Mensajes Nuevos"] and pd.notna(row['estado']) else ""
    
    nombre_mostrar = nombre_con_marcas(row['nombre'], bool(row.get('es_conflictivo')), bool(row.get('es_comprador'))) \
        if (row.get('es_conflictivo') or row.get('es_comprador')) else row['nombre']
    label = f"{icono} {nombre_mostrar}{indicador_envio}{extra}{texto_leidos}"
    tipo = "primary" if str(chat_actual) == str(c_id) else "secondary"
    st.button(label, key=f"c_{c_id}", use_container_width=True, type=tipo, on_click=cambiar_chat_func, args=(c_id,))

# ==========================================
# VISTA PRINCIPAL
# ==========================================
def render_chat():
    c_tit, c_time = st.columns([80, 20])
    c_tit.title("💬 Chat Center")
    
    lima_time = datetime.now()
    c_time.caption(f"🔄 {lima_time.strftime('%H:%M:%S')}")

    poller_cambios_db()

    # --- SUBPESTAÑAS: chats de clientes / grupos (los grupos viven en otra tabla) ---
    from views import chats_grupos
    n_grupos = chats_grupos.contar_no_leidos()
    etiquetas = {"chats": "💬 Chats", "grupos": f"👥 Grupos ({n_grupos})" if n_grupos else "👥 Grupos"}
    vista = st.segmented_control("Vista", list(etiquetas), default="chats", format_func=etiquetas.get,
                                 key="chat_subpestana", label_visibility="collapsed")
    if vista == "grupos":
        chats_grupos.render_grupos(obtener_archivos_mensajes)
        return
    asegurar_columnas_perfil()

    try:
        with engine.connect() as conn:
            df_etapas = pd.read_sql(text("SELECT id_etapa, grupo, subgrupo FROM EtapasCliente WHERE activo = TRUE"), conn)
            
        if not df_etapas.empty:
            todos_los_estados = df_etapas['subgrupo'].tolist()
            mapa_subgrupo_id = dict(zip(df_etapas['subgrupo'], df_etapas['id_etapa']))
            
            estados_e0 = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 0']['subgrupo'].tolist()
            estados_e1 = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 1']['subgrupo'].tolist()
            estados_e2 = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 2']['subgrupo'].tolist()
            estados_e3 = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 3']['subgrupo'].tolist()
            estados_e4 = df_etapas[df_etapas['grupo'].str.lower() == 'etapa 4']['subgrupo'].tolist()
        else:
            raise Exception("Tabla vacía")
    except Exception:
        todos_los_estados = ["Sin empezar", "Responder duda", "Interesado en venta", "Venta motorizado", "En camino moto", "Pendiente agradecer"]
        mapa_subgrupo_id = {}
        estados_e0 = ["Sin empezar"]
        estados_e1 = ["Responder duda", "Interesado en venta", "Proveedor nacional", "Proveedor internacional"]
        estados_e2 = ["Venta motorizado", "Venta agencia", "Venta express moto", "Recojo en Almacen"]
        estados_e3 = ["En camino moto", "En camino agencia", "Contraentrega agencia"]
        estados_e4 = ["Pendiente agradecer", "Problema post"]

    def cambiar_chat(chat_id):
        st.session_state['chat_actual_id'] = str(chat_id)

    if 'chat_actual_id' not in st.session_state:
        st.session_state['chat_actual_id'] = None

    chat_actual = st.session_state['chat_actual_id']
    col_lista, col_chat = st.columns([35, 65])

    # --- BANDEJA DE ENTRADA ---
    with col_lista:
        c_h1, c_h2 = st.columns([85, 15])
        with c_h1:
            st.subheader("Bandeja")
        with c_h2:
            with st.expander("🧹"):
                if st.button("✅ Confirmar", help="Marcar TODO como leído", use_container_width=True):
                    with engine.begin() as conn:
                        conn.execute(text("UPDATE mensajes SET leido = TRUE WHERE leido = FALSE AND tipo = 'ENTRANTE'"))
                    st.rerun()

        with st.expander("➕ Iniciar Nuevo Chat"):
            with st.form("form_nuevo_chat", clear_on_submit=True):
                nuevo_numero = st.text_input("Número (con código de país, ej: 51999888777):")
                nueva_sesion = st.selectbox(
                    "Línea de envío:", 
                    options=["principal", "default"], 
                    format_func=lambda x: "📱 KM (Principal)" if x == "principal" else "👓 LENTES (Default)"
                )
                nuevo_mensaje = st.text_area("Mensaje inicial:")
                btn_enviar_nuevo = st.form_submit_button("Enviar Mensaje", type="primary", use_container_width=True)

                if btn_enviar_nuevo:
                    if not nuevo_numero.strip() or not nuevo_mensaje.strip():
                        st.error("Ingresa el número y el mensaje.")
                    else:
                        ok, res = mandar_mensaje_api(nuevo_numero, nuevo_mensaje, nueva_sesion)
                        if ok:
                            res_norm = normalizar_telefono_maestro(nuevo_numero)
                            num_final = res_norm.get('db') if isinstance(res_norm, dict) else str(res_norm)
                            if not num_final:
                                num_final = "".join(filter(str.isdigit, str(nuevo_numero)))
                                
                            st.session_state['chat_actual_id'] = num_final
                            st.success("Enviado. Cargando chat...")
                            time.sleep(1.5) 
                            st.rerun()
                        else:
                            st.error(f"Error al enviar: {res}")

        try:
            with engine.connect() as conn:
                conn.commit() 
                tabla = get_table_name(conn)
                busqueda = st.text_input("🔍 Buscar:", placeholder="Nombre o teléfono...")
                
                # --- NUEVA CONSULTA MAESTRA OPTIMIZADA (SIN OR-JOIN NI SUBCONSULTAS CORRELACIONADAS) ---
                query = f"""
                    WITH chat_summary AS (
                        -- 1. Agrupar mensajes por teléfono
                        SELECT 
                            telefono, 
                            MAX(fecha) as ultima_interaccion, 
                            SUM(CASE WHEN leido = FALSE AND tipo = 'ENTRANTE' THEN 1 ELSE 0 END) as no_leidos 
                        FROM mensajes 
                        WHERE telefono IS NOT NULL
                        GROUP BY telefono
                    ),
                    mapa_telefonos AS (
                        -- 2. Desglosar telefono y lid en una lista vertical indexable (Elimina el lento OR en el JOIN)
                        SELECT telefono AS identificador, id_cliente 
                        FROM telefonoscliente 
                        WHERE activo = TRUE AND telefono IS NOT NULL AND telefono != ''
                        UNION
                        SELECT lid AS identificador, id_cliente 
                        FROM telefonoscliente 
                        WHERE activo = TRUE AND lid IS NOT NULL AND lid != ''
                    ),
                    mapped_chats AS (
                        -- 3. Cruce instantáneo mediante Hash Join directo
                        SELECT 
                            cs.telefono, 
                            cs.ultima_interaccion, 
                            cs.no_leidos, 
                            mt.id_cliente 
                        FROM chat_summary cs 
                        LEFT JOIN mapa_telefonos mt ON cs.telefono = mt.identificador
                    ),
                    chat_list AS (
                        -- 4. Consolidar usando el chat_id
                        SELECT 
                            COALESCE(CAST(id_cliente AS VARCHAR), telefono) as chat_id, 
                            MAX(id_cliente) as id_cliente, 
                            MAX(telefono) as telefono_contacto, 
                            MAX(ultima_interaccion) as ultima_interaccion, 
                            SUM(no_leidos) as no_leidos 
                        FROM mapped_chats 
                        GROUP BY COALESCE(CAST(id_cliente AS VARCHAR), telefono)
                    ),
                    UltimaDireccion AS (
                        -- 5. Pre-calcular el tipo de envío una sola vez para toda la tabla
                        SELECT DISTINCT ON (id_cliente) 
                            id_cliente, 
                            tipo_envio
                        FROM direcciones 
                        WHERE activo = TRUE 
                        ORDER BY id_cliente, es_principal DESC, id_direccion DESC
                    )
                    SELECT 
                        COALESCE(cl.chat_id, CAST(c.id_cliente AS VARCHAR)) as chat_id, 
                        COALESCE(cl.id_cliente, c.id_cliente) as id_cliente, 
                        cl.telefono_contacto, 
                        cl.ultima_interaccion, 
                        COALESCE(cl.no_leidos, 0) as no_leidos, 
                        c.nombre_corto, 
                        c.estado, 
                        c.nivel_zombie, 
                        c.ultimo_msg_zombie, 
                        COALESCE(c.es_conflictivo, FALSE) as es_conflictivo, 
                        COALESCE(c.es_comprador, FALSE) as es_comprador, 
                        dir.tipo_envio, 
                        CASE 
                            WHEN c.nombre_corto IS NOT NULL AND c.nombre_corto != '' THEN c.nombre_corto 
                            WHEN cl.telefono_contacto IS NOT NULL THEN cl.telefono_contacto 
                            ELSE 'Desconocido' 
                        END as nombre 
                    FROM chat_list cl 
                    FULL OUTER JOIN {tabla} c ON cl.id_cliente = c.id_cliente AND c.activo = TRUE 
                    LEFT JOIN UltimaDireccion dir ON COALESCE(cl.id_cliente, c.id_cliente) = dir.id_cliente
                    WHERE (c.activo = TRUE OR cl.chat_id IS NOT NULL)
                """
                
                if busqueda:
                    busqueda_limpia = "".join(filter(str.isdigit, busqueda))
                    filtro = f" AND (COALESCE(c.nombre_corto,'') ILIKE '%{busqueda}%'"
                    if busqueda_limpia: filtro += f" OR COALESCE(cl.telefono_contacto, c.telefono, '') ILIKE '%{busqueda_limpia}%' OR EXISTS (SELECT 1 FROM telefonoscliente tc WHERE tc.id_cliente = COALESCE(cl.id_cliente, c.id_cliente) AND tc.telefono ILIKE '%{busqueda_limpia}%'))"
                    else: filtro += ")"
                    query += filtro
                
                query += " ORDER BY no_leidos DESC, (CASE WHEN c.estado IS NULL OR TRIM(c.estado) = '' OR TRIM(c.estado) ILIKE 'sin empezar' THEN 1 ELSE 0 END) ASC, ultima_interaccion DESC NULLS LAST LIMIT 1000"
                
                df_clientes = pd.read_sql(text(query), conn)

            with st.container(height=600):
                if df_clientes.empty:
                    st.info("No se encontraron chats.")
                else:
                    cat_map = {
                        "💰 Venta realizada": estados_e2,
                        "🗣️ Conversación": estados_e1,
                        "🚚 En camino": estados_e3,
                        "🛡️ Post-Venta": estados_e4,
                        "🆕 Sin empezar": estados_e0
                    }
                    
                    def asignar_categoria(row):
                        if row['no_leidos'] > 0: return "🔴 Mensajes Nuevos"
                        estado_raw = row['estado']
                        if not estado_raw or str(estado_raw).strip() == "": return "🆕 Sin empezar"
                        
                        estado_clean = str(estado_raw).strip().lower()
                        for cat, estados in cat_map.items():
                            estados_clean = [str(e).strip().lower() for e in estados]
                            if estado_clean in estados_clean: return cat
                        return "📁 Otros Estados"
                        
                    df_clientes['categoria'] = df_clientes.apply(asignar_categoria, axis=1)
                    
                    orden_categorias = [
                        "🔴 Mensajes Nuevos",
                        "💰 Venta realizada", 
                        "🗣️ Conversación", 
                        "🚚 En camino", 
                        "🛡️ Post-Venta", 
                        "📁 Otros Estados",
                        "🆕 Sin empezar"
                    ]

                    for cat in orden_categorias:
                        df_cat = df_clientes[df_clientes['categoria'] == cat]
                        if not df_cat.empty:
                            if cat == "🆕 Sin empezar":
                                df_cat = df_cat.head(30)
                                
                            no_leidos_cat = int(df_cat['no_leidos'].sum())
                            badge = f" :red-background[**{no_leidos_cat}**]" if no_leidos_cat > 0 else ""
                            chat_activo_aqui = str(chat_actual) in df_cat['chat_id'].astype(str).values
                            
                            expandido = (cat == "🔴 Mensajes Nuevos") or chat_activo_aqui or (cat == "💰 Venta realizada")
                            
                            with st.expander(f"{cat} ({len(df_cat)}){badge}", expanded=expandido):
                                # Subdivisión "En Camino" por tipo de envío
                                if cat == "🚚 En camino":
                                    for te in ['MOTO', 'AGENCIA', 'OTROS']:
                                        if te == 'OTROS':
                                            df_sub = df_cat[~df_cat['tipo_envio'].str.upper().isin(['MOTO', 'AGENCIA'])]
                                        else:
                                            df_sub = df_cat[df_cat['tipo_envio'].str.upper() == te]
                                            
                                        if not df_sub.empty:
                                            st.markdown(f"<div style='font-size: 11px; color: #777; margin-top: 10px; margin-bottom: 2px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.5px;'>📌 {te}</div>", unsafe_allow_html=True)
                                            for _, row in df_sub.iterrows():
                                                render_boton_chat(row, cat, chat_actual, cambiar_chat)
                                                
                                # Subdivisión por subestados para Conversación, Ventas y Post-Venta
                                elif cat in ["🗣️ Conversación", "💰 Venta realizada", "🛡️ Post-Venta"]:
                                    if cat == "🗣️ Conversación": sub_estados = estados_e1
                                    elif cat == "💰 Venta realizada": sub_estados = estados_e2
                                    elif cat == "🛡️ Post-Venta": sub_estados = estados_e4
                                    
                                    for sub in sub_estados:
                                        df_sub = df_cat[df_cat['estado'].str.lower().str.strip() == str(sub).strip().lower()]
                                        if not df_sub.empty:
                                            st.markdown(f"<div style='font-size: 11px; color: #777; margin-top: 10px; margin-bottom: 2px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.5px;'>📌 {sub}</div>", unsafe_allow_html=True)
                                            for _, row in df_sub.iterrows():
                                                render_boton_chat(row, cat, chat_actual, cambiar_chat)
                                else:
                                    for _, row in df_cat.iterrows():
                                        render_boton_chat(row, cat, chat_actual, cambiar_chat)

        except Exception as e:
            st.error(f"Error cargando lista: {e}")

    # --- CHAT ---
    with col_chat:
        if not chat_actual:
            st.info("👈 Selecciona un chat.")
        else:
            try:
                es_cliente = str(chat_actual).isdigit() and len(str(chat_actual)) < 10

                # 🚀 SÚPER OPTIMIZACIÓN: 1 SOLA CONEXIÓN PARA TODO EL PANEL DE CHAT (Max Velocidad)
                with engine.connect() as conn:
                    conn.commit()
                    
                    if es_cliente:
                        info = conn.execute(text(f"SELECT * FROM {tabla} WHERE id_cliente=:id"), {"id": int(chat_actual)}).fetchone()
                    else:
                        info = conn.execute(text(f"SELECT * FROM {tabla} WHERE telefono=:t"), {"t": chat_actual}).fetchone()

                    # BLOQUE DE RESOLUCIÓN DE LIDs ELIMINADO PARA MÁXIMA VELOCIDAD
                    # (Ya no se ralentizará intentando resolver números ocultos)

                    tels_condition = """
                        SELECT telefono FROM telefonoscliente WHERE id_cliente = :id AND telefono IS NOT NULL AND activo = TRUE
                        UNION
                        SELECT lid FROM telefonoscliente WHERE id_cliente = :id AND lid IS NOT NULL AND activo = TRUE
                    """ if es_cliente else "SELECT :id"
                    param_id = int(chat_actual) if es_cliente else chat_actual
                    
                    unreads_query = conn.execute(text(f"SELECT COUNT(*), MAX(session_name) FROM mensajes WHERE telefono IN ({tels_condition}) AND tipo='ENTRANTE' AND leido=FALSE"), {"id": param_id}).fetchone()
                    
                    if unreads_query and unreads_query[0] > 0:
                        sesion_unread = unreads_query[1] if unreads_query[1] else 'default'
                        conn.execute(text(f"UPDATE mensajes SET leido=TRUE WHERE telefono IN ({tels_condition}) AND tipo='ENTRANTE'"), {"id": param_id})
                        conn.commit()
                        
                        tels_api = conn.execute(text(f"SELECT telefono FROM mensajes WHERE telefono IN ({tels_condition}) GROUP BY telefono"), {"id": param_id}).fetchall()
                        for r_t in tels_api:
                            try: 
                                threading.Thread(target=marcar_leido_waha, args=(r_t[0], sesion_unread)).start()
                            except Exception as e:
                                print(f"Error marcando leído: {e}")

                    nombre = info.nombre_corto if info and info.nombre_corto else chat_actual
                    perfil_conf = bool(getattr(info, 'es_conflictivo', False)) if info else False
                    perfil_comp = bool(getattr(info, 'es_comprador', False)) if info else False
                    perfil_detalle = (getattr(info, 'detalle_personalidad', None) or "") if info else ""
                    perfil_ia = (getattr(info, 'perfil_ia', None) or "") if info else ""
                    perfil_ia_fecha = getattr(info, 'perfil_ia_fecha', None) if info else None
                    if perfil_conf or perfil_comp:
                        nombre = nombre_con_marcas(nombre, perfil_conf, perfil_comp)
                    estado_actual_cliente = info.estado if info and hasattr(info, 'estado') and info.estado else "Sin empezar"
                    
                    dir_info = None
                    venta_info = None
                    if info:
                        dir_info = conn.execute(text("""
                            SELECT tipo_envio, distrito, direccion_texto, referencia, gps_link, observacion, 
                                   dni_receptor, agencia_nombre, sede_entrega, nombre_receptor, telefono_receptor, id_direccion
                            FROM direcciones 
                            WHERE id_cliente = :id AND activo = TRUE 
                            ORDER BY es_principal DESC, id_direccion DESC LIMIT 1
                        """), {"id": int(info.id_cliente)}).fetchone()
                        
                        venta_info = conn.execute(text("""
                            SELECT id_venta, pendiente_pago FROM Ventas 
                            WHERE id_cliente = :id AND anulado = FALSE 
                            ORDER BY id_venta DESC LIMIT 1
                        """), {"id": int(info.id_cliente)}).fetchone()

                    pendiente_pago = float(venta_info.pendiente_pago) if venta_info and venta_info.pendiente_pago else 0.0
                    # 🛵 envío por motorizado de la última venta (courier por pedido: E-service / InDriver / otro)
                    envio_info = None
                    if venta_info:
                        try:
                            import envios_moto
                            envio_info = envios_moto.de_ventas(conn, [venta_info.id_venta]).get(venta_info.id_venta)
                        except Exception:
                            envio_info = None
                    
                    sub_detalles = ""
                    if dir_info:
                        if dir_info.tipo_envio == "MOTO":
                            sub_detalles = f"📍 {dir_info.distrito or ''}"
                        elif dir_info.tipo_envio == "AGENCIA":
                            sub_detalles = f"🏢 {dir_info.agencia_nombre or ''} {dir_info.sede_entrega or ''}"
                        elif dir_info.tipo_envio == "OTROS":
                            sub_detalles = f"📦 {dir_info.observacion or ''}"
                        
                        if len(sub_detalles) > 45:
                            sub_detalles = sub_detalles[:42] + "..."
                    if envio_info is not None and envio_info.estado not in ('entregado', 'devuelto'):
                        import envios_moto
                        sub_detalles = (sub_detalles + " · " if sub_detalles else "") + \
                            f"{envios_moto.COURIERS.get(envio_info.courier, '')} {envios_moto.ESTADOS.get(envio_info.estado, '')}"

                    # --- CARGA OPTIMIZADA DE MENSAJES ---
                    if es_cliente:
                        tels_query = """
                            SELECT telefono FROM telefonoscliente WHERE id_cliente = :chat_id AND telefono IS NOT NULL AND activo = TRUE
                            UNION 
                            SELECT lid FROM telefonoscliente WHERE id_cliente = :chat_id AND lid IS NOT NULL AND activo = TRUE
                        """
                        where_clause = f"telefono IN ({tels_query})"
                        params = {"chat_id": int(chat_actual)}
                    else:
                        where_clause = "telefono = :chat_id"
                        params = {"chat_id": str(chat_actual)}

                    # Sin archivo_data: los archivos (fotos/audios) se cargan aparte desde una caché en RAM limitada,
                    # así cada recarga del chat no vuelve a traer varios MB desde la base.
                    msgs = pd.read_sql(text(f"""
                        SELECT * FROM (
                            SELECT id_mensaje, telefono, contenido, fecha, tipo, estado_waha, session_name,
                                   reply_content, (archivo_data IS NOT NULL) AS tiene_archivo
                            FROM mensajes
                            WHERE {where_clause}
                            ORDER BY fecha DESC LIMIT 60
                        ) sub ORDER BY fecha ASC
                    """), conn, params=params)
                    media_por_id = obtener_archivos_mensajes(
                        conn, msgs.loc[msgs['tiene_archivo'], 'id_mensaje'].tolist() if not msgs.empty else [])
                    
                    # Recuperar info de teléfonos para el selector en la misma conexión
                    tels_data = pd.DataFrame()
                    if es_cliente:
                        tels_data = pd.read_sql(text("""
                            SELECT telefono, alias, lid 
                            FROM telefonoscliente 
                            WHERE id_cliente = :id AND activo = TRUE
                        """), conn, params={"id": int(chat_actual)})

                # --- CONTROL DE ZONA HORARIA LIMA ---
                if not msgs.empty and 'fecha' in msgs.columns:
                    msgs['fecha'] = pd.to_datetime(msgs['fecha'])
                    if msgs['fecha'].dt.tz is not None:
                        msgs['fecha'] = msgs['fecha'].dt.tz_localize(None)

                badge_deuda = f"<span style='color: #856404; background-color: #ffeeba; padding: 2px 6px; border-radius: 4px; font-weight: bold; font-size: 13px; margin-left: 10px;'>⚠️ Cobrar: S/ {pendiente_pago:.2f}</span>" if pendiente_pago > 0 else ""
                
                if sub_detalles or badge_deuda:
                    st.markdown(f"### 👤 {nombre} <span style='font-size: 15px; font-weight: 400; color: #777; margin-left: 8px;'>{sub_detalles}</span> {badge_deuda}", unsafe_allow_html=True)
                else:
                    st.subheader(f"👤 {nombre}")
                
                # --- PERFIL DEL CLIENTE (conflictiva / compradora / personalidad) ---
                if perfil_detalle.strip():
                    if perfil_conf:
                        st.error(f"♦️ **Personalidad:** {perfil_detalle}")
                    elif perfil_comp:
                        st.success(f"🌟 **Personalidad:** {perfil_detalle}")
                    else:
                        st.info(f"🧠 **Personalidad:** {perfil_detalle}")
                elif perfil_conf:
                    st.error("♦️ **Persona conflictiva**")
                if perfil_ia.strip():
                    fecha_txt = f" · {perfil_ia_fecha:%d/%m/%Y}" if perfil_ia_fecha else ""
                    with st.expander(f"🤖 Perfil hecho por Claude (IA){fecha_txt}", expanded=False):
                        st.markdown(perfil_ia.replace("\n", "  \n"))
                        st.caption("Generado automáticamente a partir del chat y las compras. No lo escribió una persona del equipo.")

                c_head_1, c_head_2, c_head_3 = st.columns([25, 40, 35])
                with c_head_1:
                    st.caption("🗂️ Chat Unificado" if es_cliente else f"📱 {chat_actual}")
                    if info:
                        with st.popover("🧠 Perfil", use_container_width=True):
                            with st.form(f"perfil_{info.id_cliente}", border=False):
                                p_conf = st.checkbox("♦️ Persona conflictiva", value=perfil_conf)
                                st.checkbox("🌟 Persona compradora", value=perfil_comp, disabled=True, help=REGLA_COMPRADOR)
                                p_det = st.text_area("Detalle de personalidad", value=perfil_detalle, height=120,
                                                     placeholder="Ej.: pide muchas fotos antes de decidir, prefiere audios, regatea...")
                                st.caption("La 🌟 se pone y quita sola según las compras. Las marcas van al inicio del nombre del panel y de Google Contacts (se ven en el WhatsApp del celular).")
                                if st.form_submit_button("💾 Guardar perfil", type="primary", use_container_width=True):
                                    try:
                                        aviso = guardar_perfil_cliente(int(info.id_cliente), p_conf, p_det)
                                        if aviso:
                                            st.session_state['aviso_perfil'] = aviso
                                        st.rerun()
                                    except Exception as e:
                                        st.error(f"Error al guardar el perfil: {e}")
                    if st.session_state.get('aviso_perfil'):
                        st.caption(st.session_state.pop('aviso_perfil'))
                
                with c_head_2:
                    opciones_selectbox = todos_los_estados.copy()
                    estado_actual_clean = str(estado_actual_cliente).strip().lower()
                    opciones_clean = [str(e).strip().lower() for e in opciones_selectbox]
                    
                    if estado_actual_clean in opciones_clean:
                        idx_estado = opciones_clean.index(estado_actual_clean)
                    else:
                        opciones_selectbox.insert(0, estado_actual_cliente)
                        idx_estado = 0
                    
                    # Cada vez que el estado cambia en la base se dibuja un selector NUEVO (otra clave): lo que el navegador
                    # recordaba del anterior ya no puede volver a guardarse (29 y 30-dic: Zaida y Mei).
                    if st.session_state.get(f"st_db_{chat_actual}") != estado_actual_clean:
                        st.session_state[f"st_db_{chat_actual}"] = estado_actual_clean
                        st.session_state[f"st_ver_{chat_actual}"] = st.session_state.get(f"st_ver_{chat_actual}", 0) + 1
                    clave_st = f"st_{chat_actual}_{st.session_state.get(f'st_ver_{chat_actual}', 0)}"
                    nuevo_estado = st.selectbox("Estado del Cliente:", opciones_selectbox, index=idx_estado, key=clave_st, label_visibility="collapsed")
                    id_cli_estado = int(info.id_cliente) if info else None

                    def _otro_selector():
                        st.session_state[f"st_ver_{chat_actual}"] = st.session_state.get(f"st_ver_{chat_actual}", 0) + 1

                    def _guardar_estado(saldar=()):
                        try:
                            ok = estado_cliente.cambiar(id_cli_estado, estado_actual_cliente, nuevo_estado, mapa_subgrupo_id.get(nuevo_estado),
                                                        "Chat", saldar)
                        except Exception as e:
                            st.error(f"Error al actualizar estado: {e}")
                            return
                        if not ok:
                            st.toast("⚠️ El estado de este cliente cambió mientras tanto: no se guardó. Revisa el actual.")
                            _otro_selector()
                        st.rerun()

                    if str(nuevo_estado).strip().lower() != estado_actual_clean and id_cli_estado:
                        rango = {str(e).strip().lower(): n for n, es in enumerate((estados_e0, estados_e1, estados_e2, estados_e3, estados_e4)) for e in es}
                        r_de, r_a = rango.get(estado_actual_clean), rango.get(str(nuevo_estado).strip().lower())
                        con_saldo = estado_cliente.ventas_con_saldo(id_cli_estado) if r_a == 0 else []
                        if con_saldo or (r_de is not None and r_a is not None and r_a < r_de):
                            # retrocede de etapa (o queda dinero por cobrar): nada se guarda hasta confirmarlo
                            with st.container(border=True):
                                st.warning(f"¿Regresar a **{nombre}** de «{estado_actual_cliente}» a «{nuevo_estado}»? Es una etapa anterior."
                                           if r_de is not None and r_a is not None and r_a < r_de else
                                           f"¿Pasar a **{nombre}** a «{nuevo_estado}»? Tiene un saldo por cobrar.")
                                saldar = []
                                for v_s in con_saldo:
                                    if st.checkbox(f"La venta #{v_s['id_venta']} ya se cobró: poner su saldo de S/ {float(v_s['saldo']):.2f} en S/ 0",
                                                   value=bool(v_s['entregada'] or r_de == 4), key=f"{clave_st}_s{v_s['id_venta']}"):
                                        saldar.append(v_s['id_venta'])
                                    elif not v_s['entregada']:
                                        st.caption(f"La venta #{v_s['id_venta']} no figura como entregada: conserva su saldo.")
                                c_si, c_no = st.columns(2)
                                if c_si.button("✅ Sí, cambiar", key=f"{clave_st}_si", use_container_width=True):
                                    _guardar_estado(saldar)
                                c_no.button("Cancelar", key=f"{clave_st}_no", type="primary", use_container_width=True, on_click=_otro_selector)
                        else:
                            _guardar_estado()
                    elif str(nuevo_estado).strip().lower() != estado_actual_clean:
                        # número que todavía no es cliente: se crea con ese estado
                        try:
                            with engine.begin() as conn:
                                # Número oculto (LID): el teléfono queda vacío y el LID va en su propia columna
                                chat_es_lid = es_lid(chat_actual)
                                tel_nuevo = None if chat_es_lid else str(chat_actual)
                                lid_nuevo = lid_canonico(chat_actual) if chat_es_lid else None
                                res = conn.execute(text(f"""
                                    INSERT INTO {tabla} (nombre_corto, telefono, whatsapp_internal_id, estado, id_etapa, activo, fecha_registro) 
                                    VALUES (:nc, :t, :lid, :e, :id_etapa, TRUE, NOW()) 
                                    RETURNING id_cliente
                                """), {"nc": str(chat_actual), "t": tel_nuevo, "lid": lid_nuevo, "e": nuevo_estado, "id_etapa": mapa_subgrupo_id.get(nuevo_estado)})
                                nuevo_id = res.fetchone()[0]
                                conn.execute(text("INSERT INTO telefonoscliente (id_cliente, telefono, lid, es_principal) VALUES (:id, :t, :lid, TRUE)"),
                                             {"id": nuevo_id, "t": tel_nuevo, "lid": lid_nuevo})
                                st.session_state['chat_actual_id'] = str(nuevo_id)
                            st.rerun()
                        except Exception as e:
                            st.error(f"Error al actualizar estado: {e}")

                    if id_cli_estado:
                        with st.popover("🕘 Historial de estado", use_container_width=True):
                            try:
                                estado_cliente.asegurar()
                                cambios_est = estado_cliente.historial(id_cli_estado)
                            except Exception as e:
                                cambios_est = []
                                st.caption(f"No disponible: {e}")
                            for h_e in cambios_est:
                                st.markdown(f"**{h_e.fecha:%d-%m %H:%M}** · {h_e.antes or '—'} → **{h_e.despues or '—'}**  \n:gray[{h_e.origen}]")
                            if not cambios_est:
                                st.caption("Sin cambios desde el 30-dic-2026, cuando empezó este registro.")

                with c_head_3:
                    nivel_z = info.nivel_zombie if info and hasattr(info, 'nivel_zombie') and info.nivel_zombie is not None else 0
                    niveles_map = {
                        0: "🟢 Cliente Normal", 
                        1: f"🧟 Zombie Lvl 1 · {ZOMBIE_VENTANAS[1]}", 
                        2: f"🧟 Zombie Lvl 2 · {ZOMBIE_VENTANAS[2]}", 
                        3: f"🧟 Zombie Lvl 3 · {ZOMBIE_VENTANAS[3]}"
                    }
                    idx_z = nivel_z if nivel_z in niveles_map else 0
                    if st.session_state.get(f"zmb_db_{chat_actual}") not in (None, nivel_z):
                        st.session_state.pop(f"zmb_{chat_actual}", None)   # cambió fuera de esta pantalla (bot zombie)
                    st.session_state[f"zmb_db_{chat_actual}"] = nivel_z
                    
                    nuevo_nivel = st.selectbox(
                        "Etiqueta Zombie:", 
                        options=list(niveles_map.keys()), 
                        format_func=lambda x: niveles_map[x], 
                        index=list(niveles_map.keys()).index(idx_z), 
                        key=f"zmb_{chat_actual}", 
                        label_visibility="collapsed"
                    )
                    
                    if nuevo_nivel != nivel_z:
                        with engine.begin() as conn:
                            # el bot calcula el nivel por días: se fecha el inicio para que caiga en la ventana elegida
                            tiempo_update = (f", ultimo_msg_zombie = NOW() - INTERVAL '{fecha_inicio_para_nivel(nuevo_nivel)} days'"
                                             if nuevo_nivel > 0 else "")
                            if es_cliente:
                                conn.execute(text(f"UPDATE {tabla} SET nivel_zombie = :n {tiempo_update} WHERE id_cliente = :id"), {"n": nuevo_nivel, "id": int(chat_actual)})
                            else:
                                conn.execute(text(f"UPDATE {tabla} SET nivel_zombie = :n {tiempo_update} WHERE telefono = :t"), {"n": nuevo_nivel, "t": str(chat_actual)})
                        st.rerun()

                # =========================================
                # 🚀 MOTOR DE RENDERIZADO
                # =========================================
                html_blocks = []
                imagenes_galeria = []
                
                if not msgs.empty:
                    ultima_fecha = None
                    ahora_lima = datetime.now()
                    hoy = ahora_lima.date()
                    ayer = hoy - timedelta(days=1)

                    for _, m in msgs.iterrows():
                        try: fecha_msg = m['fecha'].date() if pd.notna(m['fecha']) else None
                        except: fecha_msg = None

                        if fecha_msg and fecha_msg != ultima_fecha:
                            if fecha_msg == hoy: texto_fecha = "Hoy"
                            elif fecha_msg == ayer: texto_fecha = "Ayer"
                            else: texto_fecha = fecha_msg.strftime("%d/%m/%Y")
                            html_blocks.append(f"<div class='date-separator'><span>{texto_fecha}</span></div>")
                            ultima_fecha = fecha_msg

                        es_mio = m['tipo'] in ['SALIENTE', 'SALIENTE_BOT', 'SALIENTE_PANEL']
                        clase_row = "msg-row msg-mio" if es_mio else "msg-row msg-otro"
                        clase_bub = "b-mio" if es_mio else "b-otro"
                        hora = m['fecha'].strftime("%H:%M") if pd.notna(m['fecha']) else ""
                        
                        icono_estado = ""
                        if es_mio:
                            estado = m.get('estado_waha', 'pendiente')
                            icono_estado = icono_ack(estado)

                        etiqueta_sess = ""
                        if 'session_name' in m and pd.notna(m['session_name']):
                            s_name = str(m['session_name']).strip().lower()
                            if s_name == 'principal': etiqueta_sess = "<span class='session-tag'>KM</span>"
                            elif s_name == 'default': etiqueta_sess = "<span class='session-tag'>LENTES</span>"

                        reply_html = ""
                        if pd.notna(m.get('reply_content')) and str(m['reply_content']).strip() != "":
                            reply_html = f"<div class='reply-box'>↪️ {str(m['reply_content'])}</div>"

                        media_html = ""
                        b = media_por_id.get(m['id_mensaje']) if m.get('tiene_archivo') else None
                        if b is not None:
                            try:
                                if b:
                                    b64 = base64.b64encode(b).decode('utf-8')
                                    mime, ext, nombre_archivo = 'application/octet-stream', 'bin', 'Documento'

                                    if b.startswith(b'\xff\xd8'): mime, ext = 'image/jpeg', 'jpg'
                                    elif b.startswith(b'\x89PNG'): mime, ext = 'image/png', 'png'
                                    elif b'WEBP' in b[:50]: mime, ext = 'image/webp', 'webp'
                                    elif b.startswith(b'OggS'): mime, ext = 'audio/ogg', 'ogg'
                                    elif b'ftyp' in b[:20]: mime, ext = 'video/mp4', 'mp4'
                                    elif b.startswith(b'%PDF'): mime, ext = 'application/pdf', 'pdf'

                                    if mime.startswith('image/'):
                                        media_html = f"<img src='data:{mime};base64,{b64}' style='max-width: 200px; max-height: 200px; border-radius: 8px; margin-bottom: 5px; object-fit: contain; background: transparent; cursor: default;' />"
                                        fecha_corta = m['fecha'].strftime("%d/%m %H:%M") if pd.notna(m['fecha']) else ""
                                        imagenes_galeria.append({"bytes": b, "caption": fecha_corta})
                                    elif mime.startswith('audio/'): media_html = f"<audio controls style='max-width: 250px; height: 40px; margin-bottom: 5px;'><source src='data:{mime};base64,{b64}' type='{mime}'></audio>"
                                    elif mime.startswith('video/'): media_html = f"<video controls style='max-width: 250px; border-radius: 8px; margin-bottom: 5px;'><source src='data:{mime};base64,{b64}' type='{mime}'></video>"
                                    else:
                                        media_html = f"<a href='data:{mime};base64,{b64}' download='{nombre_archivo}.{ext}' style='display: flex; align-items: center; justify-content: center; background: rgba(0,0,0,0.05); padding: 10px; border-radius: 8px; text-decoration: none; color: inherit; font-size: 13px; font-weight: bold; margin-bottom: 5px; border: 1px solid rgba(0,0,0,0.1);'>📄 Descargar Archivo</a>"
                            except:
                                media_html = "<div style='color: gray; font-size: 10px;'>Archivo corrupto</div>"

                        # formato de WhatsApp + saltos en <br> (evita que «texto\n-----» se vea como título gigante)
                        contenido_str = contenido_html(m['contenido'])

                        if contenido_str in ["📷 Archivo Multimedia", "📷 Archivo", "📷 Archivo (Recuperado)"] and media_html:
                            contenido_str = ""
                        
                        texto_html = f"<div>{contenido_str}</div>" if contenido_str.strip() else ""
                        tel_label = f"<div style='font-size: 11px; color: {'#6b8e23' if es_mio else '#888'}; margin-bottom: 2px; font-weight: 600; text-align: {'right' if es_mio else 'left'};'>📱 {m['telefono']}</div>"

                        html_msg = f"<div class='{clase_row}'><div class='bubble {clase_bub}'>{tel_label}{reply_html}{media_html}{texto_html}<div class='meta'>{hora} {icono_estado}{etiqueta_sess}</div></div></div>"
                        html_blocks.append(html_msg)

                    html_blocks.reverse()

                if not msgs.empty:
                    bg_color_chat = "rgba(255, 243, 205, 0.4)" if pendiente_pago > 0 else "transparent"
                    border_color_chat = "#ffeeba" if pendiente_pago > 0 else "rgba(128, 128, 128, 0.2)"
                    
                    css_y_html = f"""<style>
.chat-container {{ display: flex; flex-direction: column-reverse; height: 500px; overflow-y: auto; padding: 10px; border: 2px solid {border_color_chat}; border-radius: 10px; background-image: url('https://user-images.githubusercontent.com/15075759/28719144-86dc0f70-73b1-11e7-911d-60d70fcded21.png'); background-color: {bg_color_chat}; background-blend-mode: overlay; }}
.msg-row {{ display: flex; margin-bottom: 5px; }}
.msg-mio {{ justify-content: flex-end; }}
.msg-otro {{ justify-content: flex-start; }}
.bubble {{ padding: 8px 12px; border-radius: 10px; font-size: 15px; max-width: 80%; display: flex; flex-direction: column; box-shadow: 0 1px 0.5px rgba(0,0,0,0.13); }}
.b-mio {{ background-color: #dcf8c6; color: black; border-top-right-radius: 0; }}
.b-otro {{ background-color: #ffffff; color: black; border-top-left-radius: 0; }}
.meta {{ font-size: 10px; color: #777; text-align: right; margin-top: 3px; display: inline-block; }}
.check-read {{ color: #34B7F1; font-weight: bold; font-size: 12px; }}
.check-sent {{ color: #999; font-size: 12px; }}
.reply-box {{ background-color: rgba(0, 0, 0, 0.05); border-left: 4px solid #34B7F1; padding: 6px 8px; border-radius: 4px; font-size: 13px; margin-bottom: 6px; color: #555; display: -webkit-box; -webkit-line-clamp: 3; -webkit-box-orient: vertical; overflow: hidden; text-overflow: ellipsis; }}
.b-mio .reply-box {{ border-left-color: #075E54; background-color: rgba(0, 0, 0, 0.08); }}
.date-separator {{ display: flex; justify-content: center; margin: 15px 0; }}
.date-separator span {{ background-color: #e1f3fb; color: #555; padding: 4px 12px; border-radius: 10px; font-size: 12px; font-weight: bold; box-shadow: 0 1px 0.5px rgba(0,0,0,0.13); }}
.session-tag {{ margin-left: 6px; padding: 1px 4px; border-radius: 4px; font-size: 9px; font-weight: 800; color: #666; background-color: rgba(0,0,0,0.06); }}
.b-mio .session-tag {{ background-color: rgba(0,0,0,0.08); color: #444; }}
</style><div class='chat-container'>{''.join(html_blocks)}</div>"""
                    st.markdown(css_y_html, unsafe_allow_html=True)
                else:
                    st.caption("Inicio de la conversación.")

                # --- INPUT DE ESCRITURA Y SELECTORES ---
                ultima_sesion = None
                if not msgs.empty and 'session_name' in msgs.columns:
                    sesiones_validas = msgs['session_name'].dropna().astype(str).str.strip().str.lower()
                    sesiones_validas = sesiones_validas[sesiones_validas != ""]
                    if not sesiones_validas.empty:
                        ultima_sesion = sesiones_validas.iloc[-1]

                idx_sesion = 1 if ultima_sesion == 'default' else 0

                tel_defecto = None
                msg_recibidos = msgs[msgs['tipo'] == 'ENTRANTE']
                if not msg_recibidos.empty: tel_defecto = msg_recibidos.iloc[-1]['telefono']
                elif not msgs.empty: tel_defecto = msgs.iloc[-1]['telefono']

                st.write("") 
                c_num, c_sel, c_warn = st.columns([30, 25, 45])
                
                with c_num:
                    if es_cliente:
                        opciones_envio = {}
                        mapeo_entrante = {} 

                        for _, row in tels_data.iterrows():
                            t = str(row['telefono']).strip() if pd.notna(row['telefono']) else ""
                            a = str(row['alias']).strip() if pd.notna(row['alias']) else ""
                            l = str(row['lid']).strip() if pd.notna(row['lid']) else ""
                            
                            valor_destino = None
                            
                            if t != "":
                                valor_destino = t
                                label_mostrar = f"📱 {t}" + (f" ({a})" if a else "")
                                opciones_envio[valor_destino] = label_mostrar
                                
                                mapeo_entrante[t] = valor_destino
                                if l != "": mapeo_entrante[l] = valor_destino
                            elif l != "":
                                valor_destino = l
                                label_mostrar = f"🕵️‍♂️ {a} (Anónimo)" if a else f"🕵️‍♂️ {l}"
                                opciones_envio[valor_destino] = label_mostrar
                                mapeo_entrante[l] = valor_destino

                        if tel_defecto in mapeo_entrante:
                            tel_defecto = mapeo_entrante[tel_defecto]

                        if tel_defecto and tel_defecto not in opciones_envio:
                            opciones_envio[tel_defecto] = f"📱 {tel_defecto}"
                            
                        lista_valores = list(opciones_envio.keys())
                        idx_tel = lista_valores.index(tel_defecto) if tel_defecto in lista_valores else 0
                        
                        telefono_destino = st.selectbox(
                            "Enviar a:", 
                            options=lista_valores, 
                            index=idx_tel, 
                            format_func=lambda x: opciones_envio.get(x, str(x)),
                            key=f"dest_{chat_actual}", 
                            label_visibility="collapsed"
                        )
                    else:
                        telefono_destino = tel_defecto or chat_actual
                        st.text_input("Enviar a:", value=telefono_destino, disabled=True, label_visibility="collapsed")
                
                with c_sel:
                    sesion_elegida = st.selectbox(
                        "Línea de envío:", 
                        options=["principal", "default"], 
                        index=idx_sesion,
                        format_func=lambda x: "📱 KM (Principal)" if x == "principal" else "👓 LENTES (Default)",
                        key=f"sess_{chat_actual}",
                        label_visibility="collapsed"
                    )
                with c_warn:
                    if ultima_sesion and ultima_sesion != sesion_elegida:
                        nombre_ult = "KM" if ultima_sesion == 'principal' else "LENTES"
                        st.markdown(f"<div style='color: #856404; background-color: #fff3cd; border: 1px solid #ffeeba; padding: 6px 10px; border-radius: 5px; font-size: 13px; font-weight: bold; margin-top: 1px;'>⚠️ Último msg. por {nombre_ult}.</div>", unsafe_allow_html=True)

                # El envío va en el callback: corre al inicio de la ejecución, antes de
                # dibujar el chat, así el refresco automático (vigía) no puede cortarlo
                # y perder el texto. Si falla, el texto queda guardado para reintentar.
                k_fallo = f"chat_fallido_{chat_actual}"
                fallo = st.session_state.get(k_fallo)
                if fallo:
                    st.error(f"❌ No se envió este mensaje ({fallo['error'][:200]}):")
                    st.code(fallo['texto'], language=None, wrap_lines=True)
                    c_r1, c_r2, _ = st.columns([20, 20, 60])
                    if c_r1.button("🔁 Reintentar", key=f"reint_{chat_actual}"):
                        _enviar_desde_chat(chat_actual, fallo['destino'], fallo['sesion'], fallo['texto'])
                        st.rerun()
                    if c_r2.button("🗑️ Descartar", key=f"desc_{chat_actual}"):
                        st.session_state.pop(k_fallo, None)
                        st.rerun()

                from views.respuestas_view import boton_chat
                boton_chat(chat_actual, telefono_destino, sesion_elegida,
                           (getattr(info, 'nombre_corto', '') or '') if es_cliente and info else '',
                           pendiente_pago, _enviar_desde_chat)

                st.chat_input("Escribe un mensaje...", key=f"chatin_{chat_actual}",
                              on_submit=_on_submit_chat,
                              args=(chat_actual, telefono_destino, sesion_elegida))

                # --- 🛠️ OPCIONES ADICIONALES (AL FINAL DEL CHAT) ---
                st.write("")
                with st.expander("🛠️ Opciones Adicionales", expanded=False):
                    tab_info_dir, tab_galeria_img, tab_compras = st.tabs(["🏠 Dirección Principal", "🖼️ Galería de Imágenes", "🛍️ Historial de Compras"])
                    
                    with tab_info_dir:
                        texto_cobro = f"  \n**⚠️ Monto por cobrar:** S/ {pendiente_pago:.2f}" if pendiente_pago > 0 else ""
                        
                        if dir_info:
                            st.markdown("##### 📦 Guía Completa de Entrega")
                            if dir_info.tipo_envio == 'MOTO':
                                texto_dir = (f"**Tipo:** 🛵 Motorizado / Interno  \n"
                                             f"**Recibe:** {dir_info.nombre_receptor or ''}  \n"
                                             f"**Teléfono:** {dir_info.telefono_receptor or ''}  \n"
                                             f"**Dirección:** {dir_info.direccion_texto or ''} ({dir_info.distrito or ''})  \n"
                                             f"**Referencia:** {dir_info.referencia or ''}  \n"
                                             f"**Link GPS:** {dir_info.gps_link or ''}  \n"
                                             f"**Observación:** {dir_info.observacion or ''}"
                                             f"{texto_cobro}")
                            elif dir_info.tipo_envio == 'AGENCIA':
                                texto_dir = (f"**Tipo:** 🏢 Agencia  \n"
                                             f"**Recibe:** {dir_info.nombre_receptor or ''}  \n"
                                             f"**DNI:** {dir_info.dni_receptor or ''}  \n"
                                             f"**Teléfono:** {dir_info.telefono_receptor or ''}  \n"
                                             f"**Agencia:** {dir_info.agencia_nombre or ''} — {dir_info.sede_entrega or ''}  \n"
                                             f"**Observación:** {dir_info.observacion or ''}"
                                             f"{texto_cobro}")
                            else:
                                texto_dir = (f"**Tipo:** 📦 Otros  \n"
                                             f"**Recibe:** {dir_info.nombre_receptor or ''}  \n"
                                             f"**Teléfono:** {dir_info.telefono_receptor or ''}  \n"
                                             f"**Observación / Notas:** {dir_info.observacion or ''}"
                                             f"{texto_cobro}")
                            st.markdown(texto_dir)
                            if envio_info is not None:
                                _panel_envio_chat(envio_info)
                        else:
                            st.caption("⚠️ Este cliente no tiene ninguna dirección activa registrada.")
                            if pendiente_pago > 0:
                                st.markdown(f"**⚠️ Monto por cobrar de última venta:** S/ {pendiente_pago:.2f}")

                    with tab_galeria_img:
                        if imagenes_galeria:
                            st.caption("Haz click en las flechas de la imagen para ver en pantalla completa.")
                            cols = st.columns(4)
                            for i, img in enumerate(reversed(imagenes_galeria)):
                                with cols[i % 4]:
                                    st.image(img['bytes'], caption=img['caption'], use_container_width=True)
                        else:
                            st.caption("No se han compartido imágenes en este chat todavía.")

                    with tab_compras:
                        mostrar_resumen_compras_chat(str(chat_actual))

            except Exception as e:
                st.error(f"Error detallado en el chat: {str(e)}")