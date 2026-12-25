"""Subpestaña «👥 Grupos» del Chat Center: lista de grupos de WhatsApp, su conversación y envío de mensajes.

Los mensajes de grupo están en la tabla `mensajes_grupo` (ver grupos_wsp.py), separados de los chats de clientes.
Un grupo donde están KM y LENTES aparece una sola vez y se elige por cuál línea escribir.
Para que el chat sea liviano, las fotos se muestran como miniaturas y los archivos completos se abren a pedido.
"""
import base64
import hashlib
import html
import io
import re
import threading
from collections import OrderedDict
from datetime import datetime, timedelta

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine
import grupos_wsp

LINEAS = {"principal": "KM", "default": "LENTES"}


def _enviar_grupo(grupo_id, texto, linea):
    ok, err = grupos_wsp.enviar_texto_grupo(grupo_id, texto, linea)
    if ok:
        st.session_state.pop(f"grupo_fallido_{grupo_id}", None)
    else:
        print(f"[chat grupos] fallo al enviar a {grupo_id} ({linea}): {err}", flush=True)
        st.session_state[f"grupo_fallido_{grupo_id}"] = {"texto": texto, "error": str(err) or "sin respuesta", "linea": linea}
    return ok


def _on_submit_grupo(grupo_id, linea):
    texto = st.session_state.get("chat_input_grupo")
    if texto and texto.strip():
        _enviar_grupo(grupo_id, texto, linea)
_COLORES = ["#1f7a8c", "#b5179e", "#e85d04", "#2b9348", "#7209b7", "#d00000", "#3a86ff", "#8d6e63", "#6a994e", "#c9184a"]
MINIATURA_PX = 220

# Miniaturas JPEG (~10 KB) compartidas entre usuarios: la foto completa solo se lee de la base una vez.
_miniaturas = OrderedDict()   # id_mensaje -> bytes
_miniaturas_lock = threading.Lock()
_MINIATURAS_MAX = 1500


# ==========================================
# Formato de texto (compartido con el chat de clientes)
# ==========================================
_MARCA_ELIMINADO = '<br><span style="font-size: 11px; color: #c0392b;'


def formato_whatsapp(texto):
    """Escapa el HTML y aplica el formato de WhatsApp: *negrita*, _cursiva_, ~tachado~, ```monoespaciado```.
    Los saltos de línea pasan a <br>: así Streamlit no interpreta el texto como Markdown
    (antes un renglón seguido de «-----» se veía como título gigante)."""
    t = html.escape(str(texto or ""))
    t = re.sub(r'```(.+?)```', r'<code>\1</code>', t, flags=re.S)
    t = re.sub(r'(?<![\w*])\*\*?([^*\n]+?)\*?\*(?![\w*])', r'<b>\1</b>', t)
    t = re.sub(r'(?<![\w_])_([^_\n]+?)_(?![\w_])', r'<i>\1</i>', t)
    t = re.sub(r'(?<![\w~])~([^~\n]+?)~(?![\w~])', r'<s>\1</s>', t)
    return t.replace("\r", "").replace("\n", "<br>")


def contenido_html(contenido):
    """Formatea el texto del mensaje (viene de terceros) y conserva lo que agrega el webhook:
    el historial de edición y la marca de «mensaje eliminado»."""
    s = str(contenido) if contenido is not None and not (isinstance(contenido, float) and pd.isna(contenido)) else ""
    texto, sep, historial = s.partition('<!--HISTORIAL-->')
    partes = texto.split(_MARCA_ELIMINADO, 1)
    salida = formato_whatsapp(partes[0])
    if len(partes) > 1:
        salida += _MARCA_ELIMINADO + partes[1]
    return salida + (historial.replace("\n", "") if sep else "")


# ==========================================
# Datos
# ==========================================
def contar_no_leidos():
    try:
        grupos_wsp.asegurar_tablas()
        with engine.connect() as conn:
            return int(conn.execute(text("""
                SELECT COUNT(*) FROM mensajes_grupo m
                WHERE m.leido = FALSE AND m.tipo = 'ENTRANTE'
                  AND NOT EXISTS (SELECT 1 FROM grupos_wsp g WHERE g.grupo_id = m.grupo_id AND g.silenciado)
            """)).scalar() or 0)
    except Exception:
        return 0


def _lista_grupos(busqueda, ver_todos):
    filtro = "WHERE (COALESCE(s.total, 0) > 0 OR :todos)"
    params = {"todos": bool(ver_todos)}
    if busqueda:
        filtro += " AND (COALESCE(g.nombre, '') ILIKE :b OR g.grupo_id ILIKE :b)"
        params["b"] = f"%{busqueda}%"
    with engine.connect() as conn:
        return pd.read_sql(text(f"""
            WITH s AS (
                SELECT grupo_id, MAX(fecha) AS ultima, COUNT(*) AS total,
                       SUM(CASE WHEN leido = FALSE AND tipo = 'ENTRANTE' THEN 1 ELSE 0 END) AS no_leidos
                FROM mensajes_grupo GROUP BY 1
            ),
            g AS (
                SELECT grupo_id, MAX(NULLIF(nombre, '')) AS nombre, bool_or(silenciado) AS silenciado,
                       bool_and(guardar_media) AS guardar_media,
                       array_agg(session_name ORDER BY session_name DESC) FILTER (WHERE activo) AS lineas
                FROM grupos_wsp GROUP BY 1
            )
            SELECT g.grupo_id, COALESCE(g.nombre, g.grupo_id) AS nombre, g.silenciado, g.guardar_media, g.lineas,
                   s.ultima, COALESCE(s.total, 0) AS total, COALESCE(s.no_leidos, 0) AS no_leidos
            FROM g LEFT JOIN s ON s.grupo_id = g.grupo_id
            {filtro}
            ORDER BY g.silenciado ASC, COALESCE(s.no_leidos, 0) DESC, s.ultima DESC NULLS LAST, nombre
            LIMIT 400
        """), conn, params=params)


def _tipo_archivo(cabecera):
    b = bytes(cabecera or b"")
    if b.startswith(b'\xff\xd8'): return 'image/jpeg', 'jpg'
    if b.startswith(b'\x89PNG'): return 'image/png', 'png'
    if b'WEBP' in b[:16]: return 'image/webp', 'webp'
    if b.startswith(b'OggS'): return 'audio/ogg', 'ogg'
    if b'ftyp' in b[:16]: return 'video/mp4', 'mp4'
    if b.startswith(b'%PDF'): return 'application/pdf', 'pdf'
    return 'application/octet-stream', 'bin'


def _miniaturas_de(conn, ids):
    """{id: jpeg chico}. Las que faltan se generan leyendo la foto completa una sola vez."""
    with _miniaturas_lock:
        res = {i: _miniaturas[i] for i in ids if i in _miniaturas}
    faltan = [i for i in ids if i not in res]
    if faltan:
        from PIL import Image
        for id_m, data in conn.execute(text("SELECT id_mensaje, archivo_data FROM mensajes_grupo WHERE id_mensaje = ANY(:ids)"),
                                       {"ids": faltan}).fetchall():
            try:
                img = Image.open(io.BytesIO(bytes(data)))
                img.thumbnail((MINIATURA_PX, MINIATURA_PX))
                out = io.BytesIO()
                img.convert("RGB").save(out, format="JPEG", quality=60)
                res[id_m] = out.getvalue()
            except Exception:
                res[id_m] = b""
        with _miniaturas_lock:
            for i in faltan:
                if i in res:
                    _miniaturas[i] = res[i]
            while len(_miniaturas) > _MINIATURAS_MAX:
                _miniaturas.popitem(last=False)
    return res


# ==========================================
# Presentación
# ==========================================
def _color(clave):
    return _COLORES[int(hashlib.md5(str(clave).encode()).hexdigest(), 16) % len(_COLORES)]


def _quien(m):
    if m['tipo'] != 'ENTRANTE':
        return f"Yo · {LINEAS.get(m['session_name'], m['session_name'] or '')}"
    nombre, tel, p = m.get('participante_nombre'), m.get('participante_tel'), m.get('participante')
    if pd.notna(nombre) and str(nombre).strip():
        return f"{nombre}" + (f" · {tel}" if pd.notna(tel) and tel else "")
    if pd.notna(tel) and tel:
        return f"📱 {tel}"
    return f"🕵️ {str(p).split('@')[0]}" if pd.notna(p) and p else "Participante"


_ICONOS = {"image": "📷 Foto", "video": "🎬 Video", "audio": "🎤 Audio", "application": "📄 Documento"}

_CSS = """<style>
.gchat {{ display:flex; flex-direction:column-reverse; height:520px; overflow-y:auto; padding:10px; border:2px solid rgba(128,128,128,0.2); border-radius:10px; background-color:#efeae2; }}
.gchat .msg-row {{ display:flex; margin-bottom:5px; }}
.gchat .msg-mio {{ justify-content:flex-end; }}
.gchat .msg-otro {{ justify-content:flex-start; }}
.gchat .bubble {{ padding:8px 12px; border-radius:10px; font-size:15px; line-height:1.35; max-width:80%; display:flex; flex-direction:column; box-shadow:0 1px 0.5px rgba(0,0,0,0.13); color:black; }}
.gchat .b-mio {{ background-color:#dcf8c6; border-top-right-radius:0; }}
.gchat .b-otro {{ background-color:#ffffff; border-top-left-radius:0; }}
.gchat .autor {{ font-size:12px; font-weight:700; margin-bottom:2px; }}
.gchat .meta {{ font-size:10px; color:#777; text-align:right; margin-top:3px; }}
.gchat .reply-box {{ background-color:rgba(0,0,0,0.05); border-left:4px solid #34B7F1; padding:6px 8px; border-radius:4px; font-size:13px; margin-bottom:6px; color:#555; }}
.gchat .adjunto {{ font-size:13px; color:#075E54; background:rgba(0,0,0,0.05); padding:6px 10px; border-radius:6px; margin-bottom:4px; }}
.gchat .mini {{ position:relative; display:inline-block; margin-bottom:4px; }}
.gchat .mini img {{ max-width:{px}px; max-height:{px}px; border-radius:8px; display:block; }}
.gchat .mini span {{ position:absolute; top:4px; left:4px; background:rgba(0,0,0,0.6); color:#fff; font-size:11px; padding:1px 6px; border-radius:8px; }}
.gchat .date-separator {{ display:flex; justify-content:center; margin:15px 0; }}
.gchat .date-separator span {{ background-color:#e1f3fb; color:#555; padding:4px 12px; border-radius:10px; font-size:12px; font-weight:bold; }}
.gchat code {{ background:rgba(0,0,0,0.06); padding:0 3px; border-radius:3px; }}
</style><div class='gchat'>{cuerpo}</div>"""


def _boton_grupo(row, actual):
    n = int(row['no_leidos'])
    icono = "🔕" if row['silenciado'] else ("🔴" if n else "👥")
    lineas = row['lineas'] if isinstance(row['lineas'], list) else []
    txt_lineas = "+".join(LINEAS.get(l, l) for l in lineas) or "—"
    sin_media = "" if row['guardar_media'] else " 📵"
    label = f"{icono} {row['nombre']} · {txt_lineas}{sin_media}" + (f" **({n})**" if n else "")
    tipo = "primary" if actual == row['grupo_id'] else "secondary"
    if st.button(label, key=f"grp_{row['grupo_id']}", use_container_width=True, type=tipo):
        st.session_state['grupo_actual'] = row['grupo_id']
        st.rerun()


def render_grupos(obtener_archivos_mensajes):
    grupos_wsp.asegurar_tablas()
    actual = st.session_state.get('grupo_actual')
    if isinstance(actual, tuple):           # formato anterior (grupo, línea)
        actual = st.session_state['grupo_actual'] = actual[0]
    col_lista, col_chat = st.columns([35, 65])

    with col_lista:
        c1, c2 = st.columns([60, 40])
        c1.subheader("Grupos")
        with c2.popover("⚙️", use_container_width=True):
            if st.button("🔄 Actualizar nombres de grupos", use_container_width=True,
                         help="Trae de WhatsApp la lista de grupos de las dos líneas y sus nombres"):
                with st.spinner("Consultando WhatsApp..."):
                    res = grupos_wsp.sincronizar_grupos()
                st.session_state['aviso_grupos'] = " · ".join(f"{LINEAS.get(k, k)}: {v}" for k, v in res.items())
                st.rerun()
            if st.button("🧹 Marcar todos los grupos como leídos", use_container_width=True):
                with engine.begin() as conn:
                    conn.execute(text("UPDATE mensajes_grupo SET leido = TRUE WHERE leido = FALSE"))
                st.rerun()
        if st.session_state.get('aviso_grupos'):
            st.caption(f"Grupos encontrados → {st.session_state.pop('aviso_grupos')}")

        busqueda = st.text_input("🔍 Buscar grupo:", placeholder="Nombre del grupo...", key="busqueda_grupo")
        ver_todos = st.toggle("Mostrar también grupos sin mensajes", key="grupos_ver_todos")
        try:
            df = _lista_grupos(busqueda, ver_todos)
        except Exception as e:
            st.error(f"Error cargando grupos: {e}")
            df = pd.DataFrame()

        with st.container(height=600):
            if df.empty:
                st.info("Aún no hay mensajes de grupos. Usa ⚙️ → «Actualizar nombres de grupos» para ver la lista completa.")
            else:
                for _, row in df[~df['silenciado']].iterrows():
                    _boton_grupo(row, actual)
                silenciados = df[df['silenciado']]
                if not silenciados.empty:
                    with st.expander(f"🔕 Silenciados ({len(silenciados)})"):
                        for _, row in silenciados.iterrows():
                            _boton_grupo(row, actual)

    with col_chat:
        if not actual:
            st.info("👈 Selecciona un grupo.")
            return
        try:
            _render_conversacion(actual, obtener_archivos_mensajes)
        except Exception as e:
            st.error(f"Error cargando el grupo: {e}")


def _render_conversacion(grupo_id, obtener_archivos_mensajes):
    with engine.connect() as conn:
        g = conn.execute(text("""
            SELECT MAX(NULLIF(nombre, '')) AS nombre, bool_or(silenciado) AS silenciado,
                   bool_and(guardar_media) AS guardar_media,
                   array_agg(session_name ORDER BY session_name DESC) FILTER (WHERE activo) AS lineas
            FROM grupos_wsp WHERE grupo_id = :g
        """), {"g": grupo_id}).fetchone()
        ultima_linea = conn.execute(text("""
            SELECT session_name FROM mensajes_grupo WHERE grupo_id = :g AND tipo = 'SALIENTE'
            ORDER BY fecha DESC LIMIT 1
        """), {"g": grupo_id}).scalar()
    nombre = (g.nombre if g and g.nombre else grupo_id)
    silenciado = bool(g.silenciado) if g else False
    guardar_media = True if not g or g.guardar_media is None else bool(g.guardar_media)
    lineas = list(g.lineas) if g and g.lineas else ["principal"]

    grupos_wsp.marcar_grupo_leido(grupo_id, lineas)

    with engine.connect() as conn:
        msgs = pd.read_sql(text("""
            SELECT * FROM (
                SELECT id_mensaje, session_name, participante, participante_tel, participante_nombre, contenido, fecha,
                       tipo, estado_waha, reply_content, substring(archivo_data from 1 for 16) AS cabecera,
                       length(archivo_data) AS peso
                FROM mensajes_grupo WHERE grupo_id = :g
                ORDER BY fecha DESC LIMIT 60
            ) sub ORDER BY fecha ASC
        """), conn, params={"g": grupo_id})
        if not msgs.empty:
            tipos = msgs['cabecera'].apply(lambda c: _tipo_archivo(c)[0] if c is not None else None)
            msgs['mime'] = tipos
            ids_fotos = msgs.loc[msgs['mime'].fillna('').str.startswith('image/'), 'id_mensaje'].tolist()
            ids_audio = msgs.loc[(msgs['mime'] == 'audio/ogg') & (msgs['peso'] < 1_500_000), 'id_mensaje'].tolist()
            miniaturas = _miniaturas_de(conn, ids_fotos)
            audios = obtener_archivos_mensajes(conn, ids_audio, tabla="mensajes_grupo")

    # --- cabecera y configuración del grupo ---
    h1, h2 = st.columns([72, 28])
    txt_lineas = " + ".join(LINEAS.get(l, l) for l in lineas)
    h1.markdown(f"### 👥 {html.escape(nombre)} <span style='font-size:13px;color:#777;'>· {txt_lineas}</span>",
                unsafe_allow_html=True)
    with h2.popover("⚙️ Grupo", use_container_width=True):
        if st.toggle("🔕 Silenciar", value=silenciado, key=f"sil_{grupo_id}",
                     help="Va al final de la lista y no suma al contador de no leídos") != silenciado:
            grupos_wsp.configurar_grupo(grupo_id, silenciado=not silenciado)
            st.rerun()
        if st.toggle("💾 Guardar fotos, videos y audios", value=guardar_media, key=f"med_{grupo_id}",
                     help="Si lo apagas, de este grupo solo se guarda el texto") != guardar_media:
            grupos_wsp.configurar_grupo(grupo_id, guardar_media=not guardar_media)
            st.rerun()
        if st.checkbox("Borrar los archivos ya guardados de este grupo", key=f"conf_borrar_{grupo_id}"):
            if st.button("🗑️ Borrar archivos", type="primary", use_container_width=True, key=f"borrar_{grupo_id}"):
                n = grupos_wsp.borrar_media_grupo(grupo_id)
                st.session_state['aviso_grupo'] = f"Se borraron {n} archivos (los textos se conservan)."
                st.rerun()
    if st.session_state.get('aviso_grupo'):
        st.caption(st.session_state.pop('aviso_grupo'))

    # --- conversación ---
    adjuntos = []   # (n°, id_mensaje, mime, etiqueta) para abrir abajo
    if msgs.empty:
        st.caption("Todavía no hay mensajes guardados de este grupo (se guardan desde que llegan al panel).")
    else:
        msgs['fecha'] = pd.to_datetime(msgs['fecha'])
        hoy = datetime.now().date()
        ultima_fecha, bloques = None, []
        for _, m in msgs.iterrows():
            f = m['fecha'].date() if pd.notna(m['fecha']) else None
            if f and f != ultima_fecha:
                txt_f = "Hoy" if f == hoy else "Ayer" if f == hoy - timedelta(days=1) else f.strftime("%d/%m/%Y")
                bloques.append(f"<div class='date-separator'><span>{txt_f}</span></div>")
                ultima_fecha = f
            es_mio = m['tipo'] != 'ENTRANTE'
            quien = _quien(m)
            autor = f"<div class='autor' style='color:{'#075E54' if es_mio else _color(m['participante'] or m['participante_tel'])};'>{html.escape(quien)}</div>"
            reply = (f"<div class='reply-box'>↪️ {formato_whatsapp(m['reply_content'])}</div>"
                     if pd.notna(m['reply_content']) and str(m['reply_content']).strip() else "")
            fecha_corta = m['fecha'].strftime("%d/%m %H:%M") if pd.notna(m['fecha']) else ""

            media_html = ""
            mime = m.get('mime')
            if isinstance(mime, str):
                n = len(adjuntos) + 1
                clase = mime.split('/')[0]
                adjuntos.append((n, int(m['id_mensaje']), mime, f"#{n} · {_ICONOS.get(clase, '📄 Archivo')} · {fecha_corta} · {quien}"))
                mini = miniaturas.get(m['id_mensaje']) if clase == 'image' else None
                aud = audios.get(m['id_mensaje']) if clase == 'audio' else None
                if mini:
                    media_html = (f"<div class='mini'><img src='data:image/jpeg;base64,{base64.b64encode(mini).decode()}'/>"
                                  f"<span>#{n}</span></div>")
                elif aud:
                    media_html = (f"<audio controls style='max-width:250px;height:40px;margin-bottom:5px;'>"
                                  f"<source src='data:audio/ogg;base64,{base64.b64encode(aud).decode()}' type='audio/ogg'></audio>")
                else:
                    peso = f" · {m['peso'] / 1e6:.1f} MB" if pd.notna(m['peso']) else ""
                    media_html = f"<div class='adjunto'>{_ICONOS.get(clase, '📄 Archivo')} #{n}{peso} — ábrelo abajo ⬇️</div>"

            contenido = contenido_html(m['contenido'])
            if media_html and contenido.strip() in ("📷 Archivo Multimedia", "📷 Archivo", "📷 [Multimedia enviada]"):
                contenido = ""
            texto = f"<div>{contenido}</div>" if contenido.strip() else ""
            check = ""
            if es_mio:
                est = m['estado_waha']
                check = ("<span style='color:#34B7F1;font-weight:bold;'>✓✓</span>" if est in ('leido', 'reproducido')
                         else "✓✓" if est == 'recibido' else "✓" if est == 'enviado' else "⚠️" if est == 'error' else "🕒")
            hora = m['fecha'].strftime("%H:%M") if pd.notna(m['fecha']) else ""
            bloques.append(f"<div class='msg-row {'msg-mio' if es_mio else 'msg-otro'}'><div class='bubble {'b-mio' if es_mio else 'b-otro'}'>"
                           f"{autor}{reply}{media_html}{texto}<div class='meta'>{hora} {check}</div></div></div>")
        bloques.reverse()
        st.markdown(_CSS.format(cuerpo="".join(bloques), px=MINIATURA_PX), unsafe_allow_html=True)

    # --- envío: se elige la línea cuando el grupo tiene las dos ---
    if len(lineas) > 1:
        defecto = ultima_linea if ultima_linea in lineas else lineas[0]
        linea_envio = st.segmented_control("Escribir como:", lineas, default=defecto, key=f"linea_{grupo_id}",
                                           format_func=lambda l: f"📱 {LINEAS.get(l, l)}") or defecto
    else:
        linea_envio = lineas[0]
        st.caption(f"Se envía por la línea **{LINEAS.get(linea_envio, linea_envio)}**.")
    # Envío en el callback (antes de dibujar), para que el refresco automático no corte la ejecución y pierda el texto.
    fallo = st.session_state.get(f"grupo_fallido_{grupo_id}")
    if fallo:
        st.error(f"❌ No se envió este mensaje ({fallo['error'][:200]}):")
        st.code(fallo['texto'], language=None, wrap_lines=True)
        c_r1, c_r2, _ = st.columns([20, 20, 60])
        if c_r1.button("🔁 Reintentar", key=f"reint_g_{grupo_id}"):
            _enviar_grupo(grupo_id, fallo['texto'], fallo['linea'])
            st.rerun()
        if c_r2.button("🗑️ Descartar", key=f"desc_g_{grupo_id}"):
            st.session_state.pop(f"grupo_fallido_{grupo_id}", None)
            st.rerun()
    st.chat_input(f"Escribir al grupo como {LINEAS.get(linea_envio, linea_envio)}...", key="chat_input_grupo",
                  on_submit=_on_submit_grupo, args=(grupo_id, linea_envio))

    # --- archivos completos, solo a pedido ---
    if adjuntos:
        opciones = {a[0]: a for a in reversed(adjuntos)}
        elegido = st.selectbox(f"🔍 Abrir archivo ({len(adjuntos)} en esta vista)", list(opciones),
                               index=None, placeholder="Elige el # que ves en el chat...",
                               format_func=lambda n: opciones[n][3], key=f"abrir_{grupo_id}")
        if elegido:
            _, id_m, mime, etiqueta = opciones[elegido]
            with engine.connect() as conn:
                b = obtener_archivos_mensajes(conn, [id_m], tabla="mensajes_grupo").get(id_m)
            if not b:
                st.caption("Este archivo ya no está guardado.")
            elif mime.startswith('image/'):
                st.image(b, caption=etiqueta)
            elif mime.startswith('video/'):
                st.video(b)
            elif mime.startswith('audio/'):
                st.audio(b, format=mime)
            ext = _tipo_archivo(b[:16])[1] if b else 'bin'
            if b:
                st.download_button("⬇️ Descargar", b, file_name=f"grupo_{id_m}.{ext}", mime=mime, key=f"dl_{id_m}")
