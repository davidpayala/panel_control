"""
grupos_wsp.py — Grupos de WhatsApp, separados de los chats de clientes.

Los mensajes de grupo se guardan en su propia tabla (`mensajes_grupo`), NO en `mensajes`:
así no crean clientes, no activan respuestas zombie, no cuentan en el contador de no leídos
del menú y no se mezclan con el chat privado de quien escribió en el grupo.

Un grupo donde están las dos líneas (KM y LENTES) es UN solo grupo: cada mensaje llega dos veces
(una por línea) y se guarda una sola vez gracias a `msg_uid` (id del mensaje, igual en ambas líneas).
Lo que escribe cualquiera de las dos líneas se guarda como SALIENTE con la línea que lo envió.

Tablas:
    grupos_wsp      → un registro por grupo y línea (nombre, silenciado, guardar_media)
    mensajes_grupo  → mensajes de los grupos (quién escribió va en participante_*)

Uso desde el webhook:  grupo_del_evento(), guarda_media(), guardar_mensaje_grupo()
Uso desde el panel:    sincronizar_grupos(), enviar_texto_grupo(), marcar_grupo_leido()
Mantenimiento:         python grupos_wsp.py --aplicar   (migra / deduplica / comprime lo ya guardado)
"""
import io
import re
import threading
import time

import requests
from sqlalchemy import text

from database import engine
from waha_motor import url_waha, headers_waha

SESIONES = ["principal", "default"]
IMAGEN_LADO_MAX = 1280      # px: las fotos de grupos se guardan con este lado máximo
IMAGEN_CALIDAD = 70         # calidad JPEG
_tablas_listas = False
_lock_tablas = threading.Lock()


def asegurar_tablas():
    global _tablas_listas
    if _tablas_listas:
        return
    with _lock_tablas:
        if _tablas_listas:
            return
        with engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS grupos_wsp (
                    grupo_id TEXT NOT NULL,
                    session_name TEXT NOT NULL,
                    nombre TEXT,
                    activo BOOLEAN DEFAULT TRUE,
                    silenciado BOOLEAN DEFAULT FALSE,
                    actualizado TIMESTAMP DEFAULT NOW(),
                    PRIMARY KEY (grupo_id, session_name)
                )
            """))
            conn.execute(text("ALTER TABLE grupos_wsp ADD COLUMN IF NOT EXISTS guardar_media BOOLEAN DEFAULT TRUE"))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS mensajes_grupo (
                    id_mensaje SERIAL PRIMARY KEY,
                    grupo_id TEXT NOT NULL,
                    session_name TEXT,
                    whatsapp_id TEXT UNIQUE,
                    participante TEXT,
                    participante_tel TEXT,
                    participante_nombre TEXT,
                    tipo TEXT,
                    contenido TEXT,
                    archivo_data BYTEA,
                    fecha TIMESTAMP DEFAULT NOW(),
                    leido BOOLEAN DEFAULT FALSE,
                    reply_to_id TEXT,
                    reply_content TEXT,
                    estado_waha TEXT
                )
            """))
            conn.execute(text("ALTER TABLE mensajes_grupo ADD COLUMN IF NOT EXISTS msg_uid TEXT"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_mensajes_grupo_grupo_fecha ON mensajes_grupo (grupo_id, fecha DESC)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_mensajes_grupo_no_leidos ON mensajes_grupo (leido) WHERE leido = FALSE"))
        _tablas_listas = True


def _asegurar_indice_uid():
    """Índice único (grupo_id, msg_uid). Se crea después de deduplicar lo ya guardado."""
    with engine.begin() as conn:
        conn.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS uq_mensajes_grupo_uid ON mensajes_grupo (grupo_id, msg_uid)"))


# ==========================================
# Mis líneas (para reconocer lo que escribe KM o LENTES dentro de un grupo)
# ==========================================
_mis_ids = {"t": 0.0, "datos": {}}


def mis_identificadores():
    """{'51941380271': 'principal', '3191345299627': 'principal', ...} (teléfono y LID de cada línea)."""
    if time.time() - _mis_ids["t"] < 3600 and _mis_ids["datos"]:
        return _mis_ids["datos"]
    datos = {}
    for s in SESIONES:
        try:
            r = requests.get(f"{url_waha('contactos')}/api/sessions/{s}/me", headers=headers_waha(), timeout=5)
            if r.status_code == 200:
                me = r.json() or {}
                for k in ("id", "lid", "jid"):
                    v = me.get(k)
                    if isinstance(v, str) and v:
                        datos[v.split('@')[0].split(':')[0]] = s
        except Exception:
            pass
    if datos:
        _mis_ids.update(t=time.time(), datos=datos)
    return datos


def linea_de(*ids):
    """Si alguno de los ids (teléfono, jid o lid) es de una de mis líneas, devuelve esa sesión."""
    mios = mis_identificadores()
    for i in ids:
        if i and isinstance(i, str):
            clave = i.split('@')[0].split(':')[0]
            if clave in mios:
                return mios[clave]
    return None


# ==========================================
# Detección (webhook)
# ==========================================
def _dic(v):
    return v if isinstance(v, dict) else {}


def grupo_del_evento(payload, whatsapp_id=""):
    """Devuelve el id del grupo ('123...@g.us') si el mensaje es de un grupo; si no, None.
    Sirve para GOWS, NOWEB y WEBJS (cada motor lo pone en un lugar distinto)."""
    _data = _dic(payload.get('_data'))
    info = _dic(_data.get('Info'))
    candidatos = [
        payload.get('from'), payload.get('to'),
        info.get('Chat'),
        _dic(_data.get('key')).get('remoteJid'),
        _dic(_data.get('id')).get('remote'),
    ]
    for c in candidatos:
        if isinstance(c, str) and c.endswith('@g.us'):
            return c
    m = re.search(r'([\d-]+@g\.us)', str(whatsapp_id or ''))
    return m.group(1) if m else None


def msg_uid_de(whatsapp_id, payload=None):
    """Id del mensaje que es igual en las dos líneas (el whatsapp_id cambia: true_/false_ y participante)."""
    info = _dic(_dic(_dic(payload).get('_data')).get('Info'))
    if info.get('ID'):
        return str(info['ID'])
    m = re.match(r'^(?:true|false)_[^_]+@g\.us_([^_]+)', str(whatsapp_id or ''))
    return m.group(1) if m else str(whatsapp_id)


def _sin_dispositivo(jid):
    if not jid or not isinstance(jid, str) or '@' not in jid:
        return jid
    usuario, dominio = jid.split('@', 1)
    return f"{usuario.split(':')[0]}@{dominio}"


def participante_del_evento(payload):
    """(jid, teléfono o None, nombre) de quien escribió en el grupo."""
    _data = _dic(payload.get('_data'))
    info = _dic(_data.get('Info'))
    key = _dic(_data.get('key'))
    jid = _sin_dispositivo(payload.get('participant') or info.get('Sender') or key.get('participant')
                           or _data.get('author') or '')
    tel = None
    for c in (info.get('SenderAlt'), key.get('participantAlt'), key.get('participantPn'), jid):
        c = _sin_dispositivo(c)
        if isinstance(c, str) and ('@s.whatsapp.net' in c or '@c.us' in c):
            tel = c.split('@')[0]
            break
    nombre = (info.get('PushName') or payload.get('pushName') or _data.get('pushName')
              or _data.get('notifyName') or None)
    return jid or None, tel, nombre


_cache_media_flag = {"t": 0.0, "sin_media": set()}


def guarda_media(grupo_id):
    """False si el grupo está configurado para NO guardar fotos/videos/audios (se consulta cada 30 s)."""
    if time.time() - _cache_media_flag["t"] > 30:
        try:
            asegurar_tablas()
            with engine.connect() as conn:
                filas = conn.execute(text("SELECT DISTINCT grupo_id FROM grupos_wsp WHERE guardar_media = FALSE")).fetchall()
            _cache_media_flag.update(t=time.time(), sin_media={f[0] for f in filas})
        except Exception:
            pass
    return grupo_id not in _cache_media_flag["sin_media"]


def comprimir_imagen(b):
    """Reduce fotos a IMAGEN_LADO_MAX px / JPEG calidad IMAGEN_CALIDAD. Devuelve los bytes originales si no conviene."""
    if not b or not (b.startswith(b'\xff\xd8') or b.startswith(b'\x89PNG')):
        return b
    try:
        from PIL import Image
        img = Image.open(io.BytesIO(b))
        if max(img.size) <= IMAGEN_LADO_MAX and len(b) <= 250_000:
            return b
        img.thumbnail((IMAGEN_LADO_MAX, IMAGEN_LADO_MAX))
        if img.mode not in ("RGB", "L"):
            fondo = Image.new("RGB", img.size, "white")
            fondo.paste(img, mask=img.convert("RGBA").split()[-1])
            img = fondo
        out = io.BytesIO()
        img.save(out, format="JPEG", quality=IMAGEN_CALIDAD, optimize=True)
        nuevo = out.getvalue()
        return nuevo if len(nuevo) < len(b) else b
    except Exception:
        return b


# ==========================================
# Guardado
# ==========================================
def guardar_mensaje_grupo(grupo_id, session_name, whatsapp_id, from_me, payload, body,
                          archivo_bytes, reply_id, reply_content):
    """Guarda el mensaje una sola vez aunque llegue por las dos líneas. True si se insertó."""
    asegurar_tablas()
    jid, tel, nombre = participante_del_evento(payload)
    linea_autor = session_name if from_me else linea_de(tel, jid)
    if linea_autor:                      # lo escribió KM o LENTES (visto desde cualquiera de las dos líneas)
        from_me, nombre = True, "Yo"
    sesion_msg = linea_autor or session_name
    archivo_bytes = comprimir_imagen(archivo_bytes)
    with engine.begin() as conn:
        res = conn.execute(text("""
            INSERT INTO mensajes_grupo (grupo_id, session_name, whatsapp_id, msg_uid, participante, participante_tel,
                                        participante_nombre, tipo, contenido, archivo_data, fecha, leido,
                                        reply_to_id, reply_content, estado_waha)
            VALUES (:g, :s, :w, :u, :p, :pt, :pn, :tipo, :c, :d, NOW(), :leido, :rid, :rc, :est)
            ON CONFLICT (grupo_id, msg_uid) DO UPDATE SET
                whatsapp_id = CASE WHEN :propio THEN EXCLUDED.whatsapp_id ELSE mensajes_grupo.whatsapp_id END,
                tipo = CASE WHEN EXCLUDED.tipo = 'SALIENTE' THEN 'SALIENTE' ELSE mensajes_grupo.tipo END,
                participante_nombre = CASE WHEN EXCLUDED.tipo = 'SALIENTE' THEN 'Yo' ELSE mensajes_grupo.participante_nombre END,
                session_name = CASE WHEN EXCLUDED.tipo = 'SALIENTE' THEN EXCLUDED.session_name ELSE mensajes_grupo.session_name END,
                leido = mensajes_grupo.leido OR EXCLUDED.leido,
                archivo_data = COALESCE(mensajes_grupo.archivo_data, EXCLUDED.archivo_data)
            RETURNING (xmax = 0) AS insertado
        """), {"g": grupo_id, "s": sesion_msg, "w": whatsapp_id, "u": msg_uid_de(whatsapp_id, payload),
               "p": jid, "pt": tel, "pn": nombre, "tipo": 'SALIENTE' if from_me else 'ENTRANTE', "c": body,
               "d": archivo_bytes, "leido": bool(from_me), "rid": reply_id, "rc": reply_content,
               "est": 'enviado' if from_me else 'recibido',
               # el whatsapp_id de la línea que envió es el que reciben los «ack» (✓✓)
               "propio": bool(from_me and linea_autor == session_name)}).fetchone()
        nuevo_grupo = conn.execute(text("""
            INSERT INTO grupos_wsp (grupo_id, session_name) VALUES (:g, :s)
            ON CONFLICT DO NOTHING RETURNING grupo_id
        """), {"g": grupo_id, "s": session_name}).fetchone()
        conn.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    if nuevo_grupo:
        threading.Thread(target=actualizar_nombre_grupo, args=(grupo_id, session_name), daemon=True).start()
    return bool(res and res.insertado)


# ==========================================
# Nombres de grupos (API de WAHA)
# ==========================================
def _nombre_de(g):
    """El formato depende del motor: GOWS {JID, Name}, NOWEB {id, subject}, WEBJS {id: {_serialized}, name}."""
    gid = g.get('JID') or g.get('id')
    if isinstance(gid, dict):
        gid = gid.get('_serialized')
    nombre = g.get('Name') or g.get('subject') or g.get('name') or _dic(g.get('groupMetadata')).get('subject')
    return gid, nombre


def actualizar_nombre_grupo(grupo_id, session_name):
    try:
        url = f"{url_waha('contactos')}/api/{session_name}/groups/{grupo_id.replace('@', '%40')}"
        r = requests.get(url, headers=headers_waha(), timeout=10)
        if r.status_code == 200:
            _, nombre = _nombre_de(r.json())
            if nombre:
                with engine.begin() as conn:
                    conn.execute(text("UPDATE grupos_wsp SET nombre = :n, actualizado = NOW() WHERE grupo_id = :g AND session_name = :s"),
                                 {"n": nombre, "g": grupo_id, "s": session_name})
    except Exception as e:
        print(f"[grupos] no se pudo leer el nombre de {grupo_id}: {e}")


def sincronizar_grupos():
    """Trae la lista de grupos de cada línea y guarda sus nombres. Devuelve {sesión: cantidad o error}."""
    asegurar_tablas()
    resultado = {}
    for s in SESIONES:
        try:
            grupos, offset = [], 0
            while True:
                r = requests.get(f"{url_waha('contactos')}/api/{s}/groups",
                                 params={"limit": 100, "offset": offset, "exclude": "participants"},
                                 headers=headers_waha(), timeout=30)
                r.raise_for_status()
                datos = r.json()
                lote = list(datos.values()) if isinstance(datos, dict) else datos
                grupos.extend(lote)
                if len(lote) < 100:
                    break
                offset += 100
            filas = [dict(zip(("g", "n"), _nombre_de(g))) for g in grupos if isinstance(g, dict)]
            filas = [f for f in filas if f["g"]]
            with engine.begin() as conn:
                conn.execute(text("UPDATE grupos_wsp SET activo = FALSE WHERE session_name = :s"), {"s": s})
                for f in filas:
                    # un grupo nuevo hereda la configuración (silencio / multimedia) que ya tenga en la otra línea
                    conn.execute(text("""
                        INSERT INTO grupos_wsp (grupo_id, session_name, nombre, activo, actualizado, silenciado, guardar_media)
                        VALUES (:g, :s, :n, TRUE, NOW(),
                                COALESCE((SELECT bool_or(silenciado) FROM grupos_wsp WHERE grupo_id = :g), FALSE),
                                COALESCE((SELECT bool_and(guardar_media) FROM grupos_wsp WHERE grupo_id = :g), TRUE))
                        ON CONFLICT (grupo_id, session_name)
                        DO UPDATE SET nombre = COALESCE(EXCLUDED.nombre, grupos_wsp.nombre), activo = TRUE, actualizado = NOW()
                    """), {"g": f["g"], "s": s, "n": f["n"]})
            resultado[s] = len(filas)
        except Exception as e:
            resultado[s] = f"error: {e}"
    return resultado


# ==========================================
# Acciones desde el panel
# ==========================================
def enviar_texto_grupo(grupo_id, texto, session_name):
    try:
        r = requests.post(f"{url_waha('enviar_texto')}/api/sendText",
                          json={"session": session_name, "chatId": grupo_id, "text": texto},
                          headers=headers_waha(), timeout=15)
        if r.status_code in (200, 201):
            return True, ""
        return False, r.text
    except Exception as e:
        return False, str(e)


def enviar_a_grupo(nombre, texto, session_name="principal", respaldo_tel=None):
    """Avisos de los procesos a su grupo de trabajo (por nombre o por id «…@g.us»). Si el grupo no existe o WAHA falla y se da
    respaldo_tel, el aviso va a ese WhatsApp. Devuelve True si salió por algún lado."""
    if nombre.endswith("@g.us"):            # id del grupo: no depende del nombre (se puede renombrar)
        gid = nombre
    else:
        with engine.connect() as conn:
            gid = conn.execute(text("SELECT grupo_id FROM grupos_wsp WHERE nombre ILIKE :n AND activo "
                                    "ORDER BY actualizado DESC LIMIT 1"), {"n": nombre}).scalar()
    if gid:
        ok, err = enviar_texto_grupo(gid, texto, session_name)
        if ok:
            return True
        print(f"[grupos] el grupo «{nombre}» no recibió el aviso: {err[:200]}")
    if respaldo_tel:
        from utils import enviar_mensaje_whatsapp
        return bool(enviar_mensaje_whatsapp(respaldo_tel, texto, session=session_name))
    return False


def marcar_grupo_leido(grupo_id, sesiones):
    """Marca como leído en la base y (en segundo plano) en el celular de cada línea del grupo."""
    with engine.begin() as conn:
        n = conn.execute(text("UPDATE mensajes_grupo SET leido = TRUE WHERE grupo_id = :g AND leido = FALSE"),
                         {"g": grupo_id}).rowcount

    def _api():
        for s in sesiones:
            try:
                requests.post(f"{url_waha('marcar_leido')}/api/sendSeen",
                              json={"session": s, "chatId": grupo_id}, headers=headers_waha(), timeout=10)
            except Exception:
                pass
    if n:
        threading.Thread(target=_api, daemon=True).start()
    return n


def configurar_grupo(grupo_id, **campos):
    """Cambia silenciado / guardar_media en todas las líneas del grupo."""
    permitidos = {k: bool(v) for k, v in campos.items() if k in ("silenciado", "guardar_media")}
    if not permitidos:
        return
    sets = ", ".join(f"{k} = :{k}" for k in permitidos)
    with engine.begin() as conn:
        conn.execute(text(f"UPDATE grupos_wsp SET {sets} WHERE grupo_id = :g"), {"g": grupo_id, **permitidos})
    _cache_media_flag["t"] = 0.0


def borrar_media_grupo(grupo_id):
    """Quita los archivos ya guardados del grupo (el texto de los mensajes se conserva)."""
    with engine.begin() as conn:
        return conn.execute(text("""
            UPDATE mensajes_grupo SET archivo_data = NULL,
                   contenido = CASE WHEN contenido LIKE '📷%' THEN '📷 [Multimedia no guardada]' ELSE contenido END
            WHERE grupo_id = :g AND archivo_data IS NOT NULL
        """), {"g": grupo_id}).rowcount


# ==========================================
# Mantenimiento de lo ya guardado
# ==========================================
def migrar_mensajes_viejos(aplicar=False):
    """Hasta dic-2026 el webhook guardaba los mensajes de grupo como si fueran del chat privado de quien
    escribió. Esto los pasa a mensajes_grupo (marcados como leídos) y los saca de `mensajes`."""
    asegurar_tablas()
    with engine.begin() as conn:
        filas = conn.execute(text("""
            SELECT m.id_mensaje, m.whatsapp_id, m.telefono, m.tipo, m.contenido, m.archivo_data, m.fecha,
                   m.reply_to_id, m.reply_content, m.estado_waha, m.session_name, c.nombre_corto
            FROM mensajes m LEFT JOIN clientes c ON c.id_cliente = m.id_cliente
            WHERE m.whatsapp_id LIKE '%@g.us%'
        """)).fetchall()
        movidos = 0
        for f in filas:
            m = re.match(r'^(true|false)_([\d-]+@g\.us)_[^_]+(?:_(.+))?$', f.whatsapp_id)
            if not m:
                continue
            from_me = m.group(1) == 'true' or f.tipo != 'ENTRANTE'
            if not aplicar:
                movidos += 1
                continue
            conn.execute(text("""
                INSERT INTO mensajes_grupo (grupo_id, session_name, whatsapp_id, msg_uid, participante, participante_tel,
                                            participante_nombre, tipo, contenido, archivo_data, fecha, leido,
                                            reply_to_id, reply_content, estado_waha)
                VALUES (:g, :s, :w, :u, :p, :pt, :pn, :tipo, :c, :d, :f, TRUE, :rid, :rc, :est)
                ON CONFLICT DO NOTHING
            """), {"g": m.group(2), "s": f.session_name or 'principal', "w": f.whatsapp_id,
                   "u": msg_uid_de(f.whatsapp_id), "p": m.group(3), "pt": None if from_me else f.telefono,
                   "pn": "Yo" if from_me else f.nombre_corto,
                   "tipo": 'SALIENTE' if from_me else 'ENTRANTE', "c": f.contenido, "d": f.archivo_data,
                   "f": f.fecha, "rid": f.reply_to_id, "rc": f.reply_content, "est": f.estado_waha})
            conn.execute(text("""
                INSERT INTO grupos_wsp (grupo_id, session_name) VALUES (:g, :s) ON CONFLICT DO NOTHING
            """), {"g": m.group(2), "s": f.session_name or 'principal'})
            conn.execute(text("DELETE FROM mensajes WHERE id_mensaje = :i"), {"i": f.id_mensaje})
            movidos += 1
        if aplicar and movidos:
            conn.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    return movidos


def unificar_lineas():
    """Completa msg_uid, marca como «Yo» lo escrito por KM/LENTES y deja un solo registro por mensaje."""
    asegurar_tablas()
    with engine.begin() as conn:
        for id_m, wid in conn.execute(text("SELECT id_mensaje, whatsapp_id FROM mensajes_grupo WHERE msg_uid IS NULL")).fetchall():
            conn.execute(text("UPDATE mensajes_grupo SET msg_uid = :u WHERE id_mensaje = :i"),
                         {"u": msg_uid_de(wid), "i": id_m})
        mios = mis_identificadores()
        propios = 0
        for f in conn.execute(text("""SELECT id_mensaje, participante, participante_tel FROM mensajes_grupo
                                      WHERE tipo = 'ENTRANTE'""")).fetchall():
            linea = linea_de(f.participante_tel, f.participante) if mios else None
            if linea:
                conn.execute(text("""UPDATE mensajes_grupo SET tipo = 'SALIENTE', participante_nombre = 'Yo',
                                     session_name = :s, leido = TRUE WHERE id_mensaje = :i"""), {"s": linea, "i": f.id_mensaje})
                propios += 1
        # duplicados: se queda el SALIENTE (o el más antiguo) y hereda el archivo si le faltaba
        dup = conn.execute(text("""
            WITH r AS (
                SELECT id_mensaje, grupo_id, msg_uid,
                       ROW_NUMBER() OVER (PARTITION BY grupo_id, msg_uid
                                          ORDER BY (tipo = 'SALIENTE') DESC, (archivo_data IS NOT NULL) DESC, id_mensaje) AS n
                FROM mensajes_grupo
            )
            DELETE FROM mensajes_grupo m USING r WHERE m.id_mensaje = r.id_mensaje AND r.n > 1
        """)).rowcount
    _asegurar_indice_uid()
    return propios, dup


def comprimir_guardadas():
    """Recomprime las fotos ya guardadas de los grupos. Devuelve (fotos, bytes_antes, bytes_despues)."""
    asegurar_tablas()
    n, antes, despues = 0, 0, 0
    with engine.connect() as conn:
        ids = [r[0] for r in conn.execute(text("""SELECT id_mensaje FROM mensajes_grupo
                                                 WHERE archivo_data IS NOT NULL AND length(archivo_data) > 250000""")).fetchall()]
    for i in ids:
        with engine.begin() as conn:
            b = bytes(conn.execute(text("SELECT archivo_data FROM mensajes_grupo WHERE id_mensaje = :i"), {"i": i}).scalar())
            nuevo = comprimir_imagen(b)
            if len(nuevo) < len(b):
                conn.execute(text("UPDATE mensajes_grupo SET archivo_data = :d WHERE id_mensaje = :i"), {"d": nuevo, "i": i})
                n, antes, despues = n + 1, antes + len(b), despues + len(nuevo)
    return n, antes, despues


if __name__ == "__main__":
    import sys
    aplicar = "--aplicar" in sys.argv
    print(f"Mensajes de grupo dentro de 'mensajes': {migrar_mensajes_viejos(aplicar)} "
          f"({'movidos' if aplicar else 'simulación; use --aplicar'})")
    if aplicar:
        propios, dup = unificar_lineas()
        print(f"Mensajes de KM/LENTES marcados como propios: {propios} · duplicados eliminados: {dup}")
        n, a, d = comprimir_guardadas()
        print(f"Fotos recomprimidas: {n} ({a / 1e6:.1f} MB → {d / 1e6:.1f} MB)")
        print("Grupos sincronizados:", sincronizar_grupos())
