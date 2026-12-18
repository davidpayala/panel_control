"""
guias_shalom.py — Envío automático de guías Shalom al cliente (pasos 6, 8, 9 y 10 del despacho por agencia).

Flujo:
  1. Se sube la foto de la guía al grupo de WhatsApp «Seguimiento shalom» (desde 17-dic; el grupo viejo
     «Guías agencias» se sigue leyendo por si alguien sube ahí). Los avances se informan en «Seguimiento shalom»,
     donde además Claude atiende lo que se le escriba (agente_grupos.py + shalom_cli.py).
  2. Este proceso (cron cada minuto) toma las fotos nuevas del grupo y se las pasa a Claude Haiku
     (CLI `claude -p`) para leer Nro. de orden, código y los datos del destinatario.
  3. Busca la venta por agencia con el DNI y el teléfono del destinatario.
  4. Si coinciden DNI y teléfono con UNA sola venta sin guía → envía al cliente la foto + clave de recojo
     (y el recordatorio de contraentrega si queda saldo), cambia su estado y avisa en el grupo.
     Si hay dudas → queda «por revisar» en Seguimiento → 🧾 Guías Shalom y avisa en el grupo.
  5. Nro. de orden y código quedan en el panel listos para pagar el envío en la web de Shalom (paso 7, manual).

Tabla: guias_agencia. Ajustes (tabla ajustes): guias_shalom_desde (fotos anteriores se ignoran).

Uso:
    python guias_shalom.py              # procesa fotos nuevas (lo que corre el cron)
    python guias_shalom.py --leer FOTO  # solo prueba la lectura de una foto
"""
import base64
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from datetime import date, datetime

import requests
from dotenv import load_dotenv
from sqlalchemy import text

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

from database import engine
from waha_motor import url_waha, headers_waha

CLAUDE = os.path.expanduser("~/.local/bin/claude")
MODELO = "haiku"
NOMBRE_GRUPO = "Seguimiento shalom"      # avisos y fotos de guías
GRUPOS_FOTOS = [NOMBRE_GRUPO, "Guías agencias"]   # el viejo se sigue leyendo
DIAS_VENTA = 21          # se buscan ventas por agencia de los últimos N días
MAX_INTENTOS = 3         # lecturas fallidas antes de dejarla «por revisar»

# pendiente_pago es texto en la base y a veces vale 'NaN': solo se toma si es un número
PENDIENTE_SQL = "COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' THEN TRIM(v.pendiente_pago::text)::numeric END, 0)"

# Estado del cliente tras enviar la guía. Hoy el embudo solo tiene «En camino» activo en la etapa 3;
# si se activan etapas separadas para agencia/contraentrega, basta con cambiar estos nombres.
ESTADO_PAGADO = "En camino"
ESTADO_CONTRAENTREGA = "En camino"

MSG_GUIA = ("Buenas, enviamos su guía comprobante del envío realizado el día de hoy. "
            "Su clave para recojo es {clave}.")
# si el registro se hizo a mano en Shalom, en el pie de la foto se pone la clave nueva y la fecha que dio la agencia
MSG_LLEGADA = ("En agencia nos indican que su pedido llegará el {fecha}, pero haremos seguimiento de su pedido "
               "para informarle si llega antes.")
DIAS_SEMANA = ["lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"]
MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre",
         "noviembre", "diciembre"]

MSG_CONTRAENTREGA = (
    "*Recordatorio Importante*\n"
    "Por favor, ten en cuenta estos puntos para asegurar una entrega sin problemas:\n"
    "• El pago del producto *(S/{monto})* lo realizarás directamente en la agencia Shalom *(ya no a nosotros)* "
    "al momento de recoger tu paquete.\n"
    "• Una vez que el producto llegue a la agencia, tienes un plazo de 4 días para retirarlo. "
    "Pasado este tiempo, procederemos a devolver el paquete a nuestro almacén.\n"
    "¡Gracias por tu comprensión!")

PROMPT = """Lee la imagen {ruta}. Si NO es una guía/ticket de la agencia Shalom responde solo {{"es_guia": false}}.
Si lo es, responde SOLO un JSON (sin texto adicional) con:
{{"es_guia": true, "nro_orden": "...", "codigo": "...", "fecha_emision": "AAAA-MM-DD HH:MM:SS",
 "destino": "...", "destinatario_nombre": "...", "destinatario_dni": "...", "destinatario_telefono": "...",
 "forma_pago": "...", "cobro": número o null}}
- nro_orden: solo dígitos (en el ticket va pegado a la palabra CÓDIGO; no la incluyas).
- codigo: el valor después de «CÓDIGO:» (letras y números, normalmente 4).
- cobro: monto de «cobro seguro»/contraentrega si aparece; si no aparece o está cortado, null.
- Si un dato no se lee con seguridad, pon null (no adivines).{pie}"""

PIE = """
Además, junto a la foto escribieron este mensaje: «{texto}». Hoy es {hoy}. Si es guía, agrega al JSON (sacándolo
del MENSAJE, no de la foto):
 "clave_nueva": la clave de recojo de 4 dígitos que indica el mensaje, o null,
 "fecha_llegada": "AAAA-MM-DD" la fecha en que llegará según el mensaje (si solo dice el día de la semana o el
 número del día, la próxima fecha que corresponda desde hoy; «mañana» = hoy + 1), o null."""


# ==========================================
# Tablas y ajustes
# ==========================================
def asegurar_tabla():
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS guias_agencia (
                id SERIAL PRIMARY KEY,
                id_mensaje_grupo INTEGER UNIQUE,
                nro_orden TEXT,
                codigo TEXT,
                datos JSONB,
                id_venta INTEGER,
                id_cliente INTEGER,
                estado TEXT NOT NULL DEFAULT 'pendiente',
                motivo TEXT,
                intentos INTEGER DEFAULT 0,
                monto_cobro NUMERIC,
                pagado_shalom BOOLEAN DEFAULT FALSE,
                creado TIMESTAMP DEFAULT NOW(),
                enviado TIMESTAMP
            )
        """))
        conn.execute(text("ALTER TABLE guias_agencia ADD COLUMN IF NOT EXISTS clave_nueva TEXT"))
        conn.execute(text("ALTER TABLE guias_agencia ADD COLUMN IF NOT EXISTS fecha_llegada DATE"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS idx_guias_agencia_estado ON guias_agencia (estado)"))
        conn.execute(text("CREATE TABLE IF NOT EXISTS ajustes (clave TEXT PRIMARY KEY, valor TEXT)"))
        conn.execute(text("""INSERT INTO ajustes (clave, valor) VALUES ('guias_shalom_desde', :v)
                             ON CONFLICT (clave) DO NOTHING"""), {"v": datetime.now().isoformat(timespec="seconds")})


def _ajuste(conn, clave):
    return conn.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {"k": clave}).scalar()


def grupo_guias(conn, nombre=NOMBRE_GRUPO):
    return conn.execute(text("SELECT grupo_id FROM grupos_wsp WHERE nombre = :n ORDER BY session_name DESC LIMIT 1"),
                        {"n": nombre}).scalar()


# ==========================================
# Lectura de la foto (Claude Haiku)
# ==========================================
def fecha_es(d):
    return f"{DIAS_SEMANA[d.weekday()]} {d.day} de {MESES[d.month - 1]}"


def leer_guia(foto_bytes, texto=None):
    """Devuelve el dict leído de la foto. Lanza excepción si Claude falla."""
    with tempfile.TemporaryDirectory(prefix="guia_") as tmp:
        ruta = os.path.join(tmp, "guia.jpg")
        with open(ruta, "wb") as f:
            f.write(foto_bytes)
        r = subprocess.run([CLAUDE, "-p", PROMPT.format(ruta=ruta, pie=PIE.format(texto=texto.replace("»", "\""), hoy=f"{fecha_es(date.today())} de {date.today().year}") if texto else ""), "--model", MODELO, "--output-format", "json",
                            "--tools", "Read", "--allowedTools", "Read"],
                           capture_output=True, text=True, timeout=180, cwd=tmp)
    if r.returncode != 0:
        raise RuntimeError(f"claude terminó con código {r.returncode}: {(r.stderr or r.stdout)[-400:]}")
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(f"claude devolvió error: {str(salida.get('result'))[:400]}")
    m = re.search(r'\{.*\}', salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError(f"respuesta sin JSON: {salida.get('result', '')[:300]}")
    datos = json.loads(m.group(0))
    if datos.get("es_guia"):
        datos["nro_orden"] = re.sub(r'\D', '', str(datos.get("nro_orden") or "")) or None
        datos["codigo"] = re.sub(r'[^A-Za-z0-9]', '', str(datos.get("codigo") or "")).upper() or None
        datos["destinatario_dni"] = re.sub(r'\D', '', str(datos.get("destinatario_dni") or "")) or None
        tel = re.sub(r'\D', '', str(datos.get("destinatario_telefono") or ""))
        datos["destinatario_telefono"] = tel[-9:] if len(tel) >= 9 else None
        # lo del mensaje se valida contra el texto: la clave debe estar escrita tal cual y la fecha ser próxima
        clave = re.sub(r'\D', '', str(datos.get("clave_nueva") or ""))
        datos["clave_nueva"] = clave if texto and len(clave) == 4 and re.search(rf'(?<!\d){clave}(?!\d)', texto) else None
        try:
            f = date.fromisoformat(str(datos.get("fecha_llegada") or "")[:10])
            datos["fecha_llegada"] = f.isoformat() if texto and 0 <= (f - date.today()).days <= 30 else None
        except ValueError:
            datos["fecha_llegada"] = None
    return datos


# ==========================================
# Búsqueda de la venta
# ==========================================
def candidatos(conn, dni, tel):
    """Ventas por agencia recientes, sin guía enviada, cuyo destinatario coincide por DNI o teléfono.
    Devuelve lista de dicts con coincide_dni / coincide_tel."""
    if not dni and not tel:
        return []
    filas = conn.execute(text(f"""
        WITH dir AS (
            SELECT id_cliente,
                   bool_or(:dni <> '' AND regexp_replace(COALESCE(dni_receptor, ''), '\\D', '', 'g') = :dni) AS c_dni,
                   bool_or(:tel <> '' AND right(regexp_replace(COALESCE(telefono_receptor, ''), '\\D', '', 'g'), 9) = :tel) AS c_tel
            FROM direcciones WHERE activo = TRUE GROUP BY id_cliente
        ),
        tel_cli AS (   -- el teléfono de la guía también puede ser el WhatsApp del cliente
            SELECT DISTINCT id_cliente FROM telefonoscliente
            WHERE :tel <> '' AND right(regexp_replace(COALESCE(telefono, ''), '\\D', '', 'g'), 9) = :tel
        )
        SELECT v.id_venta, v.id_cliente, v.fecha_venta, v.clave_seguridad, COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' THEN TRIM(v.pendiente_pago::text)::numeric END, 0) AS pendiente,
               v.total_venta, c.nombre_corto,
               COALESCE(dir.c_dni, FALSE) AS coincide_dni,
               (COALESCE(dir.c_tel, FALSE) OR tc.id_cliente IS NOT NULL) AS coincide_tel
        FROM ventas v
        JOIN clientes c ON c.id_cliente = v.id_cliente
        LEFT JOIN dir ON dir.id_cliente = v.id_cliente
        LEFT JOIN tel_cli tc ON tc.id_cliente = v.id_cliente
        WHERE v.anulado = FALSE AND v.tipo_envio ILIKE 'agencia%'
          AND v.fecha_venta >= NOW() - INTERVAL '{DIAS_VENTA} days'
          AND (COALESCE(dir.c_dni, FALSE) OR COALESCE(dir.c_tel, FALSE) OR tc.id_cliente IS NOT NULL)
          AND NOT EXISTS (SELECT 1 FROM guias_agencia g WHERE g.id_venta = v.id_venta AND g.estado = 'enviada')
        ORDER BY v.id_venta DESC
    """), {"dni": dni or "", "tel": tel or ""}).mappings().fetchall()
    # una venta por cliente (la más reciente)
    vistos, res = set(), []
    for f in filas:
        if f["id_cliente"] not in vistos:
            vistos.add(f["id_cliente"])
            res.append(dict(f))
    return res


def ventas_sin_guia(conn):
    """Para el panel: ventas por agencia recientes sin guía enviada (para asignar a mano)."""
    return [dict(r) for r in conn.execute(text(f"""
        SELECT DISTINCT ON (v.id_cliente) v.id_venta, v.id_cliente, v.fecha_venta, v.clave_seguridad,
               COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' THEN TRIM(v.pendiente_pago::text)::numeric END, 0) AS pendiente, c.nombre_corto
        FROM ventas v JOIN clientes c ON c.id_cliente = v.id_cliente
        WHERE v.anulado = FALSE AND v.tipo_envio ILIKE 'agencia%'
          AND v.fecha_venta >= NOW() - INTERVAL '{DIAS_VENTA} days'
          AND NOT EXISTS (SELECT 1 FROM guias_agencia g WHERE g.id_venta = v.id_venta AND g.estado = 'enviada')
        ORDER BY v.id_cliente, v.id_venta DESC
    """)).mappings().fetchall()]


# ==========================================
# Envío al cliente
# ==========================================
def _monto(x):
    x = float(x or 0)
    return f"{x:.0f}" if abs(x - round(x)) < 0.005 else f"{x:.2f}"


def destino_cliente(conn, id_cliente):
    """(teléfono o LID por el que conversa el cliente, línea del último chat)."""
    ult = conn.execute(text("""
        SELECT telefono, session_name FROM mensajes
        WHERE id_cliente = :id AND telefono IS NOT NULL
        ORDER BY (tipo = 'ENTRANTE') DESC, fecha DESC LIMIT 1
    """), {"id": id_cliente}).fetchone()
    linea = conn.execute(text("""
        SELECT session_name FROM mensajes WHERE id_cliente = :id AND session_name IN ('principal', 'default')
        ORDER BY fecha DESC LIMIT 1
    """), {"id": id_cliente}).scalar() or "principal"
    destino = ult.telefono if ult else None
    if not destino:
        t = conn.execute(text("""
            SELECT COALESCE(NULLIF(telefono, ''), lid) FROM telefonoscliente
            WHERE id_cliente = :id AND activo = TRUE ORDER BY es_principal DESC, id_telefono DESC LIMIT 1
        """), {"id": id_cliente}).scalar()
        destino = t
    return destino, linea


def _post(endpoint, payload, timeout=45):
    r = requests.post(f"{url_waha('enviar_imagen' if endpoint != 'sendText' else 'enviar_texto')}/api/{endpoint}",
                      json=payload, headers=headers_waha(), timeout=timeout)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"WAHA {endpoint} respondió {r.status_code}: {r.text[:200]}")


def enviar_guia(id_guia, id_venta=None):
    """Envía foto + clave (+ recordatorio de contraentrega), registra en el chat y cambia el estado.
    id_venta permite asignar la venta a mano desde el panel. Devuelve texto de resumen."""
    from utils import chat_id_waha
    with engine.connect() as conn:
        g = conn.execute(text("SELECT * FROM guias_agencia WHERE id = :i"), {"i": id_guia}).mappings().fetchone()
        id_venta = id_venta or g["id_venta"]
        v = conn.execute(text("""SELECT v.id_venta, v.id_cliente, v.clave_seguridad, COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' THEN TRIM(v.pendiente_pago::text)::numeric END, 0) AS pendiente,
                                        c.nombre_corto FROM ventas v JOIN clientes c USING (id_cliente) WHERE v.id_venta = :v"""),
                         {"v": id_venta}).mappings().fetchone()
        reg = conn.execute(text("""SELECT cobro, monto_envio FROM shalom_registros WHERE id_venta = :v AND estado = 'registrado'
                                   ORDER BY id DESC LIMIT 1"""), {"v": id_venta}).fetchone() if _hay_registros(conn) else None
        foto = conn.execute(text("SELECT archivo_data FROM mensajes_grupo WHERE id_mensaje = :m"),
                            {"m": g["id_mensaje_grupo"]}).scalar()
        destino, linea = destino_cliente(conn, v["id_cliente"])
    if g["clave_nueva"] and g["clave_nueva"] != v["clave_seguridad"]:
        # clave puesta a mano en Shalom: queda como la clave de la venta
        with engine.begin() as conn:
            conn.execute(text("UPDATE ventas SET clave_seguridad = :c WHERE id_venta = :v"),
                         {"c": g["clave_nueva"], "v": v["id_venta"]})
        v = {**v, "clave_seguridad": g["clave_nueva"]}
    if not v["clave_seguridad"]:
        raise RuntimeError("la venta no tiene clave de recojo")
    chat_id = chat_id_waha(destino)
    if not chat_id:
        raise RuntimeError("el cliente no tiene teléfono ni LID de WhatsApp")

    texto = MSG_GUIA.format(clave=v["clave_seguridad"])
    if g["fecha_llegada"]:
        texto += "\n" + MSG_LLEGADA.format(fecha=fecha_es(g["fecha_llegada"]))
    _post("sendImage", {"session": linea, "chatId": chat_id, "caption": texto,
                        "file": {"mimetype": "image/jpeg", "filename": f"guia_{g['nro_orden'] or id_guia}.jpg",
                                 "data": base64.b64encode(bytes(foto)).decode()}})
    mensajes = [(texto, bytes(foto))]
    # si el envío se registró desde el panel, manda lo que se puso en Shalom (cobro seguro corregido a mano)
    pendiente = float(reg.cobro) if reg is not None and reg.cobro is not None else float(v["pendiente"] or 0)
    if pendiente > 0:
        time.sleep(2)
        recordatorio = MSG_CONTRAENTREGA.format(monto=_monto(pendiente))
        _post("sendText", {"session": linea, "chatId": chat_id, "text": recordatorio}, timeout=15)
        mensajes.append((recordatorio, None))

    estado = ESTADO_CONTRAENTREGA if pendiente > 0 else ESTADO_PAGADO
    with engine.begin() as conn:
        for contenido, archivo in mensajes:
            # el webhook fusiona su eco con esta fila (mismo texto, whatsapp_id vacío)
            conn.execute(text("""
                INSERT INTO mensajes (id_cliente, telefono, tipo, contenido, fecha, leido, session_name, origen_bot, archivo_data)
                VALUES (:idc, :t, 'SALIENTE_BOT', :c, NOW(), TRUE, :s, 'GUIA', :d)
            """), {"idc": v["id_cliente"], "t": destino, "c": contenido, "s": linea, "d": archivo})
        conn.execute(text("""
            UPDATE clientes SET estado = :e,
                   id_etapa = COALESCE((SELECT id_etapa FROM etapascliente WHERE LOWER(TRIM(subgrupo)) = LOWER(:e) LIMIT 1), id_etapa)
            WHERE id_cliente = :id
        """), {"e": estado, "id": v["id_cliente"]})
        conn.execute(text("""
            UPDATE guias_agencia SET estado = 'enviada', enviado = NOW(), id_venta = :v, id_cliente = :c,
                   monto_cobro = :m, motivo = NULL WHERE id = :i
        """), {"v": v["id_venta"], "c": v["id_cliente"], "m": pendiente, "i": id_guia})
        conn.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    cobro = f" · contraentrega S/{_monto(pendiente)}" if pendiente > 0 else " · pagado"
    return (f"✅ Guía {g['nro_orden']} (código {g['codigo']}) enviada a {v['nombre_corto']} "
            f"por {'KM' if linea == 'principal' else 'LENTES'} · clave {v['clave_seguridad']}"
            f"{' (nueva)' if g['clave_nueva'] else ''}{cobro}"
            f"{' · llega el ' + fecha_es(g['fecha_llegada']) if g['fecha_llegada'] else ''}. "
            f"Falta pagar el envío en Shalom"
            + (f" (S/{float(reg.monto_envio):.2f})." if reg is not None and reg.monto_envio is not None else "."))


def _hay_registros(conn):
    return bool(conn.execute(text("SELECT to_regclass('shalom_registros')")).scalar())


def avisar_grupo(conn_grupo_id, texto):
    """Avance en el grupo «Seguimiento shalom» (lo escribe la línea KM)."""
    try:
        requests.post(f"{url_waha('enviar_texto')}/api/sendText",
                      json={"session": "principal", "chatId": conn_grupo_id, "text": texto},
                      headers=headers_waha(), timeout=15)
    except Exception as e:
        print(f"[guias] no se pudo avisar en el grupo: {e}")


# ==========================================
# Proceso principal
# ==========================================
def procesar_foto(id_guia, foto, grupo_id, texto=None):
    texto = (texto or "").strip()
    if texto.startswith(("📷", "🎥", "🎵", "📄", "🖼")):
        texto = ""
    with engine.begin() as conn:
        conn.execute(text("UPDATE guias_agencia SET intentos = intentos + 1 WHERE id = :i"), {"i": id_guia})
    try:
        datos = leer_guia(bytes(foto), texto or None)
    except Exception as e:
        with engine.begin() as conn:
            intentos = conn.execute(text("""UPDATE guias_agencia SET motivo = :m,
                       estado = CASE WHEN intentos >= :max THEN 'revisar' ELSE 'pendiente' END
                       WHERE id = :i RETURNING intentos"""), {"m": f"No se pudo leer: {e}"[:500], "max": MAX_INTENTOS, "i": id_guia}).scalar()
        print(f"[guias] lectura fallida ({intentos}): {e}")
        return
    if not datos.get("es_guia"):
        with engine.begin() as conn:
            conn.execute(text("UPDATE guias_agencia SET estado = 'no_es_guia', datos = :d WHERE id = :i"),
                         {"d": json.dumps(datos), "i": id_guia})
        return

    nro, codigo = datos.get("nro_orden"), datos.get("codigo")
    with engine.begin() as conn:
        repetida = nro and conn.execute(text("SELECT 1 FROM guias_agencia WHERE nro_orden = :n AND id <> :i"),
                                        {"n": nro, "i": id_guia}).scalar()
        conn.execute(text("""UPDATE guias_agencia SET datos = :d, nro_orden = :n, codigo = :c, clave_nueva = :k,
                                 fecha_llegada = :f WHERE id = :i"""),
                     {"d": json.dumps(datos, ensure_ascii=False), "n": nro, "c": codigo, "k": datos.get("clave_nueva"),
                      "f": datos.get("fecha_llegada"), "i": id_guia})
        if repetida:
            conn.execute(text("UPDATE guias_agencia SET estado = 'duplicada' WHERE id = :i"), {"i": id_guia})
            return
        cands = candidatos(conn, datos.get("destinatario_dni"), datos.get("destinatario_telefono"))
        # Si el envío lo registró el panel en Shalom (shalom_registro.py), el Nro. de orden identifica la venta
        por_registro = None
        if nro:
            try:
                por_registro = conn.execute(text(f"""
                    SELECT v.id_venta, v.id_cliente, v.fecha_venta, v.clave_seguridad, COALESCE(r.cobro, {PENDIENTE_SQL}) AS pendiente,
                           v.total_venta, c.nombre_corto, TRUE AS coincide_dni, TRUE AS coincide_tel
                    FROM shalom_registros r JOIN ventas v ON v.id_venta = r.id_venta JOIN clientes c ON c.id_cliente = v.id_cliente
                    WHERE r.nro_orden = :n AND r.estado = 'registrado'
                      AND NOT EXISTS (SELECT 1 FROM guias_agencia g WHERE g.id_venta = v.id_venta AND g.estado = 'enviada')
                    LIMIT 1
                """), {"n": nro}).mappings().fetchone()
            except Exception:
                por_registro = None     # la tabla aún no existe
        if por_registro:
            cands = [dict(por_registro)]

    motivo = None
    if not nro or not codigo:
        motivo = "No se leyó bien el Nro. de orden o el código"
    elif len(nro) < 9:
        # en la guía el último dígito va pegado a «CÓDIGO» y a veces se pierde al leer la foto
        motivo = f"El Nro. de orden leído ({nro}) tiene menos de 9 dígitos: revísalo en la foto"
    elif not cands:
        motivo = (f"No encontré una venta por agencia sin guía para DNI {datos.get('destinatario_dni') or '?'} "
                  f"/ tel. {datos.get('destinatario_telefono') or '?'}")
    elif len(cands) > 1:
        motivo = "Hay varias ventas posibles: " + ", ".join(c["nombre_corto"] or str(c["id_cliente"]) for c in cands)
    elif not cands[0]["coincide_dni"]:
        # el DNI basta (se toma la última venta reciente del cliente sin guía); en la guía el teléfono a veces
        # es otro o de relleno (900000000). Solo con el teléfono no: puede ser de otra persona
        motivo = f"Solo coincide el teléfono con {cands[0]['nombre_corto']} (el DNI de la guía es otro)"
    elif texto and re.search(r'clave', texto, re.I) and not datos.get("clave_nueva"):
        motivo = f"No entendí la clave del mensaje «{texto[:80]}» (debe ser de 4 dígitos)"
    elif texto and re.search(r'lleg|\d{1,2}\s*[/-]\s*\d{1,2}|lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bado|domingo|ma[ñn]ana',
                             texto, re.I) and not datos.get("fecha_llegada"):
        motivo = f"No entendí la fecha de llegada del mensaje «{texto[:80]}»"
    elif not cands[0]["clave_seguridad"] and not datos.get("clave_nueva"):
        motivo = f"La venta de {cands[0]['nombre_corto']} no tiene clave de recojo"
    else:
        cobro_guia = datos.get("cobro")
        pendiente = float(cands[0]["pendiente"] or 0)
        try:
            cobro_guia = float(cobro_guia) if cobro_guia is not None else None
        except (TypeError, ValueError):
            cobro_guia = None
        if cobro_guia is not None and abs(cobro_guia - pendiente) > 0.5:
            motivo = f"El cobro de la guía (S/{_monto(cobro_guia)}) no coincide con el saldo de la venta (S/{_monto(pendiente)})"

    with engine.begin() as conn:
        conn.execute(text("UPDATE guias_agencia SET id_venta = :v, id_cliente = :c WHERE id = :i"),
                     {"v": cands[0]["id_venta"] if len(cands) == 1 else None,
                      "c": cands[0]["id_cliente"] if len(cands) == 1 else None, "i": id_guia})
    if motivo:
        with engine.begin() as conn:
            conn.execute(text("UPDATE guias_agencia SET estado = 'revisar', motivo = :m WHERE id = :i"), {"m": motivo, "i": id_guia})
        avisar_grupo(grupo_id, f"⚠️ Guía {nro or '?'} (código {codigo or '?'}): {motivo}. Revísala en el panel → Seguimiento → Guías Shalom o dime aquí a qué venta corresponde.")
        return
    try:
        avisar_grupo(grupo_id, enviar_guia(id_guia, cands[0]["id_venta"]))
    except Exception as e:
        with engine.begin() as conn:
            conn.execute(text("UPDATE guias_agencia SET estado = 'revisar', motivo = :m WHERE id = :i"),
                         {"m": f"Falló el envío: {e}"[:500], "i": id_guia})
        avisar_grupo(grupo_id, f"⚠️ Guía {nro}: no se pudo enviar al cliente ({e}). Revísala en el panel o dime aquí qué hacer.")


def procesar():
    asegurar_tabla()
    with engine.begin() as conn:
        grupo_id = grupo_guias(conn)
        if not grupo_id:
            print(f"[guias] no existe el grupo «{NOMBRE_GRUPO}»")
            return
        desde = _ajuste(conn, "guias_shalom_desde")
        # registra las fotos nuevas del grupo (las anteriores a la instalación se ignoran)
        ids_fotos = [g for g in (grupo_guias(conn, n) for n in GRUPOS_FOTOS) if g]
        conn.execute(text("""
            INSERT INTO guias_agencia (id_mensaje_grupo)
            SELECT id_mensaje FROM mensajes_grupo
            WHERE grupo_id = ANY(:gs) AND archivo_data IS NOT NULL AND fecha >= CAST(:desde AS TIMESTAMP)
              AND length(archivo_data) > 5000
              AND substring(archivo_data from 1 for 2) = '\\xffd8'::bytea
            ON CONFLICT (id_mensaje_grupo) DO NOTHING
        """), {"gs": ids_fotos, "desde": desde})
        pendientes = conn.execute(text("""
            SELECT g.id, m.archivo_data, m.contenido FROM guias_agencia g JOIN mensajes_grupo m ON m.id_mensaje = g.id_mensaje_grupo
            WHERE g.estado = 'pendiente' ORDER BY g.id
        """)).fetchall()
    for id_guia, foto, texto in pendientes:
        print(f"[guias] {datetime.now():%H:%M:%S} procesando foto {id_guia}")
        procesar_foto(id_guia, foto, grupo_id, texto)


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--leer":
        with open(sys.argv[2], "rb") as f:
            print(json.dumps(leer_guia(f.read()), ensure_ascii=False, indent=2))
    else:
        procesar()
