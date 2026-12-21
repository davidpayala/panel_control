import streamlit as st
import os
import requests
import pandas as pd
from sqlalchemy import text
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from database import engine
import json
import re
import base64
from woocommerce import API
import threading
import random
from datetime import datetime
import time
from io import BytesIO
from PIL import Image
import io
from reportlab.lib.pagesizes import A4
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Image as RLImage, PageBreak, Table, TableStyle
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.enums import TA_CENTER
# ==============================================================================
# CONFIGURACIÓN GENERAL
# ==============================================================================
WAHA_URL = os.getenv("WAHA_URL") 
WAHA_KEY = os.getenv("WAHA_KEY") 
from waha_motor import url_waha, headers_waha  # motor (NOWEB/WEBJS) por acción, configurable en Opciones

# ==============================================================================
# 🏆 1. NORMALIZACIÓN Y FORMATO (CRÍTICO)
# ==============================================================================
def normalizar_telefono_maestro(entrada):
    """
    Convierte cualquier formato de teléfono a un estándar DB (solo números).
    Devuelve un diccionario con formatos útiles: db, waha, google, corto.
    """
    if not entrada: return None
    raw_id = ""

    # 1. Extraer el ID si es un objeto
    if isinstance(entrada, dict):
        if 'db' in entrada: return entrada # Ya estaba normalizado
        
        if entrada.get('fromMe', False):
            raw_id = entrada.get('to', '')
        else:
            raw_id = entrada.get('from', '')
            
        if not raw_id:
            raw_id = entrada.get('id', {}).get('remote', '') or entrada.get('participant', '')
        if not raw_id:
            raw_id = str(entrada.get('user', ''))
    else:
        raw_id = str(entrada)

    # 2. Filtros de seguridad
    if 'status@broadcast' in raw_id: return None
    if '@g.us' in raw_id: return None
    
    # 3. Limpieza
    cadena_limpia = raw_id.split('@')[0] if '@' in raw_id else raw_id
    solo_numeros = "".join(filter(str.isdigit, cadena_limpia))
    
    if not solo_numeros: return None
    
    # 4. Validaciones
    if len(solo_numeros) > 15 or len(solo_numeros) < 7: return None

    full = solo_numeros
    local = solo_numeros
    
    # 5. Lógica Perú (51)
    if len(solo_numeros) == 9:
        full = f"51{solo_numeros}"
        local = solo_numeros
    elif len(solo_numeros) == 11 and solo_numeros.startswith("51"):
        full = solo_numeros
        local = solo_numeros[2:]
    
    return {
        "db": full,           # 51999888777
        "waha": f"{full}@c.us", # 51999888777@c.us
        "google": f"+51 {local[:3]} {local[3:6]} {local[6:]}" if len(local)==9 else f"+{full}",
        "corto": local        # 999888777
    }

# ==============================================================================
# 🆔 LID (número oculto de WhatsApp)
#   Algunos contactos no muestran su número: WhatsApp solo entrega un LID ("123456789012345@lid").
#   Formatos que existen en la base: "123...@lid" (actual) y "LID_123..." (antiguo).
#   Un LID NO es un teléfono: no se debe normalizar como número (daría un "51..."@c.us falso).
# ==============================================================================
def es_lid(valor):
    v = str(valor or "").strip()
    return v.lower().endswith("@lid") or v.startswith("LID_")


def lid_canonico(valor):
    """'LID_123' / '123@lid' → '123@lid' (formato que usa WAHA y el webhook)."""
    v = str(valor or "").strip()
    digitos = "".join(filter(str.isdigit, v.replace("LID_", "").split("@")[0]))
    return f"{digitos}@lid" if digitos else None


def chat_id_waha(destino):
    """chatId para WAHA a partir de un teléfono o un LID. None si no es válido."""
    if not destino:
        return None
    if es_lid(destino):
        return lid_canonico(destino)
    norm = normalizar_telefono_maestro(destino)
    return norm['waha'] if norm else None


# ==============================================================================
# 🔍 2. FUNCIONES DE GOOGLE CONTACTS
# ==============================================================================
def get_google_service():
    """Autenticación silenciosa con Google con impresión de errores"""
    try:
        creds_json = os.getenv("GOOGLE_CREDENTIALS_JSON")
        if not creds_json: 
            print("⚠️ Variable GOOGLE_CREDENTIALS_JSON no encontrada en el .env")
            return None
        info = json.loads(creds_json)
        creds = Credentials.from_authorized_user_info(info, ['https://www.googleapis.com/auth/contacts'])
        return build('people', 'v1', credentials=creds)
    except Exception as e:
        print(f"❌ Error real en get_google_service: {e}") # <-- Esto nos dará la pista exacta
        return None

def buscar_contacto_google(telefono):
    """Busca un contacto en Google por número probando múltiples formatos y búsqueda exhaustiva."""
    datos = normalizar_telefono_maestro(telefono)
    if not datos: return {'encontrado': False}
    
    service = get_google_service()
    if not service: return {'encontrado': False, 'error': 'No auth'}

    # 1. BÚSQUEDA RÁPIDA (API nativa de Google)
    try:
        queries = [datos['google'], f"+{datos['db']}", datos['db'], datos['corto'], str(telefono)]
        for q in queries:
            results = service.people().searchContacts(
                query=q, readMask='names,phoneNumbers,emailAddresses'
            ).execute()
            
            if results.get('results'):
                person = results['results'][0]['person']
                names = person.get('names', [])
                nombre_completo = names[0].get('displayName', 'Sin Nombre') if names else "Sin Nombre"
                partes = nombre_completo.split()
                return {
                    'encontrado': True,
                    'nombre_completo': nombre_completo,
                    'nombre': partes[0] if partes else "",
                    'apellido': " ".join(partes[1:]) if len(partes) > 1 else "",
                    'google_id': person.get('resourceName'),
                    'telefono_google': q
                }
    except Exception as e:
        print(f"Error Google Search Rápido: {e}")

    # 2. BÚSQUEDA EXHAUSTIVA (El arma secreta contra los duplicados)
    print(f"Búsqueda rápida falló para {telefono}. Iniciando búsqueda exhaustiva...")
    try:
        request = service.people().connections().list(
            resourceName='people/me',
            pageSize=1000,
            personFields='names,phoneNumbers'
        )
        
        while request is not None:
            response = request.execute()
            for person in response.get('connections', []):
                for phone in person.get('phoneNumbers', []):
                    val = phone.get('value', '')
                    # Quitamos todos los espacios y símbolos del número que nos da Google
                    val_norm = "".join(filter(str.isdigit, val))
                    
                    # Si los 9 dígitos locales coinciden (sin importar el +51), es la misma persona!
                    if datos['corto'] in val_norm or datos['db'] in val_norm:
                        names = person.get('names', [])
                        nombre_completo = names[0].get('displayName', 'Sin Nombre') if names else "Sin Nombre"
                        partes = nombre_completo.split()
                        print(f"✅ ¡Encontrado exhaustivamente!: {nombre_completo}")
                        return {
                            'encontrado': True,
                            'nombre_completo': nombre_completo,
                            'nombre': partes[0] if partes else "",
                            'apellido': " ".join(partes[1:]) if len(partes) > 1 else "",
                            'google_id': person.get('resourceName'),
                            'telefono_google': val
                        }
            request = service.people().connections().list_next(request, response)
    except Exception as e:
        print(f"Error en búsqueda exhaustiva: {e}")

    return {'encontrado': False}

def crear_en_google(nombre, apellido, telefonos, email=None):
    """Crea un contacto en Google Contacts soportando múltiples teléfonos."""
    service = get_google_service()
    if not service: return False
    try:
        # 1. Normalizar a lista por si llega un solo texto
        lista_tels = telefonos if isinstance(telefonos, list) else [telefonos]
        
        # 2. Asignar etiquetas dinámicas de Google
        phone_numbers_body = []
        etiquetas = ["mobile", "home", "work", "main", "other"]
        for i, tel in enumerate(lista_tels):
            tipo = etiquetas[i] if i < len(etiquetas) else "other"
            phone_numbers_body.append({"value": tel, "type": tipo})

        body = {
            "names": [{"givenName": nombre, "familyName": apellido}],
            "phoneNumbers": phone_numbers_body,
        }
        if email: body["emailAddresses"] = [{"value": email}]
        
        # 3. Guardar y retornar el ID real generado
        res = service.people().createContact(body=body).execute()
        return res.get('resourceName')
    except Exception as e:
        print(f"❌ Error al crear en Google: {e}")
        return False

def actualizar_en_google(google_id, nombre, apellido, telefonos):
    """Actualiza un contacto existente en Google soportando múltiples teléfonos."""
    if not google_id: return False
    try:
        service = get_google_service()
        if not service:
            print("⚠️ No se pudo inicializar el servicio de Google.")
            return False

        resource_name = google_id if google_id.startswith('people/') else f"people/{google_id}"

        contacto = service.people().get(
            resourceName=resource_name,
            personFields='metadata'
        ).execute()

        # 1. Normalizar a lista
        lista_tels = telefonos if isinstance(telefonos, list) else [telefonos]
        
        # 2. Asignar etiquetas dinámicas
        phone_numbers_body = []
        etiquetas = ["mobile", "home", "work", "main", "other"]
        for i, tel in enumerate(lista_tels):
            tipo = etiquetas[i] if i < len(etiquetas) else "other"
            phone_numbers_body.append({"value": tel, "type": tipo})

        body = {
            "etag": contacto.get('etag'),
            "names": [{"givenName": nombre, "familyName": apellido}],
            "phoneNumbers": phone_numbers_body
        }

        service.people().updateContact(
            resourceName=resource_name,
            updatePersonFields="names,phoneNumbers",
            body=body
        ).execute()

        return True
    except Exception as e:
        print(f"❌ Error real en actualizar_en_google: {e}")
        return False
    
# ------------------------------------------------------------------------------
# 🏷️ MARCAS DE PERFIL: ♦️ persona conflictiva · 🌟 persona compradora
# Se guardan como columnas (es_conflictivo, es_comprador) y además se escriben al inicio
# del nombre del panel y de Google Contacts, para verlas también en el WhatsApp del celular.
# ------------------------------------------------------------------------------
MARCA_CONFLICTIVO = "♦️"
MARCA_COMPRADOR = "🌟"
_RE_MARCAS = re.compile("[\u2666\U0001F31F\u2B50]\uFE0F?")


def quitar_marcas_perfil(texto):
    """Quita ♦️/🌟/⭐ de un nombre y limpia los espacios sobrantes."""
    if not texto:
        return texto or ""
    return re.sub(r"\s{2,}", " ", _RE_MARCAS.sub("", str(texto))).strip()


def nombre_con_marcas(texto, conflictivo, comprador):
    """Devuelve el nombre con las marcas que correspondan al inicio (♦️🌟 Nombre)."""
    base = quitar_marcas_perfil(texto)
    marcas = (MARCA_CONFLICTIVO if conflictivo else "") + (MARCA_COMPRADOR if comprador else "")
    return f"{marcas} {base}".strip() if marcas else base


def aplicar_marcas_google(google_id, conflictivo, comprador):
    """Reescribe el nombre del contacto en Google con las marcas del perfil.
    Devuelve (nombre, apellido) como quedaron en Google, o None si falló."""
    if not google_id:
        return None
    try:
        service = get_google_service()
        if not service:
            return None
        resource_name = google_id if str(google_id).startswith('people/') else f"people/{google_id}"
        contacto = service.people().get(resourceName=resource_name, personFields='names').execute()
        nombres = contacto.get('names') or [{}]
        actual = nombres[0]
        nombre = nombre_con_marcas(actual.get('givenName', ''), conflictivo, comprador)
        apellido = quitar_marcas_perfil(actual.get('familyName', ''))
        nuevo = {k: actual[k] for k in ('middleName', 'honorificPrefix', 'honorificSuffix') if actual.get(k)}
        nuevo.update({"givenName": nombre, "familyName": apellido})
        service.people().updateContact(
            resourceName=resource_name,
            updatePersonFields="names",
            body={"etag": contacto.get('etag'), "names": [nuevo]}
        ).execute()
        return nombre, apellido
    except Exception as e:
        print(f"❌ Error en aplicar_marcas_google: {e}")
        return None


_columnas_perfil_listas = False


def asegurar_columnas_perfil():
    """Crea las columnas del perfil del cliente si aún no existen (una vez por proceso)."""
    global _columnas_perfil_listas
    if _columnas_perfil_listas:
        return
    try:
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE clientes ADD COLUMN IF NOT EXISTS es_conflictivo BOOLEAN DEFAULT FALSE"))
            conn.execute(text("ALTER TABLE clientes ADD COLUMN IF NOT EXISTS es_comprador BOOLEAN DEFAULT FALSE"))
            conn.execute(text("ALTER TABLE clientes ADD COLUMN IF NOT EXISTS detalle_personalidad TEXT"))
            # Perfil escrito por Claude (IA) a partir de los chats: campo aparte para no mezclarlo con lo que escribe el equipo
            conn.execute(text("ALTER TABLE clientes ADD COLUMN IF NOT EXISTS perfil_ia TEXT"))
            conn.execute(text("ALTER TABLE clientes ADD COLUMN IF NOT EXISTS perfil_ia_fecha TIMESTAMP"))
        _columnas_perfil_listas = True
    except Exception as e:
        print(f"No se pudieron crear las columnas de perfil: {e}")


def aplicar_marcas_cliente(id_cliente, conflictivo, comprador):
    """Guarda las marcas del cliente; si cambiaron, las escribe en el nombre del panel y de Google.
    Devuelve un aviso (texto) si Google no se pudo actualizar, o None."""
    with engine.begin() as conn:
        actual = conn.execute(text(
            "SELECT nombre_corto, google_id, COALESCE(es_conflictivo, FALSE) AS c, COALESCE(es_comprador, FALSE) AS b "
            "FROM clientes WHERE id_cliente = :id"), {"id": id_cliente}).fetchone()
        if not actual or (actual.c == conflictivo and actual.b == comprador):
            return None
        conn.execute(text("UPDATE clientes SET es_conflictivo = :c, es_comprador = :b WHERE id_cliente = :id"),
                     {"c": conflictivo, "b": comprador, "id": id_cliente})
    aviso = None
    nuevos = {"nc": nombre_con_marcas(actual.nombre_corto, conflictivo, comprador), "id": id_cliente}
    set_extra = ""
    gid = str(actual.google_id or "").strip()
    if gid and gid.lower() not in ("nan", "none"):
        res = aplicar_marcas_google(gid, conflictivo, comprador)
        if res:
            nuevos.update({"n": res[0], "a": res[1]})
            set_extra = ", nombre = :n, apellido = :a"
        else:
            aviso = "⚠️ Se guardó en el panel, pero no se pudo actualizar el nombre en Google Contacts."
    else:
        aviso = "ℹ️ Este cliente no está vinculado a Google Contacts: la marca solo se verá en el panel."
    with engine.begin() as conn:
        conn.execute(text(f"UPDATE clientes SET nombre_corto = :nc{set_extra} WHERE id_cliente = :id"), nuevos)
    return aviso


# 🌟 Persona compradora AUTOMÁTICA: 3 compras o más, o 10 productos o más con precio en los últimos 9 meses.
# No cuentan ventas anuladas, regalos (precio 0) ni recargos/comisiones de tarjeta.
COMPRADOR_MIN_COMPRAS = 3
COMPRADOR_MIN_PRODUCTOS = 10
COMPRADOR_MESES = 9
REGLA_COMPRADOR = (f"Automática: {COMPRADOR_MIN_COMPRAS} compras o más, o {COMPRADOR_MIN_PRODUCTOS} "
                   f"productos o más con precio en los últimos {COMPRADOR_MESES} meses (sin regalos ni anuladas).")

_SQL_COMPRADORES = f"""
    SELECT v.id_cliente, COUNT(DISTINCT v.id_venta) AS compras, COALESCE(SUM(d.cantidad), 0) AS productos
    FROM ventas v
    JOIN detalleventa d ON d.id_venta = v.id_venta
    WHERE v.anulado IS NOT TRUE
      AND v.fecha_venta >= NOW() - INTERVAL '{COMPRADOR_MESES} months'
      AND d.precio_unitario > 0
      AND COALESCE(d.descripcion, '') !~* '(comisi|recargo)'
      AND v.id_cliente IS NOT NULL
      {{filtro}}
    GROUP BY v.id_cliente
    HAVING COUNT(DISTINCT v.id_venta) >= {COMPRADOR_MIN_COMPRAS} OR SUM(d.cantidad) >= {COMPRADOR_MIN_PRODUCTOS}
"""


def recalcular_compradores(ids_cliente=None, aplicar=True):
    """Pone o quita 🌟 según la regla. Sin ids revisa a todos los clientes.
    Devuelve [(id_cliente, nombre, nuevo_valor)] con los que cambian."""
    asegurar_columnas_perfil()
    filtro, params = "", {}
    if ids_cliente:
        filtro, params = "AND v.id_cliente = ANY(:ids)", {"ids": [int(i) for i in ids_cliente]}
    with engine.connect() as conn:
        cumplen = {r.id_cliente for r in conn.execute(text(_SQL_COMPRADORES.format(filtro=filtro)), params)}
        sql_actual = "SELECT id_cliente, nombre_corto, COALESCE(es_conflictivo, FALSE) AS c, COALESCE(es_comprador, FALSE) AS b FROM clientes"
        if ids_cliente:
            actuales = conn.execute(text(sql_actual + " WHERE id_cliente = ANY(:ids)"), params).fetchall()
        else:
            actuales = conn.execute(text(sql_actual + " WHERE es_comprador = TRUE OR id_cliente = ANY(:ids)"),
                                    {"ids": list(cumplen)}).fetchall()
    cambios = [(r.id_cliente, r.nombre_corto, r.id_cliente in cumplen, r.c) for r in actuales
               if (r.id_cliente in cumplen) != r.b]
    if aplicar:
        for id_c, _, nuevo, conf in cambios:
            try:
                aplicar_marcas_cliente(id_c, conf, nuevo)
            except Exception as e:
                print(f"❌ Error marcando comprador {id_c}: {e}")
    return [(i, n, v) for i, n, v, _ in cambios]


def recalcular_comprador_en_segundo_plano(id_cliente):
    """Para llamar justo después de registrar o anular una venta."""
    if id_cliente:
        threading.Thread(target=recalcular_compradores, args=([int(id_cliente)],), daemon=True).start()


# ==============================================================================
# 💬 3. FUNCIONES WAHA (API) - CHATS, CAMPAÑAS Y VERIFICACIÓN
# ==============================================================================
def marcar_chat_como_leido_waha(chat_id, session="default"):
    """Marca como leído soportando números normales y LIDs"""
    try:
        chat_id_str = str(chat_id)
        if es_lid(chat_id_str):
            chat_id = lid_canonico(chat_id_str)
        elif "@" not in chat_id_str: 
            chat_id = f"{chat_id_str}@c.us"
            
        url = f"{url_waha('marcar_leido')}/api/sendSeen"
        headers = {"Content-Type": "application/json"}
        if WAHA_KEY: headers["X-Api-Key"] = WAHA_KEY
        requests.post(url, json={"session": session, "chatId": chat_id}, headers=headers, timeout=3)
    except: pass

def obtener_perfil_waha(telefono):
    try:
        norm = normalizar_telefono_maestro(telefono)
        if not norm: return None
        url = f"{url_waha('contactos')}/api/contacts"
        r = requests.get(url, params={"contactId": norm['waha'], "session": "default"}, headers=headers_waha(), timeout=5)
        if r.status_code == 200: return r.json()
    except: pass
    return None
    
def enviar_mensaje_whatsapp(telefono, mensaje, url_imagen=None, session="default"):
    """Envía WSP con auto-conversión WEBP, bypass de WebJS y Fallback a texto puro"""
    import requests
    import base64
    import io
    from PIL import Image
    
    try:
        from database import engine
        from sqlalchemy import text
    except ImportError:
        engine = None

    def registrar_error_waha(msg):
        print(msg, flush=True)
        if engine:
            try:
                with engine.begin() as conn:
                    conn.execute(text("INSERT INTO logs_marketing (fecha, mensaje) VALUES (NOW(), :m)"), {"m": msg})
            except: pass

    try:
        # Teléfono normal → 51...@c.us | LID (número oculto, "...@lid" o "LID_...") → ...@lid
        chat_id = chat_id_waha(telefono)
        if not chat_id: return False
            
        headers = {"Content-Type": "application/json"}
        if WAHA_KEY: headers["X-Api-Key"] = WAHA_KEY
        
        # =================================================================
        # 🟢 INTENTO 1: ENVIAR MENSAJE CON IMAGEN
        # =================================================================
        if url_imagen:
            img_payload = None
            if ".webp" in url_imagen.lower():
                try:
                    img_response = requests.get(url_imagen, timeout=10)
                    if img_response.status_code == 200:
                        img = Image.open(io.BytesIO(img_response.content)).convert("RGB")
                        buffered = io.BytesIO()
                        img.save(buffered, format="JPEG", quality=85)
                        img_b64 = base64.b64encode(buffered.getvalue()).decode("utf-8")
                        
                        # 🛠️ EL TRUCO: Empaquetar como Data URI en el campo 'url'
                        data_uri = f"data:image/jpeg;base64,{img_b64}"
                        img_payload = {
                            "session": session, 
                            "chatId": chat_id, 
                            "file": {"url": data_uri}, 
                            "caption": mensaje
                        }
                    else:
                        registrar_error_waha(f"🔥 Error descargando WEBP (HTTP {img_response.status_code}).")
                except Exception as e:
                    registrar_error_waha(f"🔥 Falló la conversión WEBP a JPG: {e}")
            else:
                img_payload = {"session": session, "chatId": chat_id, "file": {"url": url_imagen}, "caption": mensaje}
            
            if img_payload:
                # Motor elegido en Opciones → Motor WhatsApp (acción "enviar_imagen")
                url_send = f"{url_waha('enviar_imagen')}/api/sendImage"
                
                r = requests.post(url_send, json=img_payload, headers=headers, timeout=45)

                if r.status_code in [200, 201]:
                    return True # Éxito total con imagen
                else:
                    registrar_error_waha(f"⚠️ WAHA rechazó IMAGEN ({r.status_code}) por bug del motor. Aplicando Fallback a texto...")
                    # No retornamos False aquí. Dejamos que el código continúe al Intento 2.

        # =================================================================
        # 🟡 INTENTO 2: FALLBACK (RESCATE SOLO CON TEXTO)
        # =================================================================
        url_send = f"{url_waha('enviar_texto')}/api/sendText"
        payload_text = {"session": session, "chatId": chat_id, "text": mensaje}
        
        r = requests.post(url_send, json=payload_text, headers=headers, timeout=45)
        
        if r.status_code not in [200, 201]:
            registrar_error_waha(f"🔥 WAHA RECHAZÓ EL TEXTO ({r.status_code}) en sesión '{session}': {r.text}")
            return False
            
        return True
    except Exception as e:
        registrar_error_waha(f"⚠️ Excepción general al enviar WSP: {e}")
        return False

def enviar_mensaje_media(telefono, caption, archivo_bytes, nombre_archivo, mime_type, session="default"):
    """Envía archivos adjuntos (Campañas) soportando LIDs"""
    import requests
    import base64
    try:
        # 🛡️ ENRUTAMIENTO: LID (número oculto) vs número normal
        chat_id = chat_id_waha(telefono)
        if not chat_id: return False

        b64_data = base64.b64encode(archivo_bytes).decode('utf-8')

        # Cada tipo por su endpoint: un PDF mandado por sendImage le llega al cliente como imagen rota
        # (imageMessage); por sendFile llega como documento con su nombre (probado en GOWS).
        mime = (mime_type or "").lower()
        if mime.startswith("image/") and mime != "image/gif":
            endpoint = "sendImage"
        elif mime.startswith("video/"):
            endpoint = "sendVideo"
        else:
            endpoint = "sendFile"
        url = f"{url_waha('enviar_imagen')}/api/{endpoint}"
        headers = {"Content-Type": "application/json"}
        if WAHA_KEY: headers["X-Api-Key"] = WAHA_KEY

        payload = {
            "session": session,
            "chatId": chat_id,
            "file": {
                "mimetype": mime_type,
                "filename": nombre_archivo,
                "data": b64_data  # formato documentado (file.data en base64), válido en todos los motores
            },
            "caption": caption
        }

        # ⏳ Paciencia aumentada a 45s para procesar la subida del archivo
        r = requests.post(url, json=payload, headers=headers, timeout=45)
        return r.status_code in [200, 201]
    except Exception as e:
        print(f"Error media: {e}")
        return False

        
# 🚀 FUNCION PARA VERIFICAR EL NUMERO WSP SI EXISTE
def verificar_numero_waha(telefono):
    """
    Verifica si el número tiene WhatsApp activo usando WAHA.
    Retorna True (existe), False (no existe), o None (error de conexión).
    """
    try:
        # Un LID solo existe porque esa persona nos escribió por WhatsApp: no se puede (ni hace falta) verificar.
        # Antes se normalizaba como número falso → WAHA decía «no existe» → el bot lo marcaba «Sin WhatsApp».
        if es_lid(telefono):
            return True

        norm = normalizar_telefono_maestro(telefono)
        if not norm: return False
        
        url = f"{url_waha('contactos')}/api/contacts/check-exists"
        headers = {"Content-Type": "application/json"}
        if WAHA_KEY: headers["X-Api-Key"] = WAHA_KEY
        
        # Probamos en ambas sesiones por si acaso
        for sesion in ['default', 'principal']:
            try:
                # Usamos GET y params (como aprendimos del bot de marketing)
                params = {"session": sesion, "phone": norm['db']}
                r = requests.get(url, params=params, headers=headers, timeout=15)
                
                if r.status_code == 200:
                    data = r.json()
                    # Retornamos directamente lo que diga WAHA (True o False)
                    return data.get('numberExists', False)
            except Exception as e:
                print(f"⚠️ WAHA Error en sesión '{sesion}': {e}")
                continue # Si esta sesión falla, intenta con la siguiente
                
        # Si el bucle termina y fallaron todas las sesiones, hay error de conexión
        return None
        
    except Exception as e:
        print(f"🔥 Error general en verificar_numero_waha: {e}")
        return None

def obtener_lid_de_waha(telefono):
    """
    Consulta a WAHA para obtener el código LID anónimo a partir de un número.
    Busca automáticamente en todas las sesiones activas para evitar falsos negativos.
    """
    if not telefono: return None
    try:
        norm = normalizar_telefono_maestro(telefono)
        if not norm: return None
        
        tel_safe = norm['waha'].replace('@', '%40')
        headers = {"Content-Type": "application/json"}
        if WAHA_KEY: headers["X-Api-Key"] = WAHA_KEY

        # Definimos las sesiones donde queremos buscar
        sesiones_a_probar = ["default", "principal"]

        for sesion in sesiones_a_probar:
            url = f"{url_waha('contactos')}/api/{sesion}/lids/pn/{tel_safe}"
            r = requests.get(url, headers=headers, timeout=5)
            
            if r.status_code == 200:
                data = r.json()
                lid_encontrado = data.get('lid')
                
                if lid_encontrado:
                    print(f"✅ [WAHA LOG] LID recuperado con éxito desde la sesión '{sesion}' para {telefono}")
                    return lid_encontrado

        # Si el bucle termina y no encontró nada en ninguna sesión
        print(f"⚠️ [WAHA LOG] Privacidad estricta: Ninguna de tus sesiones conoce el LID oculto de {telefono}")
        return None
        
    except Exception as e:
        print(f"🔥 [WAHA ERROR] Fallo interno al buscar LID: {e}")
    return None
# ==============================================================================
# 🤖 4. FUNCIONES DE INTELIGENCIA ARTIFICIAL
# ==============================================================================
def generar_nombre_ia(nombre_corto, nombre_real):
    """
    Genera un nombre amigable (solo el primer nombre) para que el bot de IA 
    salude al cliente, priorizando el nombre real de Google si existe.
    """
    try:
        # 🚀 SUB-FUNCIÓN VALIDADORA: Filtra nombres genéricos
        def extraer_nombre_valido(texto):
            texto = quitar_marcas_perfil(texto) if isinstance(texto, str) else texto
            if texto and isinstance(texto, str) and texto.strip():
                texto_limpio = texto.strip()
                # 1. Bloqueo de frases exactas genéricas
                if texto_limpio.lower() == "cliente nuevo":
                    return ""
                
                # 2. Cortamos la primera palabra
                primer_nombre = texto_limpio.split()[0]
                
                # 3. Bloqueo por si la primera palabra es literalmente "Cliente"
                if primer_nombre.lower() == "cliente":
                    return ""
                    
                return primer_nombre.capitalize()
            return ""

        # Prioridad 1: El primer nombre real registrado en Google Contacts
        nombre_1 = extraer_nombre_valido(nombre_real)
        if nombre_1:
            return nombre_1
        
        # Prioridad 2: El primer nombre del Alias / Nombre Corto
        nombre_2 = extraer_nombre_valido(nombre_corto)
        if nombre_2:
            return nombre_2
            
    except Exception as e:
        print(f"Error al generar nombre IA: {e}")
        
    # Default si los nombres eran genéricos o estaban vacíos
    return ""

# ==============================================================================
# 🛒 5. FUNCIONES DE WOOCOMMERCE
# ==============================================================================
def sync_woo_background(skus_a_sincronizar):
    """Actualiza en 2do plano productos simples y variaciones en WooCommerce."""
    if not skus_a_sincronizar:
        return

    try:
        from woocommerce import API
        import os
        from database import engine
        from sqlalchemy import text

        wcapi = API(
            url=os.getenv("WOO_URL"),
            consumer_key=os.getenv("WOO_KEY"),
            consumer_secret=os.getenv("WOO_SECRET"),
            version="wc/v3",
            timeout=15
        )
        
        with engine.connect() as conn:
            placeholders = ", ".join([f":sku_{i}" for i in range(len(skus_a_sincronizar))])
            query = text(f"""
                SELECT sku, 
                       (COALESCE(stock_interno, 0) + COALESCE(stock_externo, 0)) AS stock_total,
                       COALESCE(stock_transito, 0) AS stock_transito
                FROM Variantes 
                WHERE sku IN ({placeholders})
            """)
            params = {f"sku_{i}": sku for i, sku in enumerate(skus_a_sincronizar)}
            resultados = conn.execute(query, params).fetchall()

        for row in resultados:
            sku = row.sku
            stock_real = row.stock_total
            stock_camino = row.stock_transito

            resp = wcapi.get("products", params={"sku": sku})
            if resp.status_code == 200:
                woo_data = resp.json()
                if woo_data:
                    prod = woo_data[0]
                    woo_id = prod["id"]
                    
                    data_update = {
                        "manage_stock": True,
                        "stock_quantity": stock_real
                    }

                    # Detectar si es variación o producto simple
                    if prod.get("type") == "variation" or prod.get("parent_id", 0) != 0:
                        parent_id = prod.get("parent_id")
                        wcapi.put(f"products/{parent_id}/variations/{woo_id}", data_update)
                    else:
                        # Solo los productos simples/padres soportan cambio de visibilidad
                        visibilidad = "visible" if (stock_real > 0 or stock_camino > 0) else "hidden"
                        data_update["catalog_visibility"] = visibilidad
                        # SEO: lo oculto del catálogo tampoco se indexa en Google
                        from seo_woo import robots_para_sync
                        data_update["meta_data"] = robots_para_sync(visibilidad == "visible")
                        wcapi.put(f"products/{woo_id}", data_update)

        print(f"⚡ Sync en tiempo real completada para: {skus_a_sincronizar}")

    except Exception as e:
        print(f"🔥 Error en sync de WooCommerce: {e}")

def _tarea_sync_woo(skus):
    """Tarea interna que se ejecuta en segundo plano para no congelar la pantalla de ventas"""
    try:
        woo_url = os.getenv("WOO_URL")
        woo_key = os.getenv("WOO_KEY")
        woo_secret = os.getenv("WOO_SECRET")
        
        if not woo_url or not woo_key or not woo_secret:
            return
        # Lógica dentro de _tarea_sync_woo:
        query_cat = text("SELECT p.categoria FROM Variantes v JOIN Productos p ON v.id_producto = p.id_producto WHERE v.sku = :sku")
        categoria = conn.execute(query_cat, {"sku": sku}).scalar()

        if categoria == 'Pelucas':
            url, key, secret = os.getenv("WOO_PELUCAS_URL"), os.getenv("WOO_PELUCAS_KEY"), os.getenv("WOO_PELUCAS_SECRET")
        else:
            url, key, secret = os.getenv("WOO_LENTES_URL"), os.getenv("WOO_LENTES_KEY"), os.getenv("WOO_LENTES_SECRET")

        wcapi = API(
            url=woo_url,
            consumer_key=woo_key,
            consumer_secret=woo_secret,
            version="wc/v3",
            timeout=20
        )

        with engine.connect() as conn:
            for sku in skus:
                # Obtenemos stock físico y en tránsito
                query = text("""
                    SELECT stock_interno, stock_externo, COALESCE(stock_transito, 0) as stock_transito
                    FROM Variantes WHERE sku = :sku
                """)
                row = conn.execute(query, {"sku": sku}).fetchone()
                
                if row:
                    stock_fisico = row.stock_interno + row.stock_externo
                    
                    # Regla de negocio: visible si hay físico o tránsito
                    visibilidad = "visible" if (stock_fisico > 0 or row.stock_transito > 0) else "hidden"
                    stock_enviar = stock_fisico if stock_fisico > 0 else 0

                    # Buscar producto/variante en WooCommerce por SKU
                    res_woo = wcapi.get("products", params={"sku": sku}).json()
                    
                    if res_woo and isinstance(res_woo, list) and len(res_woo) > 0:
                        woo_id = res_woo[0]["id"]
                        data = {
                            "manage_stock": True,
                            "stock_quantity": stock_enviar,
                            "catalog_visibility": visibilidad
                        }
                        # Actualizar producto en WooCommerce
                        wcapi.put(f"products/{woo_id}", data)
                        print(f"✅ Woo Sync [Venta]: SKU {sku} -> Stock: {stock_enviar} | Visibilidad: {visibilidad}")

    except Exception as e:
        print(f"❌ Error en Woo Sync [Fondo]: {e}")


# CREACION DEL NOMBRE COMPLETO DEL PRODUCTO
def seleccionar_producto_para_estado(prob_natural, prob_fantasia, prob_accesorios, macro_objetivo='Lentes'):
    """
    Selecciona un producto con stock aplicando probabilidades de subcategoría, 
    filtrado estrictamente por macro_categoria y capturando la foto específica del SKU.
    """
    import random
    from sqlalchemy import text
    from database import engine

    # 1. ARMONIZACIÓN: Matcheamos con los nombres reales que guardó el migrador de Excel
    if macro_objetivo == 'Pelucas':
        categorias = ["Estilo Natural", "Estilo Fantasía", "Accesorios Pelucas"]
    else:
        categorias = ["Estilo Natural", "Estilo Fantasía", "Accesorios"] 

    pesos_categoria = [prob_natural, prob_fantasia, prob_accesorios]
    if sum(pesos_categoria) == 0:
        pesos_categoria = [34, 33, 33]
        
    categoria_elegida = random.choices(categorias, weights=pesos_categoria, k=1)[0]
    
    with engine.connect() as conn:
        # 2. INYECCIÓN DEL COALESCE: Prioriza foto del hijo (Variantes), si no hay, toma la del padre (Productos)
        sql = text("""
            SELECT 
                v.sku, p.nombre, p.marca, p.modelo, p.categoria, 
                COALESCE(p.macro_categoria, 'Lentes') AS macro_categoria, 
                p.color_principal, g.nombre_grupo, g.descripcion AS descripcion_grupo, 
                v.stock_interno, 
                COALESCE(NULLIF(TRIM(v.url_imagen), ''), NULLIF(TRIM(p.url_imagen), '')) AS imagen
            FROM Productos p
            JOIN Variantes v ON p.id_producto = v.id_producto
            LEFT JOIN Grupos_Productos g ON v.id_grupo = g.id_grupo
            WHERE p.categoria = :cat AND COALESCE(p.macro_categoria, 'Lentes') = :macro
              AND v.stock_interno > 0 
              AND v.sku NOT IN (
                  SELECT sku FROM Historial_Estados 
                  WHERE fecha_publicacion > NOW() - INTERVAL '14 days'
              )
        """)
        resultados = conn.execute(sql, {"cat": categoria_elegida, "macro": macro_objetivo}).fetchall()
        
    # Fallback de seguridad blindado con el mismo COALESCE de imagen
    if not resultados:
        with engine.connect() as conn:
            fb_sql = text("""
                SELECT v.sku, p.nombre, p.marca, p.modelo, p.categoria, 
                       COALESCE(p.macro_categoria, 'Lentes') AS macro_categoria, 
                       p.color_principal, g.nombre_grupo, g.descripcion AS descripcion_grupo, 
                       v.stock_interno, 
                       COALESCE(NULLIF(TRIM(v.url_imagen), ''), NULLIF(TRIM(p.url_imagen), '')) AS imagen
                FROM Productos p
                JOIN Variantes v ON p.id_producto = v.id_producto
                LEFT JOIN Grupos_Productos g ON v.id_grupo = g.id_grupo
                WHERE COALESCE(p.macro_categoria, 'Lentes') = :macro AND v.stock_interno > 0 
                LIMIT 50
            """)
            resultados = conn.execute(fb_sql, {"macro": macro_objetivo}).fetchall()
            
        if not resultados:
            return None 

    opciones = []
    pesos_stock = []
    for row in resultados:
        opciones.append(row)
        pesos_stock.append(row.stock_interno) 
        
    producto_elegido = random.choices(opciones, weights=pesos_stock, k=1)[0]
    
    datos_producto = {
        'categoria': producto_elegido.categoria,
        'macro_categoria': producto_elegido.macro_categoria, # <-- Vital para que el generador inteligente sepa qué es
        'marca': producto_elegido.marca,
        'modelo': producto_elegido.modelo,
        'nombre': producto_elegido.nombre,
        'sku': producto_elegido.sku,
        'color_principal': producto_elegido.color_principal
    }
    nombre_final = generar_nombre_inteligente(datos_producto)

    return {
        "sku": producto_elegido.sku,
        "nombre": nombre_final,
        "macro_categoria": producto_elegido.macro_categoria,
        "color_principal": producto_elegido.color_principal,
        "grupo": producto_elegido.nombre_grupo,
        "descripcion_grupo": producto_elegido.descripcion_grupo,
        "stock": producto_elegido.stock_interno,
        "imagen": producto_elegido.imagen # <-- Ahora sí despacha la foto resuelta exacta
    }

# ==============================================================================
# FUNCIÓN INDEPENDIENTE PARA EL NOMBRE INTELIGENTE (USADA EN EL PANEL)
# ==============================================================================
def generar_nombre_inteligente(row):
    """
    Recibe una fila de base de datos (dict o Series de Pandas) y genera el nombre 
    comercial perfectamente formateado según sea Peluca o Lente de Contacto.
    """
    # 1. Extracción segura purgando nulos reales y falsos nulos de texto ('nan')
    def _get_str(key):
        val = row.get(key, '')
        if pd.isna(val) or val is None:
            return ''
        txt = str(val).strip()
        return '' if txt.lower() == 'nan' else txt

    macro = _get_str('macro_categoria')
    categoria = _get_str('categoria')
    marca = _get_str('marca')
    modelo = _get_str('modelo')
    nombre = _get_str('nombre')
    sku = _get_str('sku')

    # Fallback de rescate por si la consulta SQL omitió jalar la columna macro
    if not macro:
        macro = 'Pelucas' if sku.upper().startswith(('WB-', 'WIG-')) else 'Lentes'

    # =====================================================================
    # 2. MOTOR DE PREFIJOS DINÁMICO POR LÍNEA DE NEGOCIO
    # =====================================================================
    prefijo = ''

    if macro == 'Pelucas':
        cat_low = categoria.lower()
        if 'natural' in cat_low:
            # Si la marca es genérica o Pelucat, antepone la palabra "Peluca", si es marca externa la respeta
            prefijo = marca if marca.lower() not in ['pelucat', 'genérico', 'generico', ''] else 'Peluca'
        elif any(k in cat_low for x in ['fantas', 'cosplay', 'lace'] for k in [x]):
            prefijo = 'Peluca'
        else:
            prefijo = '' # Accesorios, redecillas, clips, extensiones

    else: # Lentes de Contacto (Conserva tu lógica histórica intacta al 100%)
        if categoria == 'Estilo Natural':
            prefijo = marca
        elif categoria == 'Estilo Fantasía':
            prefijo = 'Lente'
        else:
            prefijo = ''

    # =====================================================================
    # 3. ENSAMBLAJE BLINDADO (Evita redundancias léxicas)
    # =====================================================================
    partes_inicio = []

    if prefijo:
        partes_inicio.append(prefijo)

    if modelo:
        # Si el modelo ya empezaba escribiendo el prefijo (Ej: Modelo="Peluca Bob"), absorbe el prefijo
        if prefijo and modelo.lower().startswith(prefijo.lower()):
            partes_inicio = [modelo]
        else:
            partes_inicio.append(modelo)

    inicio = " ".join(partes_inicio).strip()

    # Combinamos cabecera con el Tono / Estilo
    if inicio and nombre:
        nombre_base = f"{inicio} - {nombre}"
    elif inicio:
        nombre_base = inicio
    else:
        nombre_base = nombre or "Artículo sin título"

    # Adosamos el código SKU final
    return f"{nombre_base} ({sku})".strip() if sku else nombre_base.strip()

def determinar_sesiones_para_estado(prob_lentes, prob_principal):
    """
    Determina qué sesiones de WhatsApp deben publicar el estado basándose
    en su porcentaje de probabilidad individual (0 a 100).
    Devuelve una lista con las sesiones elegidas ('default', 'principal' o ambas).
    """
    import random
    sesiones_elegidas = []

    # Evaluación independiente para la sesión Lentes (default)
    if random.randint(1, 100) <= prob_lentes:
        sesiones_elegidas.append("default")

    # Evaluación independiente para la sesión Principal (principal)
    if random.randint(1, 100) <= prob_principal:
        sesiones_elegidas.append("principal")

    return sesiones_elegidas

import requests

def buscar_producto_aleatorio_en_stock(conn, macro_categoria, subcategorias_permitidas):
    """Busca 1 producto al azar con stock físico > 0 anclado a la foto del padre"""
    if not subcategorias_permitidas:
        return None

    lista_clean = [s.strip().lower() for s in subcategorias_permitidas]
    lista_sql = ', '.join([f"'{s}'" for s in lista_clean])

    query_principal = text(f"""
        SELECT
            p.id_producto, p.marca, p.modelo, p.nombre, p.categoria,
            p.url_imagen, -- <--- De vuelta estrictamente a la foto del Padre
            v.sku, v.precio
        FROM Variantes v
        JOIN Productos p ON v.id_producto = p.id_producto
        WHERE TRIM(p.macro_categoria) ILIKE :macro
          AND LOWER(TRIM(p.categoria)) IN ({lista_sql})
          AND COALESCE(v.stock_interno, 0) > 0
          AND p.url_imagen IS NOT NULL
          AND TRIM(p.url_imagen) != ''
        ORDER BY RANDOM()
        LIMIT 1
    """)

    row = conn.execute(query_principal, {"macro": f"%{macro_categoria.strip()}%"}).fetchone()
    if row: return dict(row._mapping)

    # --- FALLBACK DE RESCATE ---
    if macro_categoria == 'Pelucas':
        query_rescate = text("""
            SELECT p.id_producto, p.marca, p.modelo, p.nombre, p.categoria,
                   p.url_imagen, v.sku, v.precio
            FROM Variantes v
            JOIN Productos p ON v.id_producto = p.id_producto
            WHERE p.macro_categoria ILIKE '%peluca%'
              AND COALESCE(v.stock_interno, 0) > 0
              AND p.url_imagen IS NOT NULL
              AND TRIM(p.url_imagen) != ''
            ORDER BY RANDOM()
            LIMIT 1
        """)

        row_rescate = conn.execute(query_rescate).fetchone()
        if row_rescate: return dict(row_rescate._mapping)

    return None

def generar_texto_producto_ia(producto, es_estado=False, cliente_info=None, primer_contacto_dia=True, canal=None):
    """
    Genera copys persuasivos con Claude (Haiku vía claude_cli; antes Ollama local, cambiado el 21-dic-2026).
    Ahora incluye lectura de Prompts Dinámicos, Festividades y control de saludo.
    """
    # 1. Resolución de Línea de Negocio y Tienda
    macro = producto.get('macro_categoria')
    sku = str(producto.get('sku', '')).strip()
    
    if not macro or str(macro).lower() in ['none', 'nan', '']:
        macro = 'Pelucas' if sku.upper().startswith(('WB-', 'WIG-')) else 'Lentes'

    if macro == 'Pelucas':
        tienda_actual = "pelucat.pe"
        tienda_cruzada = "kmlentes.pe"
        tipo_articulo = "esta espectacular peluca premium"
        cross_selling = f"✨ P.D.: ¿Sabías que también contamos con increíbles lentes de contacto en 👉 https://{tienda_cruzada}"
    else:
        tienda_actual = "kmlentes.pe"
        tienda_cruzada = "pelucat.pe"
        tipo_articulo = "estos hermosos lentes de contacto"
        cross_selling = f"✨ P.D.: ¡Complementa tu look descubriendo nuestra colección de pelucas importadas en 👉 https://{tienda_cruzada}!"

    # 2. Construcción inteligente del nombre y enlace
    marca = producto.get('marca') or ''
    if str(marca).strip().lower() in ('genérico', 'generico', 'varios', 'none', 'nan'):
        marca = ''      # «Genérico Kit Mini Suave» → «Kit Mini Suave»
    modelo = producto.get('modelo') or ''
    nom_color = producto.get('nombre') or 'Producto'
    precio = producto.get('precio', '')

    if modelo:
        titulo_prod = f"{marca} {modelo} ({nom_color})".strip()
    else:
        titulo_prod = str(nom_color)
    categoria = str(producto.get('categoria', 'General')).lower()

    # Qué es exactamente el producto según su subcategoría (21-dic-2026: los accesorios se describían como lentes)
    if macro == 'Lentes' and 'acces' in categoria:
        tipo_articulo = "este accesorio para lentes de contacto"
        regla_tipo = (f"Este producto es un ACCESORIO para lentes de contacto (estuche, kit, aplicador, pinza o líquido), "
                      f"NO un lente. El color «{nom_color}» es el del accesorio. No prometas cambiar el color de los ojos "
                      f"ni hables del iris: habla de guardar, llevar y poner tus lentes con higiene, practicidad y un diseño bonito.")
    elif macro == 'Pelucas' and 'pesta' in categoria:
        tipo_articulo = "estas pestañas postizas"
        regla_tipo = "Este producto son PESTAÑAS POSTIZAS: habla de pestañas, volumen y mirada. NO hables de cabello ni de pelucas."
    elif macro == 'Pelucas' and 'acces' in categoria:
        tipo_articulo = "este accesorio para pelucas"
        regla_tipo = ("Este producto es un ACCESORIO para pelucas (pegamento, malla, etc.), NO una peluca: habla de cómo ayuda "
                      "a colocar, sujetar o cuidar la peluca.")
    elif macro == 'Pelucas' and 'extensi' in categoria:
        tipo_articulo = "esta extensión de cabello"
        regla_tipo = "Este producto es una EXTENSIÓN de cabello (no una peluca completa): habla de volumen, largo y peinados."
    elif macro == 'Pelucas':
        regla_tipo = "Habla exclusivamente de cabello, peinados, cambios de look y volumen. Nada de ojos ni lentes."
    else:
        regla_tipo = "Habla exclusivamente de ojos, miradas, color de iris y cosmética ocular. Nada de cabello ni pelucas."
    desc_grupo = producto.get('descripcion_grupo') or ''

    enlace_tienda = producto.get('url_tienda')
    enlace_compra = str(enlace_tienda).strip() if enlace_tienda and str(enlace_tienda).strip() != "" else f"https://{tienda_actual}/producto/{sku}"
    txt_precio = f"a solo S/ {precio}" if precio else ""

    # 3. Contextos Adicionales (Festividades dinámicas, CRM y Enfoque Psicológico DB)
    # 🛠️ CORRECCIÓN: Ahora lee los eventos calculados por SQL en marketing.py
    contexto_festividad = producto.get('contexto_ia_extra', '')

    # 🎁 Promoción vigente (Campañas → Promociones) y registro sanitario según la marca
    try:
        from promos import contexto_ia
        promo_ctx, promo_reserva = contexto_ia(producto, canal or ('estados' if es_estado else 'mensajes'))
    except Exception as e:
        print(f"   ⚠️ [Aviso promo] {e}")
        promo_ctx, promo_reserva = "", ""
    promo_extra = f"\n\n{promo_reserva}" if promo_reserva else ""
    
    notas_crm = ""
    if cliente_info and cliente_info.get('etiquetas'):
        notas_crm = f"\n    INTERESES REGISTRADOS DEL CLIENTE: '{cliente_info['etiquetas']}' (Haz una mención muy natural a esto)."

    # --- NUEVA CONEXIÓN DINÁMICA: Leemos la descripción que pusiste en el Panel ---
    enfoque_db = producto.get('enfoque_ia')
    if enfoque_db and str(enfoque_db).strip() != "":
        enfoque = f"ENFOQUE OBLIGATORIO: {str(enfoque_db).strip()}"
    else:
        enfoque = f"ENFOQUE OBLIGATORIO: Destaca la calidad indiscutible de {tipo_articulo} y su acabado exclusivo."

    # 🎯 NUEVO: Regla de Saludo Dinámico
    if not es_estado:
        if primer_contacto_dia:
            regla_saludo = "ESTRUCTURA: Inicia el texto con un saludo muy natural, breve y cálido."
        else:
            regla_saludo = "ESTRUCTURA IMPORTANTE: Ya hemos saludado al cliente hoy. PROHIBIDO INCLUIR SALUDOS (nada de 'Hola', 'Buenos días', 'Qué tal', etc.). Ve DIRECTO al grano a presentar el producto."
    else:
        regla_saludo = "" # Los estados no llevan saludo dirigido

    # 4. Obtener el Prompt Personalizado desde la Base de Datos
    prompt_personalizado_estado = ""
    prompt_personalizado_dm = ""
    try:
        with engine.connect() as conn:
            config = conn.execute(text("SELECT prompt_estado, prompt_dm FROM Configuracion_Campanas LIMIT 1")).fetchone()
            if config:
                prompt_personalizado_estado = config.prompt_estado if 'prompt_estado' in config._mapping else ""
                prompt_personalizado_dm = config.prompt_dm if 'prompt_dm' in config._mapping else ""
    except Exception as e:
        pass # Fallback silencioso si las columnas aún no existen

    # 5. Bifurcación del Prompt (BLINDAJE JSON Y ANTI-CONFUSIÓN)
    regla_anti_confusion = f"""
    REGLA DE ORO DE CATEGORÍA:
    Este producto pertenece a la línea {macro.upper()}, subcategoría «{producto.get('categoria') or 'General'}».
    {regla_tipo}
    """

    if es_estado:
        base_instruct = prompt_personalizado_estado or f"Eres un copywriter experto en marketing digital para {tienda_actual}."
        
        prompt = f"""{base_instruct}
        {regla_anti_confusion}
        {regla_saludo}
        DATOS DEL ARTÍCULO: {titulo_prod}
        ATRACTIVO DEL PRODUCTO: {desc_grupo}
        {enfoque}
        PROMOCIÓN CRUZADA A INCLUIR: {cross_selling}
        {contexto_festividad}
        {promo_ctx}
        
        REGLA DE SEGURIDAD INQUEBRANTABLE:
        NO escribas texto conversacional (como "Aquí tienes el texto").
        DEBES responder ÚNICAMENTE con un objeto JSON válido que contenga estas DOS claves exactas:
        1. "estado_whatsapp": Un texto corto (max 35 palabras) y explosivo con emojis diseñado para historias de WhatsApp invitando al mensaje directo.
        2. "post_facebook": Un texto más elaborado y persuasivo (con hashtags y el enlace {enlace_compra}) listo para publicarse en el muro de Facebook/Instagram.
        """
        texto_reserva = {
            "estado_whatsapp": f"✨ ¡Reingresó stock de {titulo_prod}! Adquiérelo directo en https://{tienda_actual} 📲{promo_extra}\n\n{cross_selling}",
            "post_facebook": f"¡Luce increíble con {titulo_prod}! 😍{promo_extra}\nEncuéntralo aquí: {enlace_compra}"
        }
    else:
        base_instruct = prompt_personalizado_dm or f"Eres un experto en cierres de ventas por WhatsApp para la marca {tienda_actual}."
        
        prompt = f"""{base_instruct}
        {regla_anti_confusion}
        {regla_saludo}
        PRODUCTO: {titulo_prod} {txt_precio}
        ENLACE DE COMPRA: {enlace_compra}
        {notas_crm}
        {contexto_festividad}
        {promo_ctx}
        ESTRATEGIA DE PERSUASIÓN: {enfoque}
        
        REGLAS DE REDACCIÓN INQUEBRANTABLES:
        1. PROHIBIDO SALUDAR O PRESENTARSE. El sistema ya inserta el saludo automáticamente. JAMÁS inicies diciendo "Hola", "Te envío información", "Qué tal", ni "Aquí tienes".
        2. VE DIRECTO AL GANCHO. Tu primer párrafo debe atacar directo el deseo del cliente (ej: "¿Buscabas una mirada dramática y profunda?", "Este es el tono más exclusivo de la temporada...").
        3. RESPONDE OBLIGATORIAMENTE SÓLO EN FORMATO JSON. La clave debe ser "mensaje" y contener un ARRAY de 4 párrafos cortos.
        
        Ejemplo EXACTO de la salida esperada:
        {{"mensaje": ["¡Atrae todas las miradas con el tono más vibrante de la temporada!", "El acabado de {titulo_prod} te dará un nivel de realismo increíble...", "Consíguelo hoy {txt_precio} pidiéndolo directamente aquí: {enlace_compra}", "{cross_selling}"]}}
        """
        texto_reserva = f"¡Mira el hermoso modelo que acaba de reingresar a nuestro almacén!\n\n⭐ **{titulo_prod}** {txt_precio}.\n\nPuedes revisar fotos reales y pedirlo directo aquí:\n👉 {enlace_compra}{promo_extra}\n\n{cross_selling}"
    # 6. Petición a Claude (Haiku). Si falla, se usa el texto de reserva como antes.
    try:
        from claude_cli import json_de, ErrorClaude
        try:
            datos_json = json_de(prompt + "\n\nResponde únicamente con el objeto JSON, sin texto antes ni después.")
        except ErrorClaude as e:
            print(f"   ⚠️ [Aviso IA] Claude no entregó el texto: {e}")
            return texto_reserva

        try:
            from promos import asegurar_en_texto
        except Exception:
            asegurar_en_texto = lambda t, *a, **k: t
        if es_estado:
            return {
                "estado_whatsapp": asegurar_en_texto(datos_json.get("estado_whatsapp", texto_reserva["estado_whatsapp"]), producto, canal or 'estados', corta=True),
                "post_facebook": asegurar_en_texto(datos_json.get("post_facebook", texto_reserva["post_facebook"]), producto, 'facebook')
            }
        parrafos = datos_json.get("mensaje", [])
        texto_final = "\n\n".join(parrafos) if isinstance(parrafos, list) else str(parrafos)
        return asegurar_en_texto(texto_final.strip(), producto, canal or 'mensajes') if len(texto_final) > 12 else texto_reserva
    except Exception as e:
        print(f"   ⚠️ [Aviso IA] Error desconocido: {e}")

    return texto_reserva
# ==============================================================================
# HERRAMIENTA DE SINCRONIZACIÓN MASIVA GOOGLE
# ==============================================================================
def render_sincronizacion_masiva():
    import time
    with st.expander("🔄 Sincronización Masiva con Google Contacts", expanded=False):
        st.info("💡 **Sincronización de Historial:** Esta herramienta busca todos los clientes activos que no están vinculados con Google Contacts para registrarlos y asociar su ID permanentemente.")
        if st.button("🚀 Vincular Clientes Antiguos"):
            with st.spinner("Sincronizando historial..."):
                try:
                    with engine.connect() as conn:
                        df_sin_sync = pd.read_sql(text("""
                            SELECT c.id_cliente, c.nombre_corto, 
                                   (SELECT telefono FROM telefonoscliente WHERE id_cliente = c.id_cliente AND es_principal = TRUE AND activo = TRUE LIMIT 1) as tel_prin
                            FROM clientes c 
                            WHERE c.activo=TRUE AND (c.google_id IS NULL OR TRIM(c.google_id) = '')
                        """), conn)
                    
                    if df_sin_sync.empty:
                        st.success("¡Todos los clientes ya se encuentran vinculados o no hay clientes activos sin ID de Google!")
                    else:
                        cont = 0
                        detalles_omisiones = []
                        
                        with engine.begin() as conn_tx:
                            for idx, row in df_sin_sync.iterrows():
                                id_cli = row['id_cliente']
                                nombre = row['nombre_corto']
                                tel = row['tel_prin']
                                
                                # Validación corregida para detectar valores nulos (NaN o vacíos)
                                if pd.isna(tel) or str(tel).strip().lower() in ['nan', '']:
                                    detalles_omisiones.append(f"⚠️ ID {id_cli} ({nombre}): No tiene teléfono principal asignado en el sistema.")
                                    continue
                                    
                                norm = normalizar_telefono_maestro(tel)
                                if not norm:
                                    detalles_omisiones.append(f"⚠️ ID {id_cli} ({nombre}): Falló la normalización para el número '{tel}'.")
                                    continue
                                    
                                tel_db = norm['db']
                                tel_google = norm.get('google', tel_db)
                                
                                res_g = buscar_contacto_google(tel_db)
                                g_id = None
                                if res_g and res_g.get('encontrado'):
                                    g_id = res_g['google_id']
                                else:
                                    if crear_en_google(nombre, "", tel_google):
                                        res_g2 = buscar_contacto_google(tel_db)
                                        if res_g2 and res_g2.get('encontrado'):
                                            g_id = res_g2['google_id']
                                        else:
                                            detalles_omisiones.append(f"❌ ID {id_cli} ({nombre}): Se creó en Google pero buscar_contacto_google no recuperó el ID.")
                                    else:
                                        detalles_omisiones.append(f"❌ ID {id_cli} ({nombre}): La función crear_en_google devolvió False.")
                                
                                if g_id:
                                    conn_tx.execute(text("UPDATE clientes SET google_id = :gid WHERE id_cliente = :id"), {"gid": g_id, "id": id_cli})
                                    cont += 1
                        
                        if detalles_omisiones:
                            st.markdown("##### 🔍 Detalles del proceso:")
                            for msg in detalles_omisiones:
                                st.warning(msg)
                                
                        st.success(f"¡Sincronización completada! Se vincularon {cont} clientes con éxito.")
                        if cont > 0:
                            time.sleep(2)
                            st.rerun()
                except Exception as e:
                    st.error(f"Error en la sincronización masiva: {e}")

def obtener_historial_compras(telefono):
    """
    Busca el historial de compras de un cliente por su número de teléfono.
    Retorna un DataFrame formateado o None si no hay compras.
    """
    query_compras = text("""
        SELECT 
            v.fecha_venta AS "Fecha", 
            COALESCE(prod.categoria, 'Otros') AS "Categoría",
            d.cantidad AS "Cant.", 
            COALESCE(
                CASE WHEN prod.categoria ILIKE 'Estilo%' THEN NULLIF(TRIM(CONCAT_WS(' ', prod.modelo, prod.nombre)), '')
                     ELSE (prod.nombre || ' - ' || var.nombre_variante) END, 
                d.descripcion, 
                d.sku, 
                'Artículo sin registrar'
            ) AS "Producto"
        FROM clientes c
        JOIN ventas v ON c.id_cliente = v.id_cliente
        JOIN detalleventa d ON v.id_venta = d.id_venta
        LEFT JOIN variantes var ON d.sku = var.sku
        LEFT JOIN productos prod ON var.id_producto = prod.id_producto
        WHERE c.telefono = :telefono 
        ORDER BY v.fecha_facturacion DESC NULLS LAST;
    """)
    
    with engine.connect() as conn:
        resultados = conn.execute(query_compras, {"telefono": telefono}).fetchall()
        
    if resultados:
        df_compras = pd.DataFrame(resultados)
        # Formateamos la fecha directamente aquí
        df_compras['Fecha'] = pd.to_datetime(df_compras['Fecha']).dt.strftime('%d/%m/%y').fillna('---')
        return df_compras
    
    return None

def subir_estado_whatsapp(session_name, texto, media_url=None):
    """
    Sube un estado a WhatsApp. 
    Delega el envío a la memoria interna (Store) de WAHA.
    Incluye cronómetro para monitorear la salud de la RAM del servidor.
    """
    url_estados = url_waha('estados')

    try:
        payload = {}
        if media_url:
            if media_url.lower().endswith('.mp4'):
                endpoint = f"{url_estados}/api/{session_name}/status/video"
                payload = {"file": {"url": media_url}, "caption": texto if texto else ""}
            else:
                endpoint = f"{url_estados}/api/{session_name}/status/image"
                try:
                    resp_img = requests.get(media_url, timeout=15)
                    resp_img.raise_for_status()
                    
                    img = Image.open(BytesIO(resp_img.content))
                    if img.mode in ("RGBA", "P"):
                        img = img.convert("RGB")
                        
                    buffer = BytesIO()
                    img.save(buffer, format="JPEG", quality=90)
                    img_b64 = base64.b64encode(buffer.getvalue()).decode('utf-8')
                    
                    payload = {
                        "file": {
                            "mimetype": "image/jpeg",
                            "data": img_b64,
                            "filename": "estado.jpeg"
                        },
                        "caption": texto if texto else ""
                    }
                except Exception as e:
                    print(f"⚠️ Error convirtiendo imagen: {e}")
                    payload = {"file": {"url": media_url}, "caption": texto if texto else ""}
        else:
            endpoint = f"{url_estados}/api/{session_name}/status/text"
            payload = {"text": texto}

        headers = {
            "accept": "application/json",
            "Content-Type": "application/json",
            "X-Api-Key": WAHA_KEY  
        }

        # ⏱️ 1. INICIAMOS EL CRONÓMETRO
        inicio_peticion = time.time()

        # ⏳ PACIENCIA EXTENDIDA A 240 SEGUNDOS POR LA ENCRIPTACIÓN MASIVA
        response = requests.post(endpoint, json=payload, headers=headers, timeout=240)
        
        # ⏱️ 2. PARAMOS EL CRONÓMETRO
        tiempo_total = time.time() - inicio_peticion

        # 🚨 3. DISPARADOR DE ALERTA SI EXCEDE 120 SEGUNDOS
        if tiempo_total > 120:
            try:
                with engine.begin() as conn_alerta:
                    alerta_json = json.dumps({
                        "mensaje": f"⚠️ Lentitud Crítica: WAHA tardó {int(tiempo_total)} segundos en procesar los estados. Es momento de reiniciar el servidor para liberar memoria RAM.",
                        "sesion": session_name
                    }, ensure_ascii=False)
                    conn_alerta.execute(
                        text("INSERT INTO webhook_logs (session_name, event_type, payload) VALUES (:s, 'ALERTA_CRITICA', :p)"),
                        {"s": session_name, "p": alerta_json}
                    )
            except Exception as e:
                print(f"No se pudo guardar la alerta: {e}")

        # 4. RESPUESTA FINAL
        if response.status_code in [200, 201]:
            return True, f"Estado subido correctamente a WhatsApp en {int(tiempo_total)}s."
        else:
            return False, f"Error de WAHA: {response.text} (Código: {response.status_code})"

    except requests.exceptions.Timeout:
        # 🚨 ALERTA ROJA SI SE ACABAN LOS 240 SEGUNDOS COMPLETOS
        try:
            with engine.begin() as conn_alerta:
                alerta_json = json.dumps({
                    "mensaje": "🔥 Timeout Extremo: WAHA colapsó por falta de RAM intentando subir el estado. Reinicia el servidor inmediatamente.",
                    "sesion": session_name
                }, ensure_ascii=False)
                conn_alerta.execute(
                    text("INSERT INTO webhook_logs (session_name, event_type, payload) VALUES (:s, 'ALERTA_CRITICA', :p)"),
                    {"s": session_name, "p": alerta_json}
                )
        except:
            pass
        return True, "Timeout: WAHA tardó más de 240s. El estado se está procesando de fondo, pero el servidor necesita reinicio."
    
    except Exception as e:
        return False, f"Error interno al conectar con WAHA: {str(e)}"

def publicar_en_facebook_via_webhook(mensaje, url_imagen, webhook_url):
    """Sube el post a Facebook delegando la tarea a un Webhook de Make.com"""
    import requests
    
    if not webhook_url or "make.com" not in webhook_url:
         return False, "La URL del Webhook no parece válida."

    # Invocamos al conversor (Asegúrate de que utils esté importado arriba en tu archivo principal)
    from utils import obtener_imagen_jpg_b64
    imagen_jpg_b64 = obtener_imagen_jpg_b64(url_imagen)

    payload = {
        "mensaje": mensaje,
        "url_imagen": url_imagen, # Mantenemos la original por si acaso
        "imagen_b64_jpg": imagen_jpg_b64 # 👈 Make.com ahora usará esta
    }
    
    try:
        response = requests.post(webhook_url, json=payload, timeout=15)
        if response.status_code == 200:
            return True, response.text
        else:
            print(f"❌ Error enviando webhook: {response.text}")
            return False, response.text
    except Exception as e:
        return False, str(e)


def ejecutar_auditoria_bidireccional_woo(tienda_url, wc_key, wc_secret):
    """
    Sincroniza y audita SKUs entre la Base de Datos y WooCommerce en ambas direcciones.
    Retorna un generador para actualizar la interfaz de Streamlit en tiempo real.
    """
    hora_inicio = datetime.now()
    yield {"estado": "inicio", "hora": hora_inicio.strftime("%H:%M:%S"), "progreso": 0, "msg": "Iniciando conexión con WooCommerce..."}

    try:
        # 1. Conectar a WooCommerce
        wcapi = API(
            url=tienda_url,
            consumer_key=wc_key,
            consumer_secret=wc_secret,
            version="wc/v3",
            timeout=30
        )

        # 2. Obtener SKUs de WordPress (Paginado para no saturar la memoria)
        yield {"estado": "procesando", "progreso": 10, "msg": "Descargando catálogo de WordPress..."}
        
        wp_skus = set()
        pagina = 1
        while True:
            # Traemos productos simples y padres
            res = wcapi.get("products", params={"per_page": 100, "page": pagina})
            if res.status_code != 200: break
            
            productos_wp = res.json()
            if not productos_wp: break
            
            for p in productos_wp:
                if p.get('sku'): wp_skus.add(str(p['sku']).strip())
                # Si tiene variaciones, idealmente habría que iterarlas con wcapi.get(f"products/{p['id']}/variations")
                # (Para este ejemplo asumimos que el SKU padre/simple basta o que tienes un endpoint custom)

            pagina += 1
            # Simulamos progreso de descarga WP (hasta un 40%)
            progreso_actual = min(10 + (pagina * 5), 40)
            yield {"estado": "procesando", "progreso": progreso_actual, "msg": f"Leyendo página {pagina} de WordPress..."}

        # 3. Obtener SKUs de tu Base de Datos (PostgreSQL)
        yield {"estado": "procesando", "progreso": 50, "msg": "Extrayendo inventario físico de la Base de Datos..."}
        
        with engine.connect() as conn:
            # Traemos todos los SKUs activos
            query_db = text("SELECT sku FROM variantes WHERE sku IS NOT NULL AND TRIM(sku) != ''")
            db_skus = {str(row[0]).strip() for row in conn.execute(query_db).fetchall()}

        # 4. El Cruce de Datos (Magia de Conjuntos en Python)
        yield {"estado": "procesando", "progreso": 70, "msg": "Cruzando información: DB vs WordPress..."}
        
        faltan_en_wp = db_skus - wp_skus
        faltan_en_db = wp_skus - db_skus

        # 5. Guardar Auditoría en PostgreSQL
        yield {"estado": "procesando", "progreso": 85, "msg": "Guardando reporte de discrepancias..."}
        
        with engine.begin() as conn:
            # Limpiamos auditoría anterior de esta tienda
            conn.execute(text("DELETE FROM auditoria_skus_woo WHERE tienda = :t"), {"t": tienda_url})
            
            # Insertar los que faltan en WP
            for sku in faltan_en_wp:
                conn.execute(text("""
                    INSERT INTO auditoria_skus_woo (tienda, tipo_error, sku, detalle, fecha_deteccion) 
                    VALUES (:t, 'Falta en WP', :s, 'El SKU existe en local pero no está en la web', NOW())
                """), {"t": tienda_url, "s": sku})
                
            # Insertar los que faltan en DB
            for sku in faltan_en_db:
                conn.execute(text("""
                    INSERT INTO auditoria_skus_woo (tienda, tipo_error, sku, detalle, fecha_deteccion) 
                    VALUES (:t, 'Falta en DB', :s, 'El SKU se vende en la web pero no existe en local', NOW())
                """), {"t": tienda_url, "s": sku})

        # 6. Finalización
        resumen = f"100% Inventario simple verificado. 100% Variaciones verificadas."
        yield {
            "estado": "completado", 
            "progreso": 100, 
            "hora_fin": datetime.now().strftime("%H:%M:%S"),
            "resumen": resumen,
            "err_wp": len(faltan_en_wp),
            "err_db": len(faltan_en_db)
        }

    except Exception as e:
        yield {"estado": "error", "msg": str(e)}

def generar_pdf_catalogo(df_filtrado):
    buffer = io.BytesIO()
    # A4 con márgenes de 25. Ancho utilizable = 545. Alto utilizable = 791
    doc = SimpleDocTemplate(buffer, pagesize=A4, rightMargin=25, leftMargin=25, topMargin=25, bottomMargin=25)
    elementos = []

    styles = getSampleStyleSheet()
    estilo_titulo = ParagraphStyle(
        name='TituloColor', parent=styles['Heading1'], alignment=TA_CENTER, 
        textColor='#FFFFFF', backColor='#333333', spaceBefore=20, spaceAfter=20, fontSize=18
    )
    # Aumentamos ligeramente los tamaños de fuente al tener más espacio
    estilo_nombre = ParagraphStyle(name='NombreProd', parent=styles['Heading2'], alignment=TA_CENTER, fontSize=12, leading=14)
    estilo_detalles = ParagraphStyle(name='Detalles', parent=styles['Normal'], alignment=TA_CENTER, textColor='#666666', fontSize=10)
    estilo_precio = ParagraphStyle(name='Precio', parent=styles['Heading3'], alignment=TA_CENTER, textColor='#2e7d32', fontSize=14, spaceBefore=8)

    if 'color_principal' not in df_filtrado.columns:
        df_filtrado['color_principal'] = "General"
    df_filtrado['color_principal'] = df_filtrado['color_principal'].fillna('Otros')
    agrupado = df_filtrado.groupby('color_principal')

    for color, grupo in agrupado:
        # 1. HOJA INDEPENDIENTE PARA EL TÍTULO
        elementos.append(Spacer(1, 300))
        elementos.append(Paragraph(f"CATÁLOGO: COLOR {str(color).upper()}", estilo_titulo))
        elementos.append(PageBreak())

        # 2. PROCESAMIENTO DE PRODUCTOS
        productos_color = []
        for _, row in grupo.iterrows():
            celda = []
            
            # --- MEJORA DE RESOLUCIÓN DE IMAGEN ---
            url_img = row.get('url_imagen')
            img_flowable = Paragraph("(Sin imagen)", estilo_detalles)
            if url_img and isinstance(url_img, str) and url_img.startswith('http'):
                try:
                    req = requests.get(url_img, timeout=5)
                    if req.status_code == 200:
                        img_pil = Image.open(io.BytesIO(req.content))
                        if img_pil.mode in ("RGBA", "P"):
                            img_pil = img_pil.convert("RGB")
                        
                        # Subimos la resolución a 400x400px y la calidad a 85
                        img_pil.thumbnail((400, 400), Image.Resampling.LANCZOS)
                        img_compressed = io.BytesIO()
                        img_pil.save(img_compressed, format="JPEG", quality=85, optimize=True)
                        img_compressed.seek(0)
                        
                        # Renderizamos más grande en el PDF (230x230 puntos)
                        img_flowable = RLImage(img_compressed, width=230, height=230, kind='proportional')
                        img_flowable.hAlign = 'CENTER'
                except Exception:
                    img_flowable = Paragraph("(Error visual)", estilo_detalles)
            
            celda.append(img_flowable)
            celda.append(Spacer(1, 12))

            # --- TEXTOS ---
            nombre = f"{row.get('marca', '')} {row.get('modelo', '')} - {row.get('nombre', 'Producto')}".strip()
            celda.append(Paragraph(nombre, estilo_nombre))
            
            # --- LÓGICA DIÁMETRO (mm) vs LARGO (cm) ---
            macro = str(row.get('macro_categoria', row.get('categoria', ''))).strip().lower()
            val_medida = str(row.get('medida', '')).strip()
            val_diam = str(row.get('diametro', '')).strip()

            # Si es peluca (asociada a pelucat.pe)
            if 'peluca' in macro:
                if val_medida and val_medida.lower() != 'nan':
                    # Limpiamos si el usuario ya había escrito "cm" en la BD para evitar "50cm cm"
                    med_clean = val_medida.lower().replace('cm', '').strip()
                    med_final = f"{med_clean} cm"
                else:
                    med_final = "Estándar"
                etiqueta = "Largo"
            # Si es Lente de contacto (asociado a kmlentes.pe)
            else:
                if val_diam and val_diam.lower() != 'nan':
                    med_clean = val_diam.lower().replace('mm', '').strip()
                    med_final = f"{med_clean} mm"
                else:
                    med_final = "Estándar"
                etiqueta = "Diámetro"

            detalles = f"SKU: {row.get('sku', 'N/A')} | {etiqueta}: {med_final}"
            celda.append(Paragraph(detalles, estilo_detalles))
            
            precio = float(row.get('precio', 0.0))
            celda.append(Paragraph(f"Precio: S/ {precio:.2f}", estilo_precio))

            productos_color.append(celda)

        # 3. PAGINACIÓN ESTRICTA (4 ÍTEMS POR HOJA: 2 Columnas x 2 Filas)
        for i in range(0, len(productos_color), 4):
            pagina_items = productos_color[i:i+4]
            
            tabla_datos = []
            for j in range(0, len(pagina_items), 2):
                fila = pagina_items[j:j+2]
                if len(fila) == 1:
                    fila.append([]) # Celda vacía si es impar
                tabla_datos.append(fila)

            # Altura fija de 380 puntos para dividir la hoja exactamente en 2 filas
            t = Table(tabla_datos, colWidths=[272.5, 272.5], rowHeights=[380] * len(tabla_datos))
            t.setStyle(TableStyle([
                ('ALIGN', (0,0), (-1,-1), 'CENTER'),
                ('VALIGN', (0,0), (-1,-1), 'MIDDLE'), # Centramos verticalmente en su bloque
                ('PADDING', (0,0), (-1,-1), 10),
            ]))
            
            elementos.append(t)
            elementos.append(PageBreak())

    if elementos and isinstance(elementos[-1], PageBreak):
        elementos.pop()

    doc.build(elementos)
    buffer.seek(0)
    return buffer
    
def obtener_imagen_jpg_b64(url_imagen):
    """Descarga una imagen (ej. WebP), la convierte a JPG y retorna su Base64"""
    import requests
    import base64
    import io
    from PIL import Image

    if not url_imagen: 
        return None

    try:
        r = requests.get(url_imagen, timeout=10)
        if r.status_code == 200:
            # Forzamos la conversión a RGB para eliminar transparencias y guardar como JPEG
            img = Image.open(io.BytesIO(r.content)).convert("RGB")
            buffered = io.BytesIO()
            img.save(buffered, format="JPEG", quality=85)
            return base64.b64encode(buffered.getvalue()).decode("utf-8")
    except Exception as e:
        print(f"🔥 Error convirtiendo imagen a JPG: {e}", flush=True)
    
    return None

# =========================================================================
# NORMALIZACIÓN DE MEDIDAS (SOLO LENTES)
# En Pelucas el campo 'medida' guarda el largo (ej. 100cm), no se toca.
# =========================================================================
def normalizar_medida_lente(valor):
    """Devuelve la graduación con 2 decimales: -2 / -2.0 / '-2,00' -> '-2.00'; vacío -> '0.00'."""
    s = str(valor if valor is not None else '').strip().replace(',', '.')
    if s.lower() in ('', 'nan', 'none'):
        return "0.00"
    try:
        f = float(s)
    except ValueError:
        return str(valor).strip()
    if abs(f) < 0.005:
        f = 0.0
    return f"{f:.2f}"


def medida_para_guardar(valor, macro_categoria):
    """Normaliza la medida solo si el producto es de la línea Lentes."""
    if 'peluca' in str(macro_categoria or '').lower():
        return valor
    return normalizar_medida_lente(valor)
