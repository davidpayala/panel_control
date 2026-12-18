"""🛵 E-service (courier motorizado): entregas, fotos, cuadre diario y saldo — pedido del usuario el 16-dic-2026.

Lee el grupo de WhatsApp «K&M Ventas Virtuales Sac - E-service» (tabla mensajes_grupo):
  1. Ficha de entrega del motorizado («K&M Ventas Virtuales Sac\\tmonto\\tcliente\\tteléfono\\tdistrito…») + palabras
     de cobro («pago a usted», «efectivo», «se dejó», «50efec»…) + fotos → tabla eservice_entregas, unida a la venta
     por el teléfono del cliente. Claude Haiku clasifica las fotos (rótulo / entrega / pago): la de «entrega» sirve
     para el recap del próximo año.
  2. Cuadre diario (imagen con tabla Precio/Cobrar/Medio.P/Estado/Cliente/Número + Resultado) → Haiku lo lee
     → eservice_cuadres. Cada entrega se verifica contra su fila del cuadre.
  3. Comprobantes de pago (abono de ellos con su Yape, pago nuestro con captura) → eservice_pagos.
     Saldo = Σ resultados − Σ abonos de ellos + Σ pagos nuestros  (positivo = E-service nos debe).

Acciones (solo entregas desde ajustes eservice.desde_acciones): si el cuadre confirma «Entregado» y el cobro
cuadra → venta.pendiente_pago = 0, cliente a «Sin empezar» y agradecimiento (el mismo de postventa).
Salida diaria (eservice_salida.py): lo informado en el grupo pasa a «En camino» a las 11:30.
Avisos al grupo «Revisión Eservice»: resumen de cada cuadre, diferencias, cada abono de E-service / pago nuestro con el saldo
que queda (desde 18-dic), «debes pagar» y «te deben» (> 2 días).

Uso:
  eservice.py                 cron: procesa lo nuevo, acciones y avisos
  eservice.py --historico     procesa todo el año sin acciones ni avisos (prueba)
  eservice.py --saldo         muestra el saldo y la cuenta por día
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

import requests
from sqlalchemy import text

from database import engine

NOMBRE_GRUPO = 'K&M Ventas Virtuales Sac  - E-service'
NOMBRE_REVISION = 'Revisión Eservice'
SESION_GRUPOS = 'principal'
CLAUDE = os.path.expanduser('~/.local/bin/claude')
MODELO = 'haiku'
NOS = ('986203398',)                      # números «nuestros» además de los mensajes «Yo»
CONFIG_DEFECTO = {'desde': '2026-01-01', 'desde_acciones': '2026-12-16', 'dias_alarma': 2, 'acciones': True}
ORIGEN_BOT = 'ESERVICE'
ES_NUESTRO_PROV = re.compile(r'k\s*&?\s*y?\s*m\b|km\s*ventas|k&m|ventas\s*virtual|entas virtual', re.I)
SILENCIOSO = [False]                      # --historico: no se avisa nada al grupo
MINIATURA = 8000                          # bytes: por debajo es una miniatura (~100 px), ilegible


def log(*a):
    print(dt.datetime.now().strftime('%d-%m %H:%M:%S'), *a, flush=True)


def config():
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave='eservice'")).scalar()
    cfg = dict(CONFIG_DEFECTO)
    if v:
        try:
            cfg.update(json.loads(v))
        except ValueError:
            pass
    return cfg


def asegurar_tablas():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS eservice_lecturas (
            hash TEXT PRIMARY KEY, tipo TEXT, datos JSONB, leido_en TIMESTAMP DEFAULT NOW())"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS eservice_entregas (
            telefono TEXT NOT NULL, dia DATE NOT NULL, id_mensaje INTEGER, fecha TIMESTAMP,
            cliente TEXT, distrito TEXT, monto_ficha NUMERIC, textos TEXT, medio_chat TEXT, monto_moto_chat NUMERIC,
            problema_chat BOOLEAN DEFAULT FALSE, fotos INTEGER[], foto_entrega INTEGER, foto_pago INTEGER,
            fotos_leidas BOOLEAN DEFAULT FALSE, id_cliente INTEGER, id_venta INTEGER, pendiente_venta NUMERIC,
            cuadre_id INTEGER, cuadre_medio TEXT, cuadre_estado TEXT, cuadre_cobrar NUMERIC, cuadre_precio NUMERIC,
            verificacion TEXT, detalle TEXT, accion TEXT, accion_en TIMESTAMP, actualizado TIMESTAMP DEFAULT NOW(),
            PRIMARY KEY (telefono, dia))"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS eservice_cuadres (
            id_mensaje INTEGER PRIMARY KEY, fecha_msg TIMESTAMP, fecha_cuadre DATE, filas JSONB, resultado NUMERIC,
            vigente BOOLEAN DEFAULT TRUE, avisado TIMESTAMP)"""))
        c.execute(text("ALTER TABLE eservice_cuadres ADD COLUMN IF NOT EXISTS origen TEXT DEFAULT 'imagen'"))
        c.execute(text("""CREATE TABLE IF NOT EXISTS eservice_pagos (
            id_mensaje INTEGER PRIMARY KEY, fecha_msg TIMESTAMP, sentido TEXT, monto NUMERIC, app TEXT,
            nro_operacion TEXT, destinatario TEXT, fecha_pago TEXT, duplicado_de INTEGER, datos JSONB)"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS eservice_alertas (
            clave TEXT PRIMARY KEY, texto TEXT, creado TIMESTAMP DEFAULT NOW(), ultimo_envio TIMESTAMP, veces INTEGER DEFAULT 0)"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS eservice_mensajes_vistos (
            id_mensaje INTEGER PRIMARY KEY, clase TEXT)"""))


def grupo_id(conn, nombre):
    return conn.execute(text("SELECT grupo_id FROM grupos_wsp WHERE nombre = :n ORDER BY session_name DESC LIMIT 1"),
                        {'n': nombre}).scalar()


# ------------------------------------------------------------------ Claude Haiku
PROMPT_CUADRE = """Lee la imagen {rutas}. Es (o no) la tabla de «cuadre» diario de un courier, con columnas
Proveedor, Fecha, Precio, Cobrar, Medio.P, Estado, Nombre.Devo/Cliente.F, Número, Distrito y abajo «Resultado».
Responde SOLO un JSON, sin texto extra:
{{"es_cuadre": true/false, "filas": [{{"proveedor": "texto de la columna Proveedor", "fecha": "DD/MM/AAAA", "precio": número, "cobrar": número, "medio": "texto tal cual",
"estado": "texto tal cual", "cliente": "texto", "numero": "solo dígitos", "distrito": "texto"}}], "resultado": número}}
Copia los valores exactos de cada fila; el resultado puede ser negativo (con signo -)."""

PROMPT_PAGO = """Mira la imagen {rutas}. Dime si es un comprobante de pago o transferencia (Yape, Plin, BCP, Interbank, etc.).
Responde SOLO un JSON, sin texto extra:
{{"tipo": "comprobante" | "cuadre" | "otro", "app": "Yape/Plin/BCP/Interbank/otro", "monto": número o null,
"fecha": "AAAA-MM-DD" o null, "hora": "HH:MM" o null, "nro_operacion": "texto" o null,
"destinatario": "nombre y/o número de quien RECIBE el dinero", "origen": "quien envía, si aparece, o null"}}
En Yape «¡Yapeaste! S/ 80 David Per*» el destinatario es «David Per*»."""

PROMPT_FOTOS = """Estas son fotos que un motorizado envió al entregar un pedido de una tienda: {rutas}
(en ese orden: la primera es la 0). Clasifica cada una:
- "rotulo": hoja o etiqueta con el nombre/teléfono del cliente
- "entrega": el paquete en manos del cliente, en la puerta o recibido por alguien
- "pago": billetes, monedas o captura de Yape/Plin/transferencia
- "otro"
Responde SOLO un JSON: {{"fotos": [{{"i": 0, "tipo": "...", "monto": número o null}}]}}"""


def haiku(prompt, imagenes, timeout=240):
    """imagenes: lista de bytes. Devuelve el dict del JSON de la respuesta."""
    with tempfile.TemporaryDirectory(prefix='eserv_') as tmp:
        rutas = []
        for i, b in enumerate(imagenes):
            r = os.path.join(tmp, f'img{i}.jpg')
            with open(r, 'wb') as f:
                f.write(b)
            rutas.append(r)
        p = subprocess.run([CLAUDE, '-p', prompt.format(rutas=', '.join(rutas)), '--model', MODELO,
                            '--output-format', 'json', '--tools', 'Read', '--allowedTools', 'Read'],
                           capture_output=True, text=True, timeout=timeout, cwd=tmp)
    if p.returncode != 0:
        raise RuntimeError(f'claude terminó con código {p.returncode}: {(p.stderr or p.stdout)[-300:]}')
    salida = json.loads(p.stdout)
    if salida.get('is_error'):
        raise RuntimeError(f"claude devolvió error: {str(salida.get('result'))[:300]}")
    m = re.search(r'\{.*\}', salida.get('result', ''), re.S)
    if not m:
        raise RuntimeError(f"respuesta sin JSON: {salida.get('result', '')[:200]}")
    return json.loads(m.group(0), strict=False)


def leer_con_cache(tipo, prompt, imagenes):
    h = hashlib.sha1(tipo.encode() + b''.join(hashlib.sha1(b).digest() for b in imagenes)).hexdigest()
    with engine.connect() as c:
        v = c.execute(text("SELECT datos FROM eservice_lecturas WHERE hash=:h"), {'h': h}).scalar()
    if v is not None:
        return v
    datos = haiku(prompt, imagenes)
    with engine.begin() as c:
        c.execute(text("INSERT INTO eservice_lecturas (hash, tipo, datos) VALUES (:h, :t, :d) ON CONFLICT DO NOTHING"),
                  {'h': h, 't': tipo, 'd': json.dumps(datos, ensure_ascii=False)})
    return datos


def archivo(id_mensaje):
    with engine.connect() as c:
        b = c.execute(text("SELECT archivo_data FROM mensajes_grupo WHERE id_mensaje=:i"), {'i': id_mensaje}).scalar()
    return bytes(b) if b is not None else None


# ------------------------------------------------------------------ lectura de mensajes
def num(x):
    try:
        return float(str(x).replace('S/', '').replace(',', '.').strip())
    except (TypeError, ValueError):
        return None


def tel9(x):
    d = re.sub(r'\D', '', str(x or ''))
    return d[-9:] if len(d) >= 9 else None


def es_ficha(contenido):
    return bool(contenido) and contenido.lstrip().startswith('K&M Ventas Virtuales') and '\t' in contenido


def parse_ficha(contenido):
    # «K&M… \t 80.00 \t cliente \t tel \t distrito \t dirección …»; a veces falta el monto o hay columnas vacías:
    # se ubica el teléfono por su forma y lo demás alrededor de él.
    p = [x.strip().strip('"').strip() for x in contenido.split('\t')]
    p = [x for x in p if x]
    def tel_campo(x):            # «929187401 // 950308493» o «990 159 853 / 965 246 733»: vale el primero
        m = re.fullmatch(r'(\+?[\d\s-]{9,16}?)\s*(?:/+.*)?', x)
        return tel9(m.group(1)) if m else None
    i_tel = next((i for i, x in enumerate(p[1:], 1) if tel_campo(x)), None)
    if i_tel is None:
        return {'monto': None, 'cliente': '', 'telefono': None, 'distrito': ''}
    antes = p[1:i_tel]
    monto = next((num(x) for x in antes if num(x) is not None), None)
    cliente = next((x for x in reversed(antes) if num(x) is None), '')
    return {'monto': monto, 'cliente': cliente.lstrip(':').strip(), 'telefono': tel_campo(p[i_tel]),
            'distrito': p[i_tel + 1] if len(p) > i_tel + 1 else ''}


def medio_de_textos(textos):
    t = ' '.join(textos).lower()
    m = re.search(r'(\d+(?:[.,]\d+)?)\s*(?:soles\s*)?efe', t)
    problema = bool(re.search(r'no contesta|no \w*pond|no sale|apagado|reprogram|no recib|ya no contesta|no se encuentra', t))
    if m:
        return 'mixto', num(m.group(1)), problema
    if re.search(r'pago\s*(a\s*)?(usted|ustedes|tienda)|pag[oó] a la tienda', t):
        return 'tienda', None, problema
    if re.search(r'pago a nosotros|efectivo|\befe\b|\befec|\bcash', t):
        return 'moto', None, problema
    if re.search(r'se dej|solo dejar|s\.? ?dejar', t):
        return 'dejar', None, problema
    return None, None, problema


def medio_cuadre(txt):
    t = (txt or '').lower().replace(' ', '')
    if 'dejar' in t:
        return 'dejar'
    if 'prove' in t or 'tienda' in t:
        return 'tienda'
    if 'moto' in t or 'efec' in t or 'yape' in t or 'plin' in t:
        return 'moto'            # «Yape» en el cuadre = el cliente le yapeó al motorizado
    return t or None


def mensajes(conn, gid, desde):
    return conn.execute(text("""
        SELECT id_mensaje, fecha, tipo, participante_tel, participante_nombre, contenido, (archivo_data IS NOT NULL) AS tiene_archivo
        FROM mensajes_grupo WHERE grupo_id = :g AND fecha >= :d ORDER BY fecha, id_mensaje"""),
        {'g': gid, 'd': desde}).fetchall()


# jun–ago 2026: en mensajes_grupo casi todo quedó como «Yo» (SALIENTE), también lo que mandó E-service.
# En ese tramo no se confía en el remitente: fichas y cuadres se reconocen por su contenido.
MAL_ATRIBUIDO = (dt.date(2026, 6, 1), dt.date(2026, 9, 1))


def es_nuestro(m):
    if tel9(m.participante_tel) in NOS:
        return True
    return m.tipo == 'SALIENTE' and not (MAL_ATRIBUIDO[0] <= m.fecha.date() < MAL_ATRIBUIDO[1])


def sincronizar_entregas(msgs):
    """Fichas + palabras de cobro + fotos de los 20 min siguientes (hasta la próxima ficha o mensaje nuestro)."""
    entregas = {}
    for i, m in enumerate(msgs):
        if es_nuestro(m) or not es_ficha(m.contenido):
            continue
        f = parse_ficha(m.contenido)
        if not f['telefono']:
            continue
        textos, fotos = [], [m.id_mensaje] if m.tiene_archivo else []
        # fotos del mismo minuto guardadas antes que la ficha (llegan en el mismo segundo y el orden varía)
        for n in reversed(msgs[:i]):
            if (m.fecha - n.fecha).total_seconds() > 60 or es_ficha(n.contenido) or es_nuestro(n):
                break
            if n.tiene_archivo and 'cuadre del d' not in (n.contenido or '').lower():
                fotos.append(n.id_mensaje)
                if n.contenido and not n.contenido.startswith('📷'):
                    textos.append(n.contenido)
        for n in msgs[i + 1:]:
            if (n.fecha - m.fecha).total_seconds() > 1200 or es_ficha(n.contenido) or es_nuestro(n):
                break
            if 'cuadre del d' in (n.contenido or '').lower():
                break
            if n.tiene_archivo:
                fotos.append(n.id_mensaje)
            if n.contenido and not n.contenido.startswith('📷'):
                textos.append(n.contenido)
        clave = (f['telefono'], m.fecha.date())
        e = entregas.setdefault(clave, {'telefono': f['telefono'], 'dia': m.fecha.date(), 'textos': [], 'fotos': []})
        e.update(id_mensaje=m.id_mensaje, fecha=m.fecha, cliente=f['cliente'], distrito=f['distrito'])
        if f['monto'] is not None and (f['monto'] > 0 or e.get('monto_ficha') is None):
            e['monto_ficha'] = f['monto']
        e['textos'] += textos
        e['fotos'] += fotos
    with engine.begin() as c:
        for e in entregas.values():
            medio, monto_moto, problema = medio_de_textos(e['textos'])
            c.execute(text("""
                INSERT INTO eservice_entregas (telefono, dia, id_mensaje, fecha, cliente, distrito, monto_ficha, textos,
                    medio_chat, monto_moto_chat, problema_chat, fotos)
                VALUES (:telefono, :dia, :id_mensaje, :fecha, :cliente, :distrito, :monto, :textos, :medio, :mm, :prob, :fotos)
                ON CONFLICT (telefono, dia) DO UPDATE SET id_mensaje=EXCLUDED.id_mensaje, fecha=EXCLUDED.fecha,
                    cliente=EXCLUDED.cliente, distrito=EXCLUDED.distrito, monto_ficha=EXCLUDED.monto_ficha,
                    textos=EXCLUDED.textos, medio_chat=EXCLUDED.medio_chat, monto_moto_chat=EXCLUDED.monto_moto_chat,
                    problema_chat=EXCLUDED.problema_chat,
                    fotos_leidas = eservice_entregas.fotos_leidas AND eservice_entregas.fotos = EXCLUDED.fotos,
                    fotos=EXCLUDED.fotos, actualizado=NOW()"""),
                {**e, 'monto': e.get('monto_ficha'), 'textos': ' | '.join(e['textos']), 'medio': medio,
                 'mm': monto_moto, 'prob': problema})
    return len(entregas)


def actualizar_envios(silencioso=False):
    """Lleva lo que pasó en el grupo a la ficha de envío del pedido (envios_moto) y avisa de los programados
    para días pasados que no tienen ninguna ficha del motorizado."""
    import envios_moto
    envios_moto.asegurar_tabla()
    with engine.begin() as c:
        filas = c.execute(text("""SELECT e.*, em.estado AS est_envio, em.courier FROM eservice_entregas e
            JOIN envios_moto em ON em.id_venta = e.id_venta WHERE e.dia >= CURRENT_DATE - 10""")).fetchall()
        for e in filas:
            entregado = 'entreg' in str(e.cuadre_estado or '').lower()
            if entregado:
                nuevo = 'entregado'
            elif e.verificacion == 'no_entregado' or e.problema_chat:
                nuevo = 'no_entregado'
            else:
                nuevo = 'en_ruta'                       # hay ficha, falta el cuadre
            if e.est_envio in envios_moto.FINALES and nuevo != 'entregado':
                continue
            c.execute(text("""UPDATE envios_moto SET courier='ESERVICE', estado=:e, fecha_programada=COALESCE(fecha_programada, :d),
                    costo_servicio = COALESCE(:p, costo_servicio), costo_real = COALESCE(:p, costo_real),
                    entregado_en = CASE WHEN :e = 'entregado' THEN COALESCE(entregado_en, :f) ELSE entregado_en END,
                    notas = CASE WHEN courier <> 'ESERVICE' THEN 'courier corregido: hay ficha en el grupo E-service' ELSE notas END,
                    actualizado = NOW()
                WHERE id_venta = :v AND (estado <> :e OR courier <> 'ESERVICE' OR costo_real IS DISTINCT FROM COALESCE(:p, costo_real))"""),
                {'e': nuevo, 'd': e.dia, 'p': e.cuadre_precio, 'f': e.fecha, 'v': e.id_venta})
        sin = c.execute(text("""SELECT em.id_venta, em.fecha_programada, cl.nombre_corto FROM envios_moto em
            JOIN ventas v USING (id_venta) JOIN clientes cl ON cl.id_cliente = v.id_cliente
            WHERE em.courier = 'ESERVICE' AND em.estado = 'programado'
              AND (em.fecha_programada < CURRENT_DATE OR (em.fecha_programada = CURRENT_DATE AND LOCALTIME > '21:00'))
              AND em.fecha_programada >= CURRENT_DATE - 7""")).fetchall()
    for r in sin:
        avisar(f'sin_noticias:{r.id_venta}:{r.fecha_programada}',
               f"❓ {r.nombre_corto} estaba programado para E-service el {r.fecha_programada:%d-%m} y no hay ficha del "
               f"motorizado en el grupo (ni entregado ni «no contesta»). Revisa con E-service.", silencioso=silencioso)


def vincular_ventas():
    """Venta del cliente (por teléfono) de los 20 días previos a la entrega, que no sea por agencia."""
    with engine.begin() as c:
        filas = c.execute(text("SELECT telefono, dia, monto_ficha FROM eservice_entregas WHERE id_venta IS NULL")).fetchall()
        for f in filas:
            v = c.execute(text("""
                WITH cli AS (
                    SELECT id_cliente FROM telefonoscliente WHERE RIGHT(regexp_replace(telefono, '\\D', '', 'g'), 9) = :t
                    UNION SELECT id_cliente FROM clientes WHERE RIGHT(regexp_replace(telefono, '\\D', '', 'g'), 9) = :t)
                SELECT v.id_venta, v.id_cliente, NULLIF(v.pendiente_pago, '')::numeric AS pend
                FROM ventas v JOIN cli USING (id_cliente)
                WHERE NOT COALESCE(v.anulado, FALSE) AND v.fecha_venta::date BETWEEN :d - 20 AND :d
                  AND COALESCE(v.tipo_envio, '') NOT ILIKE '%agencia%'
                ORDER BY EXISTS (SELECT 1 FROM envios_moto em WHERE em.id_venta = v.id_venta AND em.courier = 'ESERVICE'
                                 AND em.fecha_programada BETWEEN :d - 1 AND :d) DESC,
                         (NULLIF(v.pendiente_pago, '')::numeric = :m) DESC NULLS LAST, v.fecha_venta DESC LIMIT 1"""),
                {'t': f.telefono, 'd': f.dia, 'm': f.monto_ficha}).fetchone()
            if v:
                c.execute(text("UPDATE eservice_entregas SET id_venta=:v, id_cliente=:c, pendiente_venta=:p "
                               "WHERE telefono=:t AND dia=:d"),
                          {'v': v.id_venta, 'c': v.id_cliente, 'p': v.pend, 't': f.telefono, 'd': f.dia})
            else:   # al menos el cliente
                idc = c.execute(text("""SELECT id_cliente FROM telefonoscliente
                    WHERE RIGHT(regexp_replace(telefono, '\\D', '', 'g'), 9) = :t LIMIT 1"""), {'t': f.telefono}).scalar()
                if idc:
                    c.execute(text("UPDATE eservice_entregas SET id_cliente=:c WHERE telefono=:t AND dia=:d"),
                              {'c': idc, 't': f.telefono, 'd': f.dia})


# ------------------------------------------------------------------ cuadres y pagos (imágenes)
def es_cuadre_msg(m):
    return m.tiene_archivo and 'cuadre del d' in (m.contenido or '').lower() and not es_nuestro(m)


def leer_cuadre(m):
    datos = leer_con_cache('cuadre2', PROMPT_CUADRE, [archivo(m.id_mensaje)])
    if not datos.get('es_cuadre'):
        return None
    todas = datos.get('filas') or []
    filas = [f for f in todas if ES_NUESTRO_PROV.search(str(f.get('proveedor') or 'K&M'))]
    if todas and not filas:                 # cuadre de otra tienda enviado a nuestro grupo por error
        ajeno = ', '.join(sorted({str(f.get('proveedor')) for f in todas}))
        avisar(f'ajeno:{m.id_mensaje}', f"⚠️ E-service mandó al grupo un cuadre que no es nuestro ({ajeno}). No se tomó en cuenta.",
               silencioso=SILENCIOSO[0])
        return None
    if len(filas) < len(todas):             # mezcla: el resultado se recalcula solo con nuestras filas
        datos['resultado'] = sum((num(f.get('cobrar')) or 0) - (num(f.get('precio')) or 0) for f in filas)
    fechas = []
    for f in filas:
        try:
            fechas.append(dt.datetime.strptime(str(f.get('fecha')).strip(), '%d/%m/%Y').date())
        except ValueError:
            pass
    fecha = max(set(fechas), key=fechas.count) if fechas else None
    if fecha is None:      # sin filas: la fecha sale del texto «cuadre del dia 7 de Diciembre»
        fecha = fecha_de_texto(m.contenido, m.fecha)
    return {'id_mensaje': m.id_mensaje, 'fecha_msg': m.fecha, 'fecha_cuadre': fecha,
            'filas': json.dumps(filas, ensure_ascii=False), 'resultado': num(datos.get('resultado'))}


MESES = {m: i + 1 for i, m in enumerate(['enero', 'febrero', 'marzo', 'abril', 'mayo', 'junio', 'julio', 'agosto',
                                          'septiembre', 'octubre', 'noviembre', 'diciembre'])}


def fecha_de_texto(txt, fecha_msg):
    m = re.search(r'(\d{1,2})\s+de\s+([a-záéíóú]+)', (txt or '').lower())
    if m and m.group(2) in MESES:
        return dt.date(fecha_msg.year, MESES[m.group(2)], int(m.group(1)))
    return (fecha_msg - dt.timedelta(hours=8)).date()


def candidatos_pago(msgs, ids_ficha):
    """Imágenes que pueden ser comprobantes: todas las nuestras y las de ellos fuera de fichas y cuadres."""
    out = []
    for m in msgs:
        if not m.tiene_archivo or m.id_mensaje in ids_ficha or es_cuadre_msg(m):
            continue
        out.append(m)
    return out


NOMBRES_ESERVICE = re.compile(r'alarco|e-?\s?service|978\s?023\s?938|19492278875082|1073216010446|iv[aá]n', re.I)
NOMBRES_NOS = re.compile(r'david|per[eé]z|per\*|986\s?203\s?398|\*{3}\s?398|k\s?&\s?m|kym', re.I)


def leer_pago(m, ctx_abono=frozenset()):
    datos = leer_con_cache('pago', PROMPT_PAGO, [archivo(m.id_mensaje)])
    if datos.get('tipo') == 'cuadre' and not es_nuestro(m):
        return 'es_cuadre'
    if datos.get('tipo') != 'comprobante' or num(datos.get('monto')) is None:
        return None
    dest = str(datos.get('destinatario') or '')
    if NOMBRES_ESERVICE.search(dest):
        sentido = 'pagamos'
    elif NOMBRES_NOS.search(dest) and (m.id_mensaje in ctx_abono or
                                       (not es_nuestro(m) and m.tipo != 'SALIENTE')):
        sentido = 'nos_abonan'
    else:
        sentido = 'otro'          # p. ej. comprobante de un cliente reenviado
    return {'id_mensaje': m.id_mensaje, 'fecha_msg': m.fecha, 'sentido': sentido, 'monto': num(datos.get('monto')),
            'app': datos.get('app'), 'nro_operacion': re.sub(r'\D', '', str(datos.get('nro_operacion') or '')) or None,
            'destinatario': dest, 'fecha_pago': datos.get('fecha'), 'datos': json.dumps(datos, ensure_ascii=False)}


def procesar_imagenes(msgs, hilos=1):
    with engine.connect() as c:
        vistos = {r[0] for r in c.execute(text("SELECT id_mensaje FROM eservice_mensajes_vistos"))}
        ids_ficha = {x for r in c.execute(text("SELECT fotos FROM eservice_entregas")) for x in (r[0] or [])}
    cuadres = [m for m in msgs if es_cuadre_msg(m) and m.id_mensaje not in vistos]
    # imágenes con «abono» o «Kym» en el mismo mensaje o a ±10 min de un texto así: abono de E-service
    marcas = [m.fecha for m in msgs if re.search(r'abono|\bkym\b', (m.contenido or '').lower())]
    ctx_abono = frozenset(m.id_mensaje for m in msgs if m.tiene_archivo and
                          any(abs((m.fecha - f).total_seconds()) <= 600 for f in marcas))
    pagos = [m for m in candidatos_pago(msgs, ids_ficha) if m.id_mensaje not in vistos]

    def uno(m, tipo):
        b = archivo(m.id_mensaje)
        if b is None or len(b) < MINIATURA:
            with engine.begin() as c:
                c.execute(text("INSERT INTO eservice_mensajes_vistos VALUES (:i, 'miniatura') ON CONFLICT DO NOTHING"),
                          {'i': m.id_mensaje})
            return
        try:
            r = leer_cuadre(m) if tipo == 'cuadre' else leer_pago(m, ctx_abono)
            if r == 'es_cuadre':              # imagen suelta que resultó ser el cuadre
                tipo, r = 'cuadre', leer_cuadre(m)
        except Exception as e:
            log('⚠️', tipo, m.id_mensaje, e)
            return
        with engine.begin() as c:
            if r and tipo == 'cuadre':
                c.execute(text("""INSERT INTO eservice_cuadres (id_mensaje, fecha_msg, fecha_cuadre, filas, resultado)
                    VALUES (:id_mensaje, :fecha_msg, :fecha_cuadre, :filas, :resultado) ON CONFLICT (id_mensaje) DO NOTHING"""), r)
            elif r:
                c.execute(text("""INSERT INTO eservice_pagos (id_mensaje, fecha_msg, sentido, monto, app, nro_operacion,
                    destinatario, fecha_pago, datos) VALUES (:id_mensaje, :fecha_msg, :sentido, :monto, :app, :nro_operacion,
                    :destinatario, :fecha_pago, :datos) ON CONFLICT (id_mensaje) DO NOTHING"""), r)
            c.execute(text("INSERT INTO eservice_mensajes_vistos VALUES (:i, :t) ON CONFLICT DO NOTHING"),
                      {'i': m.id_mensaje, 't': tipo if r else f'{tipo}:no'})

    tareas = [(m, 'cuadre') for m in cuadres] + [(m, 'pago') for m in pagos]
    log(f'imágenes por leer: {len(cuadres)} cuadres, {len(pagos)} posibles comprobantes')
    with ThreadPoolExecutor(hilos) as ex:
        list(ex.map(lambda t: uno(*t), tareas))
    inferir_cuadres_sin_imagen(msgs)
    with engine.begin() as c:
        # vigente: el último cuadre de cada fecha (a veces lo reenvían corregido)
        c.execute(text("""UPDATE eservice_cuadres q SET vigente = (q.id_mensaje = (
            SELECT id_mensaje FROM eservice_cuadres q2 WHERE q2.fecha_cuadre = q.fecha_cuadre ORDER BY fecha_msg DESC LIMIT 1))"""))
        # mismo comprobante enviado dos veces (foto normal + HD): mismo monto y N° de operación, o mismo monto en 10 min
        c.execute(text("""UPDATE eservice_pagos p SET duplicado_de = (
            SELECT MIN(p2.id_mensaje) FROM eservice_pagos p2 WHERE p2.id_mensaje < p.id_mensaje AND p2.sentido = p.sentido
              AND p2.monto = p.monto AND (p2.nro_operacion = p.nro_operacion
                   OR ABS(EXTRACT(EPOCH FROM p2.fecha_msg - p.fecha_msg)) < 600))"""))


def inferir_cuadres_sin_imagen(msgs):
    """Algunos cuadres llegaron solo con el texto o con una miniatura ilegible (sep-oct 2026 se guardaron a ~100 px).
    Si no hay un cuadre leído de esa fecha,
    el resultado se deduce del pago que vino después (≤ 36 h): nuestra captura → negativo, su abono → positivo."""
    with engine.begin() as c:
        con_cuadre = {r[0] for r in c.execute(text("SELECT fecha_cuadre FROM eservice_cuadres WHERE origen='imagen'"))}
        usados = {r[0] for r in c.execute(text("SELECT (filas->0->>'pago_id')::int FROM eservice_cuadres WHERE origen='inferido'"))}
        for m in msgs:
            if es_nuestro(m) or 'cuadre del d' not in (m.contenido or '').lower():
                continue
            fecha = fecha_de_texto(m.contenido, m.fecha)
            if fecha in con_cuadre:
                continue
            p = c.execute(text("""SELECT id_mensaje, sentido, monto, fecha_msg FROM eservice_pagos WHERE duplicado_de IS NULL
                AND sentido IN ('pagamos','nos_abonan') AND fecha_msg BETWEEN :f AND :f + INTERVAL '36 hours'
                AND NOT (id_mensaje = ANY(:u)) ORDER BY fecha_msg LIMIT 1"""), {'f': m.fecha, 'u': list(usados) or [0]}).fetchone()
            if not p:
                continue
            # si entre el texto y ese pago llegó un cuadre legible, el pago es de ese cuadre: no se deduce nada
            otro = c.execute(text("""SELECT 1 FROM eservice_cuadres WHERE origen='imagen' AND fecha_msg > :a AND fecha_msg < :b"""),
                             {'a': m.fecha, 'b': p.fecha_msg}).first()
            if otro:
                continue
            usados.add(p.id_mensaje)
            res = -float(p.monto) if p.sentido == 'pagamos' else float(p.monto)
            c.execute(text("""INSERT INTO eservice_cuadres (id_mensaje, fecha_msg, fecha_cuadre, filas, resultado, origen, avisado)
                VALUES (:i, :f, :d, :filas, :r, 'inferido', NOW()) ON CONFLICT (id_mensaje) DO NOTHING"""),
                {'i': m.id_mensaje, 'f': m.fecha, 'd': fecha, 'r': res,
                 'filas': json.dumps([{'pago_id': p.id_mensaje}])})


def leer_fotos_entregas(hilos=1, solo_desde=None):
    with engine.connect() as c:
        filas = c.execute(text("""SELECT telefono, dia, fotos FROM eservice_entregas
            WHERE NOT fotos_leidas AND cardinality(fotos) > 0 AND (:d IS NULL OR dia >= :d)"""), {'d': solo_desde}).fetchall()
    log(f'entregas con fotos por clasificar: {len(filas)}')

    def uno(f):
        imgs, ids, vistos = [], [], set()
        for i in f.fotos:
            b = archivo(i)
            if not b or len(b) < MINIATURA:
                continue
            h = hashlib.sha1(b).hexdigest()
            if h in vistos:
                continue
            vistos.add(h)
            imgs.append(b)
            ids.append(i)
        try:
            datos = leer_con_cache('fotos', PROMPT_FOTOS, imgs[:8]) if imgs else {'fotos': []}
        except Exception as e:
            log('⚠️ fotos', f.telefono, f.dia, e)
            return
        tipo = {int(x.get('i', -1)): x for x in datos.get('fotos') or []}
        entrega = next((ids[i] for i in range(len(ids)) if tipo.get(i, {}).get('tipo') == 'entrega'), None)
        pago = next((ids[i] for i in range(len(ids)) if tipo.get(i, {}).get('tipo') == 'pago'), None)
        with engine.begin() as c:
            c.execute(text("UPDATE eservice_entregas SET foto_entrega=:e, foto_pago=:p, fotos_leidas=TRUE "
                           "WHERE telefono=:t AND dia=:d"), {'e': entrega, 'p': pago, 't': f.telefono, 'd': f.dia})

    with ThreadPoolExecutor(hilos) as ex:
        list(ex.map(uno, filas))


# ------------------------------------------------------------------ verificación
def verificar():
    """Une cada entrega con su fila del cuadre vigente (teléfono + fecha) y anota diferencias."""
    with engine.begin() as c:
        cuadres = c.execute(text("SELECT id_mensaje, fecha_cuadre, filas FROM eservice_cuadres WHERE vigente")).fetchall()
        fechas_con_cuadre = {q.fecha_cuadre for q in cuadres}
        filas_cuadre = {}
        for q in cuadres:
            for f in q.filas or []:
                t = tel9(f.get('numero'))
                if t:
                    filas_cuadre[(t, q.fecha_cuadre)] = (q.id_mensaje, f)
        entregas = c.execute(text("SELECT * FROM eservice_entregas WHERE accion IS NULL OR verificacion IS NULL")).fetchall()
        for e in entregas:
            fila = next((filas_cuadre[k] for k in ((e.telefono, e.dia), (e.telefono, e.dia - dt.timedelta(days=1)),
                                                    (e.telefono, e.dia + dt.timedelta(days=1))) if k in filas_cuadre), None)
            notas, estado = [], None
            if not fila:
                if e.dia in fechas_con_cuadre:
                    estado, notas = 'revisar', ['no figura en el cuadre de ese día']
                else:
                    estado = 'sin_cuadre'
                c.execute(text("UPDATE eservice_entregas SET verificacion=:v, detalle=:d WHERE telefono=:t AND dia=:dia"),
                          {'v': estado, 'd': '; '.join(notas) or None, 't': e.telefono, 'dia': e.dia})
                continue
            qid, f = fila
            medio_q = medio_cuadre(f.get('medio'))
            cobrar = num(f.get('cobrar')) or 0
            entregado = 'entreg' in str(f.get('estado') or '').lower()
            monto = float(e.monto_ficha or 0)
            if not entregado:
                estado = 'no_entregado'
            else:
                if e.medio_chat and e.medio_chat != 'mixto' and medio_q and e.medio_chat != medio_q:
                    notas.append(f'en el chat dijo «{e.medio_chat}» y el cuadre dice «{f.get("medio")}»')
                if medio_q == 'moto':
                    esperado = float(e.monto_moto_chat) if e.medio_chat == 'mixto' and e.monto_moto_chat else monto
                    if esperado and abs(cobrar - esperado) > 0.5:
                        notas.append(f'cobró S/{cobrar:g} y debía cobrar S/{esperado:g}')
                elif medio_q in ('dejar', 'tienda') and cobrar:
                    notas.append(f'cuadre dice «{f.get("medio")}» pero cobra S/{cobrar:g}')
                if medio_q == 'dejar' and monto:
                    notas.append(f'la ficha decía cobrar S/{monto:g} y el cuadre dice solo dejar')
                if e.pendiente_venta and medio_q == 'moto' and e.medio_chat != 'mixto' \
                        and abs(float(e.pendiente_venta) - cobrar) > 0.5:
                    notas.append(f'la venta tenía pendiente S/{float(e.pendiente_venta):g}, el motorizado cobró S/{cobrar:g}')
                estado = 'revisar' if notas else 'ok'
            c.execute(text("""UPDATE eservice_entregas SET cuadre_id=:q, cuadre_medio=:m, cuadre_estado=:es,
                cuadre_cobrar=:co, cuadre_precio=:p, verificacion=:v, detalle=:d WHERE telefono=:t AND dia=:dia"""),
                {'q': qid, 'm': f.get('medio'), 'es': f.get('estado'), 'co': cobrar, 'p': num(f.get('precio')),
                 'v': estado, 'd': '; '.join(notas) or None, 't': e.telefono, 'dia': e.dia})


# ------------------------------------------------------------------ saldo
def cuenta(completo=False):
    """Movimientos ordenados: (fecha, concepto, importe) con importe positivo = E-service nos debe más."""
    with engine.connect() as c:
        movs = [(dt.datetime.combine(q.fecha_cuadre, dt.time(23, 0)), f'cuadre {q.fecha_cuadre:%d-%m}', float(q.resultado or 0), q.id_mensaje)
                for q in c.execute(text("SELECT * FROM eservice_cuadres WHERE vigente AND fecha_cuadre IS NOT NULL"))]
        for p in c.execute(text("SELECT * FROM eservice_pagos WHERE sentido IN ('pagamos','nos_abonan') AND duplicado_de IS NULL")):
            imp = -float(p.monto) if p.sentido == 'nos_abonan' else float(p.monto)
            movs.append((p.fecha_msg, 'abono de E-service' if p.sentido == 'nos_abonan' else 'pago nuestro', imp, p.id_mensaje))
    movs.sort()
    corte = config().get('corte')            # {'fecha': ISO, 'saldo': n}: saldo confirmado por el usuario a esa fecha
    if corte and not completo:
        f0 = dt.datetime.fromisoformat(corte['fecha'])
        movs = [(f0, 'saldo confirmado', float(corte.get('saldo') or 0), None)] + [m for m in movs if m[0] > f0]
    return movs


def saldo(hasta=None):
    s = 0.0
    for f, _, imp, _ in cuenta():
        if hasta and f > hasta:
            break
        s += imp
    return round(s, 2)


def deuda_antigua(movs, dias):
    """FIFO: resultados a favor (positivos) que siguen sin cubrir y tienen más de `dias` días."""
    pend = []                                # [fecha, monto] a favor sin cubrir
    contra = 0.0
    for f, _, imp, _ in movs:
        if imp > 0:
            pend.append([f, imp])
        else:
            contra += -imp
        while pend and contra > 0:
            x = min(pend[0][1], contra)
            pend[0][1] -= x
            contra -= x
            if pend[0][1] <= 0.01:
                pend.pop(0)
    limite = dt.datetime.now() - dt.timedelta(days=dias)
    return [(f, m) for f, m in pend if f < limite]


# ------------------------------------------------------------------ acciones y avisos
def avisar(clave, texto, repetir_cada_h=None, silencioso=False):
    """Manda `texto` al grupo «Revisión Eservice» una vez por clave (o cada N horas si repetir_cada_h)."""
    with engine.begin() as c:
        a = c.execute(text("SELECT * FROM eservice_alertas WHERE clave=:k"), {'k': clave}).fetchone()
        if a and (not repetir_cada_h or (a.ultimo_envio and dt.datetime.now() - a.ultimo_envio < dt.timedelta(hours=repetir_cada_h))):
            return False
        ok = True
        if not silencioso:
            ok = enviar_grupo(texto)
        if ok:
            c.execute(text("""INSERT INTO eservice_alertas (clave, texto, ultimo_envio, veces) VALUES (:k, :t, NOW(), 1)
                ON CONFLICT (clave) DO UPDATE SET texto=:t, ultimo_envio=NOW(), veces=eservice_alertas.veces+1"""),
                      {'k': clave, 't': texto})
        return ok


def enviar_grupo(texto):
    from utils import url_waha, headers_waha
    with engine.connect() as c:
        gid = grupo_id(c, NOMBRE_REVISION) or '120363433025989038@g.us'
    try:
        r = requests.post(f"{url_waha('enviar_texto')}/api/sendText",
                          json={'session': SESION_GRUPOS, 'chatId': gid, 'text': texto}, headers=headers_waha(), timeout=20)
        return r.status_code in (200, 201)
    except Exception as e:
        log('no se pudo avisar en el grupo:', e)
        return False


def soles(x):
    x = float(x or 0)
    return f'S/{x:.0f}' if x == int(x) else f'S/{x:.2f}'


def avisos_cuadres(silencioso=False):
    with engine.connect() as c:
        qs = c.execute(text("SELECT * FROM eservice_cuadres WHERE vigente AND avisado IS NULL ORDER BY fecha_cuadre")).fetchall()
    for q in qs:
        with engine.connect() as c:
            es = c.execute(text("SELECT * FROM eservice_entregas WHERE cuadre_id=:q OR (dia=:d AND verificacion='revisar')"),
                           {'q': q.id_mensaje, 'd': q.fecha_cuadre}).fetchall()
        filas = q.filas or []
        cobrado = sum(num(f.get('cobrar')) or 0 for f in filas)
        envios = sum(num(f.get('precio')) or 0 for f in filas)
        res = float(q.resultado or 0)
        if abs((cobrado - envios) - res) > 0.5:
            nota_res = f'\n⚠️ La suma no cuadra: cobrado {soles(cobrado)} − envíos {soles(envios)} = {soles(cobrado - envios)}, pero el resultado dice {soles(res)}.'
        else:
            nota_res = ''
        quien = 'E-service te debe abonar' if res > 0 else ('debes pagar a E-service' if res < 0 else 'sin saldo')
        lineas = [f"📋 *Cuadre E-service {q.fecha_cuadre:%d-%m}*: {len(filas)} pedidos · cobró {soles(cobrado)} · envíos {soles(envios)}",
                  f"Resultado: *{soles(abs(res))}* → {quien}.{nota_res}"]
        malas = [e for e in es if e.verificacion == 'revisar']
        for e in malas:
            lineas.append(f"⚠️ {e.cliente} ({e.telefono}): {e.detalle}")
        no_ent = [f for f in filas if 'entreg' not in str(f.get('estado') or '').lower()]
        for f in no_ent:
            lineas.append(f"ℹ️ {f.get('cliente')}: {f.get('estado')}")
        if not malas and not nota_res:
            lineas.append('✅ Todo coincide con lo que se habló en el grupo.')
        lineas.append(texto_saldo(saldo()).replace('Saldo:', 'Saldo pendiente total:'))
        if silencioso or enviar_grupo('\n'.join(lineas)):
            with engine.begin() as c:
                c.execute(text("UPDATE eservice_cuadres SET avisado=NOW() WHERE id_mensaje=:i"), {'i': q.id_mensaje})


AVISOS_PAGO_DESDE = '2026-12-18'           # pedido del usuario: avisar cada pago (de ellos o nuestro) y cómo queda el saldo


def texto_saldo(s):
    if abs(s) < 0.5:
        return "Saldo: *S/0* → ya no te deben ni debes nada. ✅"
    return f"Saldo: E-service aún te debe *{soles(s)}*." if s > 0 else f"Saldo: aún debes a E-service *{soles(-s)}*."


def avisos_pagos(silencioso=False):
    """Cada abono de E-service (confirmado con tu Yape) y cada pago nuestro (captura en el grupo) → aviso con el saldo."""
    yape = yape_activo()
    with engine.connect() as c:
        ps = c.execute(text("""SELECT p.*, y.recibido AS yape_recibido FROM eservice_pagos p LEFT JOIN yape_pagos y ON y.id_wp = p.yape_id
            WHERE p.sentido IN ('pagamos', 'nos_abonan') AND p.duplicado_de IS NULL AND p.fecha_msg >= :d
              AND NOT EXISTS (SELECT 1 FROM eservice_alertas a WHERE a.clave = 'pago_ok:' || p.id_mensaje)
            ORDER BY p.fecha_msg"""), {'d': AVISOS_PAGO_DESDE}).fetchall()
    for p in ps:
        if p.sentido == 'nos_abonan':
            if not p.yape_id and yape:
                continue          # espera la notificación del Yape (si no llega, avisa «abono_sin_yape»)
            linea = (f"💜 *E-service te abonó {soles(p.monto)}* (captura {p.fecha_msg:%d-%m %H:%M}"
                     + (f", confirmado con tu Yape del {p.yape_recibido:%d-%m %H:%M})." if p.yape_id and p.yape_recibido else ")."))
        else:
            linea = f"💸 *Pagaste a E-service {soles(p.monto)}* (captura {p.fecha_msg:%d-%m %H:%M})."
        avisar(f'pago_ok:{p.id_mensaje}', f"{linea}\n{texto_saldo(saldo())}", silencioso=silencioso)


def avisos_saldo(cfg, silencioso=False):
    movs = cuenta()
    s = round(sum(m[2] for m in movs), 2)
    hoy = dt.date.today().isoformat()
    if s < -0.5:
        avisar(f'debemos:{hoy}', f"💸 *Debes pagar a E-service {soles(-s)}* (saldo pendiente según cuadres y capturas del grupo).\n"
               f"Cuando pagues, envía la captura al grupo de E-service para que quede registrado.", silencioso=silencioso)
    viejas = deuda_antigua(movs, cfg['dias_alarma'])
    if s > 0.5 and viejas:
        total = sum(m for _, m in viejas)
        dias = ', '.join(f'{f:%d-%m}' for f, _ in viejas)
        avisar(f'nos_deben:{hoy}', f"⏰ *E-service te debe {soles(total)}* de cuadres con más de {cfg['dias_alarma']} días sin abono ({dias}). "
               f"Saldo total a tu favor: {soles(s)}.", silencioso=silencioso)


def agradecer_y_cerrar(e):
    """Cobro confirmado por el cuadre: pendiente 0, «Sin empezar» y agradecimiento (si el cliente sigue en etapa 3)."""
    from utils import enviar_mensaje_whatsapp
    from rutina_postventa import enlaces_resena
    import guias_shalom
    with engine.connect() as c:
        cli = c.execute(text("""SELECT c.id_cliente, c.nombre_ia, c.nombre_corto, e.grupo FROM clientes c
            LEFT JOIN etapascliente e ON e.id_etapa = c.id_etapa WHERE c.id_cliente=:i"""), {'i': e.id_cliente}).fetchone()
        telefono, linea = guias_shalom.destino_cliente(c, e.id_cliente)
    acciones = []
    with engine.begin() as c:
        if e.id_venta:
            c.execute(text("UPDATE ventas SET pendiente_pago='0' WHERE id_venta=:v"), {'v': e.id_venta})
            acciones.append('pendiente 0')
    if cli and 'etapa 3' in str(cli.grupo or '').lower() and telefono:
        nombre = (cli.nombre_ia or '').strip()
        texto = ((f"¡Hola {nombre}! 👋\n\n" if nombre else "¡Hola! 👋\n\n") +
                 "Esperamos que ya tengas tu pedido contigo y todo esté en perfectas condiciones. 📦✨\n"
                 "Queríamos tomar un momento para decirte: *¡Muchas gracias por tu compra y por confiar en nosotros!*\n\n"
                 "Si necesitas asistencia o tienes alguna duda, este chat siempre está abierto para ti.")
        enlaces = enlaces_resena(e.id_cliente)
        if enlaces:
            texto += "\n\n⭐ *¿Nos regalas tu opinión?* Nos ayuda muchísimo y te toma 1 minuto:\n" + "\n".join(enlaces)
        if enviar_mensaje_whatsapp(telefono, texto, session=linea):
            with engine.begin() as c:
                c.execute(text("""INSERT INTO mensajes (id_cliente, telefono, tipo, contenido, fecha, leido, session_name, origen_bot)
                    VALUES (:i, :t, 'SALIENTE_BOT', :c, NOW(), TRUE, :s, :o)"""),
                          {'i': e.id_cliente, 't': telefono, 'c': texto, 's': linea, 'o': ORIGEN_BOT[:10]})
                id_etapa = c.execute(text("SELECT id_etapa FROM etapascliente WHERE subgrupo ILIKE 'sin empezar' LIMIT 1")).scalar()
                c.execute(text("UPDATE clientes SET estado='Sin empezar', id_etapa=:e WHERE id_cliente=:c"),
                          {'e': id_etapa, 'c': e.id_cliente})
            acciones += ['agradecimiento', 'Sin empezar']
        else:
            acciones.append('agradecimiento FALLÓ')
    with engine.begin() as c:
        c.execute(text("UPDATE eservice_entregas SET accion=:a, accion_en=NOW() WHERE telefono=:t AND dia=:d"),
                  {'a': ', '.join(acciones) or 'nada', 't': e.telefono, 'd': e.dia})
        c.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    log('✅', e.cliente, e.dia, acciones)


def acciones(cfg):
    if not cfg.get('acciones'):
        return
    with engine.connect() as c:
        es = c.execute(text("""SELECT * FROM eservice_entregas WHERE verificacion='ok' AND accion IS NULL
            AND dia >= :d AND id_cliente IS NOT NULL"""), {'d': cfg['desde_acciones']}).fetchall()
    yape = yape_activo()
    for e in es:
        if es_pago_tienda(e):
            # el cliente pagó directo al Yape del dueño: solo se cierra si llegó la notificación de ese Yape
            if not e.yape_id:
                if yape and e.fecha < dt.datetime.now() - dt.timedelta(hours=12):
                    import yape_pagos
                    avisar(f'sin_yape:{e.telefono}:{e.dia}',
                           f"💜 No veo en tu Yape el pago de *{e.cliente}* por {soles(yape_pagos.monto_tienda(e))} "
                           f"(entrega E-service del {e.dia:%d-%m}, «pago a tienda»). Revisa si te llegó.")
                continue
        try:
            agradecer_y_cerrar(e)
        except Exception as ex:
            log('❌ acción', e.cliente, ex)


def es_pago_tienda(e):
    return e.medio_chat in ('tienda', 'mixto') or medio_cuadre(e.cuadre_medio) == 'tienda'


def yape_activo():
    """Hay notificaciones de Yape llegando (MacroDroid configurado) en los últimos 3 días."""
    try:
        with engine.connect() as c:
            return bool(c.execute(text("SELECT 1 FROM yape_pagos WHERE recibido > NOW() - INTERVAL '3 days' LIMIT 1")).first())
    except Exception:
        return False


def yape_sincronizar(cfg):
    try:
        import yape_pagos
        n = yape_pagos.traer()
        k = yape_pagos.conciliar()
        if n or k:
            log(f'Yape: {n} notificaciones nuevas, {k} conciliadas')
    except Exception as ex:
        log('⚠️ Yape:', ex)
        return
    if not yape_activo():
        return
    with engine.connect() as c:          # abonos de E-service cuya captura llegó pero el Yape no
        sin = c.execute(text("""SELECT * FROM eservice_pagos WHERE sentido='nos_abonan' AND duplicado_de IS NULL
            AND yape_id IS NULL AND fecha_msg BETWEEN NOW() - INTERVAL '5 days' AND NOW() - INTERVAL '6 hours'""")).fetchall()
    for a in sin:
        avisar(f'abono_sin_yape:{a.id_mensaje}', f"💜 E-service mandó la captura de un abono de {soles(a.monto)} "
               f"({a.fecha_msg:%d-%m %H:%M}), pero ese Yape no aparece en tus notificaciones. Revisa si llegó.")


# ------------------------------------------------------------------ principal
def procesar(historico=False, hilos=1):
    SILENCIOSO[0] = historico
    asegurar_tablas()
    cfg = config()
    desde = cfg['desde'] if historico else (dt.date.today() - dt.timedelta(days=5)).isoformat()
    with engine.connect() as c:
        gid = grupo_id(c, NOMBRE_GRUPO) or '120363214414129932@g.us'
        msgs = mensajes(c, gid, desde)
    n = sincronizar_entregas(msgs)
    vincular_ventas()
    procesar_imagenes(msgs, hilos)
    leer_fotos_entregas(hilos, None if historico else desde)
    verificar()
    try:
        actualizar_envios(silencioso=historico)
    except Exception as ex:
        log('⚠️ envíos:', ex)
    log(f'{n} entregas revisadas desde {desde}; saldo actual {soles(saldo())}')
    if historico:
        avisos_cuadres(silencioso=True)        # el histórico no llena el grupo de avisos
        return
    try:                                       # listas del grupo → programado; desde las 11:30 → «En camino»
        import eservice_salida
        eservice_salida.procesar()
    except Exception as ex:
        log('⚠️ salida:', ex)
    yape_sincronizar(cfg)
    acciones(cfg)
    avisos_cuadres()
    avisos_pagos()
    avisos_saldo(cfg)


def imprimir_saldo(completo=False):
    s = 0.0
    for f, concepto, imp, idm in cuenta(completo):
        s += imp
        print(f'{f:%Y-%m-%d %H:%M}  {concepto:22} {imp:+9.2f}  saldo {s:+9.2f}  (msg {idm})')
    print(f'SALDO: {s:+.2f}  (positivo = E-service nos debe)')


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--historico', action='store_true')
    ap.add_argument('--hilos', type=int, default=1)
    ap.add_argument('--saldo', action='store_true')
    ap.add_argument('--completo', action='store_true', help='con --saldo: todo el año, ignorando el corte')
    a = ap.parse_args()
    if a.saldo:
        imprimir_saldo(a.completo)
    else:
        procesar(a.historico, a.hilos)
