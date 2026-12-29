"""💜 Pagos Yape del 986 203 398 leídos de las notificaciones del celular (pedido del usuario el 16-dic-2026).

Android + MacroDroid reenvía cada notificación de Yape a kmlentes.pe (snippet «KM: notificaciones Yape»,
POST /wp-json/km/v1/yape?token=…). Aquí se traen (GET con la contraseña de aplicación), se lee nombre, monto
y código de seguridad → tabla yape_pagos, y se concilian:
  • Entregas E-service «pago a tienda»: el Yape del cliente confirma el cobro → eservice.py puede cerrar el pedido.
También se leen los correos de «recibiste un yapeo» del Gmail personal (GMAIL_USER2, solo lectura; 29-dic-2026): BCP avisa por
correo los yapeos hechos desde su app, que Yape muchas veces no notifica en el celular. Las fuentes son tres (celular, bcp, yape)
y un mismo pago puede llegar por varias: registrar() lo guarda UNA sola vez y anota en «fuentes» por dónde llegó. Si no es seguro
que sea el mismo, queda en duda (es_pago = FALSE, duda_de) y se pregunta en «Revisión Yape»: nunca se cuenta solo dos veces.
  • Abonos de E-service (captura en el grupo): se confirma que el dinero llegó de verdad.

Uso:
  yape_pagos.py               trae lo nuevo y concilia (también lo llama eservice.py en cada corrida)
  yape_pagos.py --token       genera la clave del celular y la fija en la web (se guarda en .env YAPE_TOKEN)
  yape_pagos.py --ultimos     muestra los últimos pagos leídos
"""
import argparse
import datetime as dt
import json
import os
import re
import secrets
import unicodedata
from email.utils import parseaddr, parsedate_to_datetime
from zoneinfo import ZoneInfo

import requests
from dotenv import load_dotenv
from sqlalchemy import text

from database import engine

RAIZ = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(RAIZ, '.env'))
WEB = os.getenv('WOO_URL', 'https://kmlentes.pe').rstrip('/')
AUTH = (os.getenv('WP_USER'), os.getenv('WP_APP_PASSWORD'))


ID_CORREO = 9000000                 # los pagos que solo llegaron por correo se numeran desde aquí (los del celular usan el id de la web)
MISMO_MIN = 5                       # minutos: dos fuentes con el mismo monto y nombre a esa distancia = el mismo pago
DUDA_HORAS = 12                     # más lejos (una notificación pudo llegar tarde) no se decide solo: se pregunta
REMITENTES = {"notificaciones@notificacionesbcp.com.pe": "bcp", "notificaciones@yape.pe": "yape"}
LIMA = ZoneInfo("America/Lima")
MESES = {m: i for i, m in enumerate(("enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre",
                                     "octubre", "noviembre", "diciembre"), 1)} | {"setiembre": 9}


def asegurar_tablas():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS yape_pagos (
            id_wp BIGINT PRIMARY KEY, recibido TIMESTAMP, cuerpo TEXT, es_pago BOOLEAN, nombre TEXT, monto NUMERIC,
            codigo TEXT, uso TEXT, usado_en TIMESTAMP, creado TIMESTAMP DEFAULT NOW())"""))
        faltan = {"fuentes", "duplicado_de", "duda_de"} - set(c.execute(text(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'yape_pagos'")).scalars())
        if faltan:
            c.execute(text("""ALTER TABLE yape_pagos ADD COLUMN IF NOT EXISTS fuentes TEXT NOT NULL DEFAULT 'celular',
                ADD COLUMN IF NOT EXISTS duplicado_de BIGINT, ADD COLUMN IF NOT EXISTS duda_de BIGINT"""))
        c.execute(text(f"CREATE SEQUENCE IF NOT EXISTS yape_correo_seq START {ID_CORREO + 1}"))
        c.execute(text("""CREATE TABLE IF NOT EXISTS yape_correos (
            msgid TEXT PRIMARY KEY, fuente TEXT, fecha TIMESTAMP, asunto TEXT,
            resultado TEXT,                 -- pago / no_es / sin_leer / no_autentico
            id_wp BIGINT, avisado TIMESTAMP, creado TIMESTAMP DEFAULT NOW())"""))
        c.execute(text("ALTER TABLE eservice_entregas ADD COLUMN IF NOT EXISTS yape_id BIGINT"))
        c.execute(text("ALTER TABLE eservice_pagos ADD COLUMN IF NOT EXISTS yape_id BIGINT"))


# ------------------------------------------------------------------ lectura de la notificación
def texto_de(cuerpo):
    try:
        d = json.loads(cuerpo)
        if isinstance(d, dict):
            return ' '.join(str(v) for k, v in d.items() if k != 'token' and v)
    except ValueError:
        pass
    return cuerpo or ''


def leer(cuerpo):
    """Notificación típica: «Yape! Juan Pérez te envió un pago por S/ 50. El cód. de seguridad es: 123»
    (el formato exacto se ajusta con las primeras notificaciones reales: el cuerpo queda guardado tal cual)."""
    t = ' '.join(texto_de(cuerpo).split())
    m_monto = re.search(r'S/\.?\s*(\d(?:[\d.,]*\d)?)', t)
    monto = None
    if m_monto:
        v = m_monto.group(1)
        if ',' in v and '.' in v:              # 1,250.00
            v = v.replace(',', '')
        elif ',' in v:                         # 50,00 → 50.00 ; 1,250 → 1250
            v = v.replace(',', '.') if re.search(r',\d{2}$', v) else v.replace(',', '')
        try:
            monto = float(v)
        except ValueError:
            pass
    m_nom = re.search(r'(?:Yape!?\s*)?([A-Za-zÁÉÍÓÚÜÑáéíóúüñ.*\' ]{2,60}?)\s+te\s+(?:envi|yape|pag|transfiri)', t, re.I)
    m_cod = re.search(r'c[oó]d(?:igo)?\.?\s*(?:de\s+)?(?:seguridad|verificaci[oó]n)?\s*(?:es)?\s*:?\s*(\d{3})\b', t, re.I)
    es_pago = bool(monto) and bool(re.search(r'te\s+(envi|yape|pag|transfiri)|recibiste', t, re.I))
    return {'es_pago': es_pago, 'nombre': m_nom.group(1).strip() if m_nom else None, 'monto': monto,
            'codigo': m_cod.group(1) if m_cod else None}


# ------------------------------------------------------------------ un pago, una sola vez
def mismo_nombre(a, b):
    """«Maria Vel*» = «Velasquez Ramos Maria Elena» (Yape recorta y BCP pone a veces el apellido primero). Sin nombre no se descarta."""
    pal = lambda s: re.findall(r"[a-z]{2,}", unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode().lower())
    a, b = sorted((pal(a), pal(b)), key=len)
    libres = list(b)
    for p in a:
        q = next((x for x in libres if x.startswith(p) or p.startswith(x)), None)
        if not q:
            return False
        libres.remove(q)
    return True


def registrar(c, fuente, recibido, cuerpo, nombre, monto, codigo=None, id_wp=None):
    """Guarda un pago leído de una fuente sin duplicarlo. Devuelve (id del pago, 'nuevo' | 'mismo' | 'duda').
    Va dentro de una transacción con el candado de _candado(): eservice.py y yape_revision.py leen a la vez."""
    filas = c.execute(text("""SELECT * FROM yape_pagos WHERE es_pago AND ABS(monto - :m) < 0.01
                              AND recibido BETWEEN :d AND :h"""),
                      {"m": monto, "d": recibido - dt.timedelta(hours=DUDA_HORAS), "h": recibido + dt.timedelta(hours=DUDA_HORAS)}).fetchall()
    lejos = lambda p: abs((p.recibido - recibido).total_seconds())
    filas = sorted((p for p in filas if mismo_nombre(p.nombre, nombre)), key=lejos)
    mismo, duda = None, None
    for p in filas:
        ya = fuente in p.fuentes.split(",")
        if ya:                      # la misma fuente dos veces: con el mismo código es un reenvío; con otro código, otro pago
            if codigo and p.codigo:
                mismo = mismo or (p if codigo == p.codigo and lejos(p) <= MISMO_MIN * 60 else None)
            elif lejos(p) < 60:
                duda = duda or p
        elif codigo and p.codigo and codigo != p.codigo:
            continue
        elif lejos(p) <= MISMO_MIN * 60:
            mismo = mismo or p
        else:
            duda = duda or p
    if mismo:
        c.execute(text("""UPDATE yape_pagos SET codigo = COALESCE(codigo, :cod), nombre = COALESCE(nombre, :n),
                          fuentes = CASE WHEN :f = ANY(string_to_array(fuentes, ',')) THEN fuentes ELSE fuentes || ',' || :f END
                          WHERE id_wp = :i"""), {"cod": codigo, "n": nombre, "f": fuente, "i": mismo.id_wp})
    if id_wp is None and not mismo:
        id_wp = c.execute(text("SELECT nextval('yape_correo_seq')")).scalar()
    if id_wp is not None:           # la fila del celular se guarda siempre (marca hasta dónde se leyó la web), pero sin contar como pago
        c.execute(text("""INSERT INTO yape_pagos (id_wp, recibido, cuerpo, es_pago, nombre, monto, codigo, fuentes, duplicado_de, duda_de)
            VALUES (:i, :r, :c, :e, :n, :m, :cod, :f, :dup, :duda) ON CONFLICT (id_wp) DO NOTHING"""),
            {"i": id_wp, "r": recibido, "c": cuerpo, "e": not (mismo or duda), "n": nombre, "m": monto, "cod": codigo, "f": fuente,
             "dup": mismo.id_wp if mismo else None, "duda": duda.id_wp if duda and not mismo else None})
    return (mismo.id_wp, "mismo") if mismo else (id_wp, "duda" if duda else "nuevo")


def _candado(c):
    c.execute(text("SELECT pg_advisory_xact_lock(986203398)"))


def traer():
    """Trae los pagos nuevos del celular (por la web) y del correo. Devuelve cuántas notificaciones llegaron del celular."""
    asegurar_tablas()
    n = traer_celular()
    try:                            # si el correo falla, lo del celular ya quedó guardado
        traer_correo()
    except Exception as e:
        print(f"[yape] no se pudo leer el correo: {type(e).__name__}: {e}")
    return n


def traer_celular():
    with engine.connect() as c:
        desde = c.execute(text("SELECT COALESCE(MAX(id_wp), 0) FROM yape_pagos WHERE id_wp < :x"), {"x": ID_CORREO}).scalar()
    r = requests.get(f'{WEB}/wp-json/km/v1/yape', params={'desde': desde, '_': dt.datetime.now().timestamp()},
                     auth=AUTH, timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f'web respondió {r.status_code}: {r.text[:200]}')
    filas = r.json()
    with engine.begin() as c:
        _candado(c)
        for f in sorted(filas, key=lambda x: int(x['id'])):
            guardar_celular(c, int(f['id']), f['recibido'], f['cuerpo'])
    return len(filas)


def guardar_celular(c, id_wp, recibido, cuerpo):
    if c.execute(text("SELECT 1 FROM yape_pagos WHERE id_wp = :i"), {"i": id_wp}).first():
        return None                 # ya lo trajo el otro proceso
    d = leer(cuerpo)
    if d['es_pago']:
        return registrar(c, "celular", dt.datetime.fromisoformat(str(recibido)), cuerpo, d['nombre'], d['monto'], d['codigo'], id_wp)
    c.execute(text("""INSERT INTO yape_pagos (id_wp, recibido, cuerpo, es_pago, nombre, monto, codigo)
        VALUES (:i, :r, :c, FALSE, :n, :m, :cod)"""),
        {'i': id_wp, 'r': recibido, 'c': cuerpo, 'n': d['nombre'], 'm': d['monto'], 'cod': d['codigo']})
    return None


# ------------------------------------------------------------------ correo («Recibiste un yapeo de S/ 70.00 de …»)
def autentico(msg):
    """(fuente | None, ¿de verdad lo envió ese banco?). Un correo falso no puede contar como pago: se exige que Gmail haya
    comprobado la firma (DKIM del mismo dominio y DMARC). La primera cabecera es la que pone Gmail."""
    dirs = parseaddr(msg.get("From") or "")[1].lower()
    fuente = REMITENTES.get(dirs)
    if not fuente:
        return None, False
    aut = " ".join((msg.get("Authentication-Results") or "").split()).lower()
    dom = re.escape(dirs.split("@")[1])
    ok = aut.startswith("mx.google.com;") and re.search(rf"dkim=pass header\.i=@{dom}(?=[\s;]|$)", aut) and re.search(r"\bdmarc=pass\b", aut)
    return fuente, bool(ok)


def texto_correo(msg):
    import html
    partes = {}
    for p in msg.walk():
        if p.get_content_type() in ("text/plain", "text/html"):
            t = (p.get_payload(decode=True) or b"").decode(p.get_content_charset() or "utf-8", "ignore")
            if p.get_content_type() == "text/html":
                t = html.unescape(re.sub(r"<[^>]+>", " ", re.sub(r"(?is)<(style|script)\b.*?</\1>", " ", t)))
            partes.setdefault(p.get_content_type(), " ".join(t.replace("*", " ").split()))
    return partes.get("text/html") or partes.get("text/plain") or ""


def leer_correo(t, enviado):
    """dict(nombre, monto, recibido, cuerpo) de un correo de yapeo RECIBIDO; None si es otra cosa; {} si lo parece y no se entiende."""
    if not re.search(r"(?:recibiste|has recibido)\s+(?:un\s+)?(?:nuevo\s+)?(?:yapeo|pago)|te\s+(?:yape[oó]|yapearon|envi[oó]|enviaron)\b"
                     r"|(?:yapeo|pago)\s+recibido", t, re.I) or not re.search(r"S/", t):
        return None
    m = re.search(r"recibiste\s+un\s+(?:yapeo|pago)\s+(?:de|por)\s+S/\.?\s*(\d[\d,]*(?:\.\d{1,2})?)\s+de\s+([^.]{2,80}?)\s*[.!]", t, re.I)
    if not m:
        return {}
    monto = float(m.group(1).replace(",", ""))
    otro = re.search(r"Monto recibido\s+S/\.?\s*(\d[\d,]*(?:\.\d{1,2})?)", t, re.I)
    if monto <= 0 or (otro and abs(float(otro.group(1).replace(",", "")) - monto) > 0.001):
        return {}
    recibido = enviado
    f = re.search(r"(\d{1,2}) de ([a-z]+) de (\d{4})\s*-\s*(\d{1,2}):(\d{2})\s*([ap])\.?\s*m", t, re.I)
    if f and f.group(2).lower() in MESES:
        op = dt.datetime(int(f.group(3)), MESES[f.group(2).lower()], int(f.group(1)),
                         int(f.group(4)) % 12 + (12 if f.group(6).lower() == "p" else 0), int(f.group(5)))
        if not dt.timedelta(0) <= enviado - op <= dt.timedelta(minutes=2):
            recibido = op           # el correo se demoró: vale la hora de la operación
    return {"nombre": m.group(2).strip(), "monto": monto, "recibido": recibido, "cuerpo": t[:400]}


def procesar_correo(c, msgid, msg):
    """Un correo → yape_correos (y yape_pagos si es un pago). Devuelve el resultado."""
    if c.execute(text("SELECT 1 FROM yape_correos WHERE msgid = :i"), {"i": msgid}).first():
        return None
    fuente, ok = autentico(msg)
    enviado = parsedate_to_datetime(msg["Date"]).astimezone(LIMA).replace(tzinfo=None)
    d = leer_correo(texto_correo(msg), enviado) if fuente else None
    res, idp = "no_es", None
    if d is not None:
        if not ok:
            res = "no_autentico"
        elif not d:
            res = "sin_leer"
        else:
            idp, como = registrar(c, fuente, d["recibido"], d["cuerpo"], d["nombre"], d["monto"])
            res = "pago"
            print(f"[yape] correo {fuente}: S/{d['monto']:.2f} de {d['nombre']} {d['recibido']:%d-%m %H:%M} → #{idp} ({como})")
    import facturas_compra
    c.execute(text("""INSERT INTO yape_correos (msgid, fuente, fecha, asunto, resultado, id_wp) VALUES (:i, :f, :d, :a, :r, :w)"""),
              {"i": msgid, "f": fuente, "d": enviado, "a": facturas_compra._decod(msg.get("Subject"))[:200], "r": res, "w": idp})
    return res


def traer_correo():
    """Lee los correos nuevos de los últimos 3 días, sin marcarlos como leídos. Los ya vistos no se vuelven a descargar."""
    import email
    import facturas_compra
    if not os.getenv("GMAIL_USER2"):
        return 0
    with engine.connect() as c:
        desde = c.execute(text("SELECT valor FROM ajustes WHERE clave = 'yape_correo_desde'")).scalar()
        vistos = set(c.execute(text("SELECT msgid FROM yape_correos WHERE creado > NOW() - INTERVAL '30 days'")).scalars())
    if not desde:
        return 0
    ini = max(dt.date.fromisoformat(desde[:10]), dt.date.today() - dt.timedelta(days=3))
    m = facturas_compra.conectar_gmail(2)
    n = 0
    try:
        q = f"after:{ini:%Y/%m/%d} (" + "from:notificaciones@yape.pe OR (from:notificacionesbcp.com.pe recepción yapeo))"
        m.literal = q.encode("utf-8")           # con tildes, la búsqueda va como literal
        ids = (m.uid("SEARCH", "CHARSET", "UTF-8", "X-GM-RAW")[1][0] or b"").split()
        for u in ids:
            meta = m.uid("FETCH", u, "(X-GM-MSGID)")[1][0]
            gid = re.search(rb"X-GM-MSGID (\d+)", meta if isinstance(meta, bytes) else meta[0]).group(1).decode()
            if gid in vistos:
                continue
            msg = email.message_from_bytes(m.uid("FETCH", u, "(BODY.PEEK[])")[1][0][1])
            with engine.begin() as c:
                _candado(c)
                n += procesar_correo(c, gid, msg) == "pago"
    finally:
        try:
            m.logout()
        except Exception:
            pass
    return n


# ------------------------------------------------------------------ conciliación
def _tokens(s):
    s = unicodedata.normalize('NFKD', str(s or '')).encode('ascii', 'ignore').decode().lower()
    return {w for w in re.findall(r'[a-z]{3,}', s)}


def parecido(a, b):
    return len(_tokens(a) & _tokens(b))


def candidatos(c, monto, desde, hasta):
    return c.execute(text("""SELECT * FROM yape_pagos WHERE es_pago AND uso IS NULL AND ABS(monto - :m) < 0.01
        AND recibido BETWEEN :d AND :h ORDER BY recibido"""), {'m': monto, 'd': desde, 'h': hasta}).fetchall()


def elegir(cands, *nombres):
    """Uno solo por monto y hora → ese. Varios → el único con nombre parecido."""
    if len(cands) == 1:
        return cands[0]
    puntaje = [(max(parecido(p.nombre, n) for n in nombres if n) if any(nombres) else 0, p) for p in cands]
    buenos = [p for s, p in puntaje if s > 0]
    return buenos[0] if len(buenos) == 1 else None


def monto_tienda(e):
    """Lo que el cliente debía yapearnos directo en una entrega E-service."""
    base = float(e.monto_ficha or 0) or float(e.pendiente_venta or 0)
    if e.medio_chat == 'mixto' and e.monto_moto_chat:
        return round(base - float(e.monto_moto_chat), 2)
    return base


def por_foto(c, e):
    """Lee la foto de pago de la entrega (captura o foto del celular del cliente a lo lejos) y la coteja con los Yapes
    recibidos por monto y código / hora del comprobante. Devuelve True si quedó asociada."""
    import yape_capturas as ycap
    b = c.execute(text("SELECT archivo_data, fecha FROM mensajes_grupo WHERE id_mensaje=:i"), {'i': e.foto_pago}).fetchone()
    if not b or not b.archivo_data or not ycap.es_imagen(bytes(b.archivo_data)):
        return False
    try:
        lect = ycap.leer(bytes(b.archivo_data))
    except Exception as ex:
        print(f'[yape] no se pudo leer la foto {e.foto_pago}: {ex}')
        return False
    if not lect.get('es_pago') or lect.get('a_nuestro_yape') is False:
        return False
    y = ycap.buscar_yape(c, lect, {'fecha': b.fecha, 'id_cliente': e.id_cliente})
    if not y or y['uso'] or y['cobrado']:
        return False
    c.execute(text("UPDATE yape_pagos SET uso=:u, usado_en=NOW() WHERE id_wp=:i"),
              {'u': f'eservice {e.telefono} {e.dia}', 'i': y['id_wp']})
    c.execute(text("UPDATE eservice_entregas SET yape_id=:y WHERE telefono=:t AND dia=:d"),
              {'y': y['id_wp'], 't': e.telefono, 'd': e.dia})
    print(f"[yape] foto {e.foto_pago} de {e.cliente} → Yape #{y['id_wp']} ({y['_por']})")
    return True


def conciliar():
    asegurar_tablas()
    hechos = 0
    with engine.begin() as c:
        # 1) entregas «pago a tienda» (chat o cuadre) sin Yape confirmado
        es = c.execute(text("""SELECT e.*, cl.nombre AS nom_cli, cl.nombre_corto FROM eservice_entregas e
            LEFT JOIN clientes cl USING (id_cliente)
            WHERE e.yape_id IS NULL AND e.dia >= CURRENT_DATE - 7
              AND (e.medio_chat IN ('tienda', 'mixto') OR e.cuadre_medio ILIKE '%prove%' OR e.cuadre_medio ILIKE '%tienda%')""")).fetchall()
        for e in es:
            monto = monto_tienda(e)
            if monto <= 0:
                continue
            if e.foto_pago and por_foto(c, e):
                hechos += 1
                continue
            cands = candidatos(c, monto, e.fecha - dt.timedelta(hours=6), e.fecha + dt.timedelta(hours=6))
            p = elegir(cands, e.cliente, e.nom_cli, e.nombre_corto)
            if p:
                c.execute(text("UPDATE yape_pagos SET uso=:u, usado_en=NOW() WHERE id_wp=:i"),
                          {'u': f'eservice {e.telefono} {e.dia}', 'i': p.id_wp})
                c.execute(text("UPDATE eservice_entregas SET yape_id=:y WHERE telefono=:t AND dia=:d"),
                          {'y': p.id_wp, 't': e.telefono, 'd': e.dia})
                hechos += 1
        # 1b) fotos de pago del grupo aunque el chat no diga «pago a tienda» (foto del Yape del cliente a lo lejos)
        otras = c.execute(text("""SELECT e.* FROM eservice_entregas e WHERE e.yape_id IS NULL AND e.foto_pago IS NOT NULL
            AND e.dia >= GREATEST(CURRENT_DATE - 7, DATE '2026-12-16')
            AND NOT (COALESCE(e.medio_chat, '') IN ('tienda', 'mixto') OR e.cuadre_medio ILIKE '%prove%' OR e.cuadre_medio ILIKE '%tienda%')""")).fetchall()
        for e in otras:
            if por_foto(c, e):
                hechos += 1
        # 2) abonos de E-service (captura en el grupo): el Yape suele llegar antes que la captura
        abonos = c.execute(text("""SELECT * FROM eservice_pagos WHERE sentido='nos_abonan' AND duplicado_de IS NULL
            AND yape_id IS NULL AND fecha_msg > NOW() - INTERVAL '7 days'""")).fetchall()
        for a in abonos:
            cands = candidatos(c, a.monto, a.fecha_msg - dt.timedelta(hours=12), a.fecha_msg + dt.timedelta(hours=2))
            p = elegir(cands, 'Ivan Alarco E-service')
            if p:
                c.execute(text("UPDATE yape_pagos SET uso=:u, usado_en=NOW() WHERE id_wp=:i"),
                          {'u': f'abono eservice {a.id_mensaje}', 'i': p.id_wp})
                c.execute(text("UPDATE eservice_pagos SET yape_id=:y WHERE id_mensaje=:i"), {'y': p.id_wp, 'i': a.id_mensaje})
                hechos += 1
    return hechos


def fijar_token():
    """Genera la clave del celular, la guarda en .env (YAPE_TOKEN) y la fija en la web."""
    token = os.getenv('YAPE_TOKEN') or secrets.token_urlsafe(24)
    r = requests.post(f'{WEB}/wp-json/km/v1/yape/token', json={'token': token}, auth=AUTH, timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f'web respondió {r.status_code}: {r.text[:200]}')
    if not os.getenv('YAPE_TOKEN'):
        with open(os.path.join(RAIZ, '.env'), 'a') as f:
            f.write(f'\nYAPE_TOKEN={token}\n')
    return token


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--token', action='store_true')
    ap.add_argument('--ultimos', action='store_true')
    a = ap.parse_args()
    if a.token:
        t = fijar_token()
        print(f'URL para MacroDroid:\n{WEB}/wp-json/km/v1/yape?token={t}')
    elif a.ultimos:
        asegurar_tablas()
        with engine.connect() as c:
            for r in c.execute(text("SELECT * FROM yape_pagos ORDER BY recibido DESC LIMIT 20")):
                print(r.recibido, r.es_pago, r.nombre, r.monto, r.codigo, r.uso, r.fuentes, f'= #{r.duplicado_de}' if r.duplicado_de else f'¿= #{r.duda_de}?' if r.duda_de else '', '|', texto_de(r.cuerpo)[:100])
    else:
        print('nuevas:', traer(), '| conciliadas:', conciliar())
