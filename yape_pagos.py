"""💜 Pagos Yape del 986 203 398 leídos de las notificaciones del celular (pedido del usuario el 16-dic-2026).

Android + MacroDroid reenvía cada notificación de Yape a kmlentes.pe (snippet «KM: notificaciones Yape»,
POST /wp-json/km/v1/yape?token=…). Aquí se traen (GET con la contraseña de aplicación), se lee nombre, monto
y código de seguridad → tabla yape_pagos, y se concilian:
  • Entregas E-service «pago a tienda»: el Yape del cliente confirma el cobro → eservice.py puede cerrar el pedido.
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

import requests
from dotenv import load_dotenv
from sqlalchemy import text

from database import engine

RAIZ = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(RAIZ, '.env'))
WEB = os.getenv('WOO_URL', 'https://kmlentes.pe').rstrip('/')
AUTH = (os.getenv('WP_USER'), os.getenv('WP_APP_PASSWORD'))


def asegurar_tablas():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS yape_pagos (
            id_wp BIGINT PRIMARY KEY, recibido TIMESTAMP, cuerpo TEXT, es_pago BOOLEAN, nombre TEXT, monto NUMERIC,
            codigo TEXT, uso TEXT, usado_en TIMESTAMP, creado TIMESTAMP DEFAULT NOW())"""))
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


def traer():
    """Trae de la web las notificaciones nuevas. Devuelve cuántas llegaron."""
    asegurar_tablas()
    with engine.connect() as c:
        desde = c.execute(text("SELECT COALESCE(MAX(id_wp), 0) FROM yape_pagos")).scalar()
    r = requests.get(f'{WEB}/wp-json/km/v1/yape', params={'desde': desde, '_': dt.datetime.now().timestamp()},
                     auth=AUTH, timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f'web respondió {r.status_code}: {r.text[:200]}')
    filas = r.json()
    with engine.begin() as c:
        for f in filas:
            d = leer(f['cuerpo'])
            c.execute(text("""INSERT INTO yape_pagos (id_wp, recibido, cuerpo, es_pago, nombre, monto, codigo)
                VALUES (:i, :r, :c, :e, :n, :m, :cod) ON CONFLICT (id_wp) DO NOTHING"""),
                {'i': int(f['id']), 'r': f['recibido'], 'c': f['cuerpo'], 'e': d['es_pago'], 'n': d['nombre'],
                 'm': d['monto'], 'cod': d['codigo']})
    return len(filas)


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
            for r in c.execute(text("SELECT * FROM yape_pagos ORDER BY id_wp DESC LIMIT 20")):
                print(r.recibido, r.es_pago, r.nombre, r.monto, r.codigo, r.uso, '|', texto_de(r.cuerpo)[:100])
    else:
        print('nuevas:', traer(), '| conciliadas:', conciliar())
