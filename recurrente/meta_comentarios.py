"""💬 Comentarios de Facebook/Instagram: responde preguntas de precio/info, oculta spam y avisa el resto.

El bot de marketing (Tarea 3B) llama a `revisar()` en cada pasada (cada 30 min). Revisa los posts de
los últimos `dias_posts` días de las 3 páginas y sus Instagram, y procesa cada comentario una sola vez
(tabla meta_comentarios).

  • spam   ("send me this post", "can we repost", enlaces, promos…) → se oculta.
  • pregunta (precio, costo, info, envío, medida…)                  → respuesta pública con precio y WhatsApp.
  • otro                                                             → aviso por WhatsApp para responder a mano.

Config en ajustes → 'meta_comentarios' (JSON): activo, dias_posts, max_respuestas, y los WhatsApp de
contacto por cuenta (wa_lentes, wa_pelucas, wa_general; solo dígitos con 51). No van en el código.
"""
import datetime
import json
import re
import unicodedata

import requests
from sqlalchemy import text

from recurrente import meta_publicar as mp

G = mp.GRAPH
CLAVE = 'meta_comentarios'
DEFECTO = {'activo': True, 'dias_posts': 14, 'max_respuestas': 10, 'ocultar_spam': True,
           'wa_lentes': '', 'wa_pelucas': '', 'wa_general': ''}

SPAM = [r'send (me |us )?(this|the) post', r'\brepost', r'\bdm\b', r'send .*dm', r'\bcollab', r'promot', r'\bpromo\b.*(page|account)',
        r'https?://', r'www\.', r'\bfollow (me|back|us)', r'crypto', r'bitcoin', r'\bforex\b', r'earn \$', r'whatsapp me',
        r'ambassador', r'brand deal', r'can we (feature|share)', r'share (this|it) with me']
PREGUNTA = [r'precio', r'cost', r'cuant', r'valor', r'\binfo', r'informacion', r'disponib', r'\bstock\b', r'medida',
            r'graduac', r'envio', r'delivery', r'tienda', r'donde', r'ubicac', r'como (compro|pido|adquiero)', r'me interesa',
            r'\bpv\b', r'\bmd\b', r'\binbox\b', r'\bprecios?\b', r'cuanto', r'\bs/\s*\?', r'whatsapp', r'numero', r'\bwsp\b',
            r'quiero', r'lo tienen', r'tienen (en|de)', r'hay en']


def _norm(t):
    t = unicodedata.normalize('NFKD', (t or '').lower())
    return ''.join(c for c in t if not unicodedata.combining(c))


def clasificar(texto):
    t = _norm(texto)
    if any(re.search(p, t) for p in SPAM):
        return 'spam'
    if any(re.search(p, t) for p in PREGUNTA):
        return 'pregunta'
    return 'otro'


def config(conn):
    v = conn.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {'k': CLAVE}).scalar()
    d = dict(DEFECTO)
    if v:
        try:
            d.update(json.loads(v))
        except Exception:
            pass
    return d


def asegurar_tabla(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS meta_comentarios (
        id SERIAL PRIMARY KEY,
        comment_id TEXT NOT NULL UNIQUE,
        red TEXT NOT NULL,
        cuenta TEXT NOT NULL,
        post_id TEXT NOT NULL,
        autor TEXT,
        texto TEXT,
        fecha TIMESTAMP,
        clase TEXT,
        accion TEXT,            -- respondido | oculto | aviso | previo | error
        respuesta TEXT,
        procesado TIMESTAMP DEFAULT NOW())"""))


def _fecha(s):
    return datetime.datetime.strptime(s[:19], '%Y-%m-%dT%H:%M:%S') - datetime.timedelta(hours=5)


def comentarios_recientes(cuenta, dias):
    """[(red, post_id, comment_id, autor, texto, fecha_lima, ya_respondido)]"""
    c = mp._cuenta(cuenta)
    desde = int((datetime.datetime.now() - datetime.timedelta(days=dias)).timestamp())
    out = []
    r = requests.get(f"{G}/{c['ig_id']}/media", timeout=60, params={
        'fields': 'id,timestamp,comments_count,comments.limit(50){id,text,username,timestamp,hidden,replies{username}}',
        'since': desde, 'limit': 50, 'access_token': c['token']}).json()
    if 'error' in r:
        raise mp.MetaError(r['error'].get('message'))
    propio = None
    for m in r.get('data', []):
        for cm in (m.get('comments') or {}).get('data', []):
            if cm.get('hidden'):
                continue
            if propio is None:
                propio = requests.get(f"{G}/{c['ig_id']}", params={'fields': 'username', 'access_token': c['token']},
                                      timeout=30).json().get('username')
            if cm.get('username') == propio:
                continue
            resp = any(x.get('username') == propio for x in (cm.get('replies') or {}).get('data', []))
            out.append(('instagram', m['id'], cm['id'], cm.get('username'), cm.get('text', ''), _fecha(cm['timestamp']), resp))
    r = requests.get(f"{G}/{c['page_id']}/posts", timeout=60, params={
        'fields': 'id,created_time,comments.limit(50).filter(toplevel){id,message,from,created_time,is_hidden,comments.limit(20){from}}',
        'since': desde, 'limit': 50, 'access_token': c['token']}).json()
    if 'error' in r:
        raise mp.MetaError(r['error'].get('message'))
    for p in r.get('data', []):
        for cm in (p.get('comments') or {}).get('data', []):
            if cm.get('is_hidden') or (cm.get('from') or {}).get('id') == c['page_id']:
                continue
            resp = any((x.get('from') or {}).get('id') == c['page_id'] for x in (cm.get('comments') or {}).get('data', []))
            out.append(('facebook', p['id'], cm['id'], (cm.get('from') or {}).get('name'), cm.get('message', ''),
                        _fecha(cm['created_time']), resp))
    return out


def _producto_del_post(conn, post_id):
    fila = conn.execute(text("""SELECT mp.tipo, mp.sku, mp.subcategoria, p.nombre, v.precio, COALESCE(v.stock_interno, 0) AS stock
        FROM meta_posts mp LEFT JOIN Variantes v ON v.sku = mp.sku LEFT JOIN Productos p ON p.id_producto = v.id_producto
        WHERE mp.post_id = :p OR mp.post_id LIKE :pp LIMIT 1"""), {'p': post_id, 'pp': f'%\\_{post_id}'}).fetchone()
    return fila


def redactar(conn, cfg, red, cuenta, post_id, autor):
    wa = (cfg.get(f'wa_{cuenta}') or cfg.get('wa_general') or '').strip()
    contacto = f'Escríbenos por WhatsApp 👉 wa.me/{wa}' if wa else 'Escríbenos por mensaje directo'
    saludo = f'¡Hola @{autor}! 😊' if red == 'instagram' and autor else '¡Hola! 😊'
    prod = _producto_del_post(conn, post_id)
    if prod and prod.tipo == 'foto' and prod.precio:
        precio = f'S/{float(prod.precio):.0f}'
        if prod.stock > 0:
            return f'{saludo} {prod.nombre or "Este modelo"} está a {precio}. Hacemos envíos a todo el Perú 🇵🇪 {contacto} y te lo separamos 💜'
        return f'{saludo} {prod.nombre or "Este modelo"} está a {precio}. {contacto} y te confirmamos disponibilidad 💜'
    return f'{saludo} Te pasamos precios y modelos disponibles al instante. {contacto} 💜 Envíos a todo el Perú 🇵🇪'


def _responder(red, cuenta, comment_id, mensaje):
    tok = mp._cuenta(cuenta)['token']
    url = f'{G}/{comment_id}/replies' if red == 'instagram' else f'{G}/{comment_id}/comments'
    return mp._resp(requests.post(url, data={'message': mensaje, 'access_token': tok}, timeout=60)).get('id')


def _ocultar(red, cuenta, comment_id):
    tok = mp._cuenta(cuenta)['token']
    data = {'hide': 'true'} if red == 'instagram' else {'is_hidden': 'true'}
    mp._resp(requests.post(f'{G}/{comment_id}', data={**data, 'access_token': tok}, timeout=60))


def revisar(engine, log=print, avisar=None, primera_vez_horas=72, dias=None):
    with engine.begin() as conn:
        asegurar_tabla(conn)
        cfg = config(conn)
        vistos = {r[0] for r in conn.execute(text("SELECT comment_id FROM meta_comentarios"))}
        primera = not vistos
    if not cfg.get('activo'):
        log('💬 Comentarios: desactivado.')
        return
    nuevos = []
    for cuenta in ('lentes', 'pelucas', 'general'):
        try:
            nuevos += [(cuenta, *x) for x in comentarios_recientes(cuenta, int(dias or cfg['dias_posts'])) if x[2] not in vistos]
        except Exception as e:
            log(f'💬 ⚠️ No se pudieron leer los comentarios de {cuenta}: {e}')
    if not nuevos:
        log('💬 Comentarios: nada nuevo.')
        return
    limite_previo = datetime.datetime.now() - datetime.timedelta(hours=primera_vez_horas)
    respondidos, avisos = 0, []
    for cuenta, red, post_id, cid, autor, texto, fecha, ya_resp in sorted(nuevos, key=lambda x: x[6]):
        clase = clasificar(texto)
        accion, respuesta = None, None
        try:
            if primera and fecha < limite_previo and clase != 'spam':
                accion = 'previo'        # primera pasada: no responder comentarios viejos
            elif ya_resp:
                accion = 'previo'
            elif clase == 'spam':
                if cfg.get('ocultar_spam'):
                    _ocultar(red, cuenta, cid)
                    accion = 'oculto'
                else:
                    accion = 'ignorado'
            elif clase == 'pregunta' and respondidos < int(cfg['max_respuestas']):
                with engine.connect() as conn:
                    respuesta = redactar(conn, cfg, red, cuenta, post_id, autor)
                _responder(red, cuenta, cid, respuesta)
                respondidos += 1
                accion = 'respondido'
            else:
                accion = 'aviso'
                avisos.append(f'• {red} {cuenta} — {autor or "alguien"}: «{texto[:120]}»')
        except Exception as e:
            accion, respuesta = 'error', str(e)[:300]
            avisos.append(f'• ⚠️ {red} {cuenta} — no se pudo procesar «{texto[:80]}»: {respuesta[:150]}')
        with engine.begin() as conn:
            conn.execute(text("""INSERT INTO meta_comentarios (comment_id, red, cuenta, post_id, autor, texto, fecha, clase, accion, respuesta)
                VALUES (:c, :r, :cu, :p, :a, :t, :f, :cl, :ac, :re) ON CONFLICT (comment_id) DO NOTHING"""),
                         {'c': cid, 'r': red, 'cu': cuenta, 'p': post_id, 'a': autor, 't': texto, 'f': fecha, 'cl': clase,
                          'ac': accion, 're': respuesta})
        log(f'💬 {red} {cuenta} [{clase} → {accion}] {autor}: {texto[:60]!r}')
    if avisos and avisar:
        avisar('💬 *Comentarios nuevos para responder a mano:*\n' + '\n'.join(avisos[:15]))
