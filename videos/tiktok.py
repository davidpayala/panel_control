"""🎵 TikTok (Content Posting API, modo borrador / bandeja).

La app «KM Lentes Panel» está en Sandbox: sube los videos a la BANDEJA de @km.lentes y la persona
los publica desde la app de TikTok (ahí elige texto, sonido y privacidad). La API de borradores no
acepta texto, así que el texto sugerido se manda por WhatsApp al encargado para copiarlo.

Plan diario (recurrente/videos_diarios.py): video «tiktok_naturales» en la mañana y
«tiktok_fantasia» en la tarde. El bot de marketing (Tarea 2C) llama a `enviar_pendientes()`.

Claves: .env (TIKTOK_CLIENT_KEY, TIKTOK_CLIENT_SECRET, TIKTOK_REDIRECT_URI).
Tokens: ~/tiktok/tokens.json (access 24 h, se renueva solo con el refresh de 365 días).
"""
import datetime
import json
import os
import re
import secrets
import time
import urllib.parse
from zoneinfo import ZoneInfo

import requests
from sqlalchemy import text

LIMA = ZoneInfo('America/Lima')
API = 'https://open.tiktokapis.com/v2'
DIR = os.path.expanduser('~/tiktok')
TOKENS = os.path.join(DIR, 'tokens.json')
ESTADO_OAUTH = os.path.join(DIR, 'oauth_state.json')
SCOPES = 'user.info.basic,user.info.stats,video.list,video.upload,video.publish'
CLAVE = 'videos_auto'

CASOS_TIKTOK = {'tiktok_naturales': 'Naturales (mañana)', 'tiktok_fantasia': 'Fantasía (tarde)'}
DEFECTO_TIKTOK = {
    'tiktok_activo': True,
    'tiktok_hora_naturales': '09:00',
    'tiktok_hora_fantasia': '16:00',
    'tiktok_aviso_tel': '',           # se configura en el panel (no va en el código)
    # Palabras que la gente busca dentro de TikTok (pupilentes, lentes de contacto de color, Lima/Perú). Sin
    # WhatsApp, teléfono ni enlaces a la web (25-dic-2026); el cliente pide por el número (#n) que lleva cada lente.
    'tiktok_texto_naturales': ('✨ Lentes de contacto de color naturales (pupilentes) que sí parecen tus ojos 👀 '
                               '¿Cuál te queda mejor? Comenta su número 👇\n'
                               '💬 Escríbenos y pide el tuyo por su número. '
                               'Envío gratis* a todo el Perú 🇵🇪 (*según cobertura)\n'
                               '#lentesdecontacto #pupilentes #lentesdecolor #lentesnaturales #kmlentes #lima #peru #maquillaje #ojos'),
    'tiktok_texto_fantasia': ('🔥 Lentes de contacto de fantasía (pupilentes) para cosplay, fiestas y looks únicos 😈 '
                              '¿Cuál te atreves a usar? Comenta su número 👇\n'
                              '💬 Escríbenos y pide el tuyo por su número. '
                              'Envío gratis* a todo el Perú 🇵🇪 (*según cobertura)\n'
                              '#lentesdecontacto #pupilentes #lentesdefantasia #cosplay #anime #kmlentes #lima #peru #makeup'),
}


# ---------------------------------------------------------------- configuración / tablas
def config(conn):
    v = conn.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {'k': CLAVE}).scalar()
    d = dict(DEFECTO_TIKTOK)
    if v:
        try:
            d.update(json.loads(v))
        except Exception:
            pass
    return d


def config_desde(cfg_videos):
    """Mezcla los valores por defecto de TikTok con la config ya leída de videos_auto."""
    return {**DEFECTO_TIKTOK, **(cfg_videos or {})}


def asegurar_tabla(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS tiktok_publicaciones (
        id SERIAL PRIMARY KEY,
        fecha DATE NOT NULL,
        id_video INTEGER NOT NULL UNIQUE,
        programado TIMESTAMP NOT NULL,
        enviado TIMESTAMP,
        publish_id TEXT,
        estado TEXT,
        intentos INTEGER DEFAULT 0,
        resultado TEXT)"""))
    conn.execute(text("ALTER TABLE tiktok_publicaciones ADD COLUMN IF NOT EXISTS avisado TIMESTAMP"))


# ---------------------------------------------------------------- OAuth / tokens
def _cred():
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env'))
    return os.getenv('TIKTOK_CLIENT_KEY'), os.getenv('TIKTOK_CLIENT_SECRET'), os.getenv('TIKTOK_REDIRECT_URI')


def _guardar_tokens(j):
    os.makedirs(DIR, mode=0o700, exist_ok=True)
    j['obtenido'] = int(time.time())
    with open(TOKENS, 'w') as f:
        json.dump(j, f)
    os.chmod(TOKENS, 0o600)


def enlace_autorizacion():
    key, _, redirect = _cred()
    estado = secrets.token_urlsafe(16)
    os.makedirs(DIR, mode=0o700, exist_ok=True)
    with open(ESTADO_OAUTH, 'w') as f:
        json.dump({'state': estado, 'creado': int(time.time())}, f)
    q = {'client_key': key, 'scope': SCOPES, 'response_type': 'code', 'redirect_uri': redirect, 'state': estado}
    return 'https://www.tiktok.com/v2/auth/authorize/?' + urllib.parse.urlencode(q, safe=',:/')


def canjear_url(url_callback):
    """Recibe la dirección completa a la que TikTok redirigió (…/tiktok-callback/?code=…&state=…)."""
    key, secret, redirect = _cred()
    q = urllib.parse.parse_qs(urllib.parse.urlparse(url_callback.strip()).query)
    if 'error' in q:
        raise RuntimeError(f"TikTok devolvió error: {q.get('error_description', q['error'])[0]}")
    if 'code' not in q:
        raise RuntimeError('La dirección no trae el código (?code=…). Copia la dirección completa.')
    try:
        esperado = json.load(open(ESTADO_OAUTH)).get('state')
    except Exception:
        esperado = None
    if esperado and q.get('state', [''])[0] != esperado:
        raise RuntimeError('El enlace no corresponde al último generado. Genera uno nuevo y vuelve a intentar.')
    r = requests.post(f'{API}/oauth/token/', data={'client_key': key, 'client_secret': secret, 'code': q['code'][0],
                      'grant_type': 'authorization_code', 'redirect_uri': redirect},
                      headers={'Content-Type': 'application/x-www-form-urlencoded'}, timeout=30)
    j = r.json()
    if 'access_token' not in j:
        raise RuntimeError(f"No se pudo conectar: {j.get('error_description') or j}")
    _guardar_tokens(j)
    try:
        os.remove(ESTADO_OAUTH)
    except OSError:
        pass
    return j


def token():
    """Access token vigente (lo renueva si le queda menos de 1 h)."""
    try:
        t = json.load(open(TOKENS))
    except FileNotFoundError:
        raise RuntimeError('TikTok no está conectado (Campañas → TikTok → Conectar).')
    if time.time() < t['obtenido'] + t['expires_in'] - 3600:
        return t['access_token']
    key, secret, _ = _cred()
    r = requests.post(f'{API}/oauth/token/', data={'client_key': key, 'client_secret': secret, 'grant_type': 'refresh_token',
                      'refresh_token': t['refresh_token']}, headers={'Content-Type': 'application/x-www-form-urlencoded'}, timeout=30)
    j = r.json()
    if 'access_token' not in j:
        raise RuntimeError(f"No se pudo renovar el acceso a TikTok (reconecta la cuenta): {j.get('error_description') or j}")
    _guardar_tokens(j)
    return j['access_token']


def conectado():
    return os.path.exists(TOKENS)


def info_tokens():
    try:
        t = json.load(open(TOKENS))
        return {'refresh_vence': datetime.datetime.fromtimestamp(t['obtenido'] + t.get('refresh_expires_in', 0), LIMA),
                'scope': t.get('scope', '')}
    except Exception:
        return None


def _h():
    return {'Authorization': f'Bearer {token()}', 'Content-Type': 'application/json; charset=UTF-8'}


def cuenta():
    r = requests.post(f'{API}/post/publish/creator_info/query/', headers=_h(), timeout=30).json()
    if r.get('error', {}).get('code') not in (None, 'ok'):
        raise RuntimeError(r['error'].get('message') or r['error']['code'])
    return r['data']


def desconectar():
    try:
        t = json.load(open(TOKENS))
        key, secret, _ = _cred()
        requests.post(f'{API}/oauth/revoke/', data={'client_key': key, 'client_secret': secret, 'token': t['access_token']},
                      headers={'Content-Type': 'application/x-www-form-urlencoded'}, timeout=30)
    except Exception:
        pass
    try:
        os.remove(TOKENS)
    except OSError:
        pass


# ---------------------------------------------------------------- subida a la bandeja
def subir_borrador(ruta):
    """Sube el video a la bandeja (borradores) de la cuenta. Devuelve publish_id."""
    size = os.path.getsize(ruta)
    r = requests.post(f'{API}/post/publish/inbox/video/init/', headers=_h(), timeout=60,
                      json={'source_info': {'source': 'FILE_UPLOAD', 'video_size': size, 'chunk_size': size,
                                            'total_chunk_count': 1}}).json()
    if r.get('error', {}).get('code') != 'ok':
        raise RuntimeError(f"init: {r.get('error')}")
    d = r['data']
    with open(ruta, 'rb') as f:
        u = requests.put(d['upload_url'], data=f.read(), timeout=300,
                         headers={'Content-Type': 'video/mp4', 'Content-Length': str(size), 'Content-Range': f'bytes 0-{size - 1}/{size}'})
    if u.status_code not in (200, 201):
        raise RuntimeError(f'subida: HTTP {u.status_code} {u.text[:150]}')
    return d['publish_id']


def estado_publicacion(publish_id):
    r = requests.post(f'{API}/post/publish/status/fetch/', headers=_h(), json={'publish_id': publish_id}, timeout=30).json()
    d = r.get('data', {})
    return d.get('status'), d.get('fail_reason', '')


def esperar_estado(publish_id, segundos=60):
    st, fr = None, ''
    for _ in range(max(1, segundos // 5)):
        time.sleep(5)
        st, fr = estado_publicacion(publish_id)
        if st in ('SEND_TO_USER_INBOX', 'PUBLISH_COMPLETE', 'FAILED'):
            break
    return st, fr


# ---------------------------------------------------------------- plan y envío
def _hm(s, fecha):
    h, m = (int(x) for x in str(s).split(':')[:2])
    return datetime.datetime.combine(fecha, datetime.time(h, m))


def planificar(conn, fecha, videos, cfg=None):
    """videos: {caso: id_video}. Programa cada caso TikTok a su hora."""
    asegurar_tabla(conn)
    cfg = cfg or config(conn)
    plan = []
    if not cfg.get('tiktok_activo'):
        return plan
    for caso, id_video in videos.items():
        hora = cfg['tiktok_hora_naturales'] if caso == 'tiktok_naturales' else cfg['tiktok_hora_fantasia']
        p = _hm(hora, fecha)
        conn.execute(text("""INSERT INTO tiktok_publicaciones (fecha, id_video, programado) VALUES (:f, :v, :p)
            ON CONFLICT (id_video) DO UPDATE SET programado = EXCLUDED.programado
            WHERE tiktok_publicaciones.enviado IS NULL"""), {'f': fecha, 'v': id_video, 'p': p})
        plan.append((caso, id_video, p))
    return plan


# TikTok penaliza pedir que la gente se vaya a otra plataforma: nada de WhatsApp, teléfonos ni la web (25-dic-2026).
_PROHIBIDO = re.compile(r'kmlentes\.pe|https?://|link en (?:el|mi|nuestro) perfil|whats?\s*app|wh?ats+ap+|\bw(?:sp|pp|asap|sap)\b|wa\.me|(?<!\d)9\d{2}[\s.-]?\d{3}[\s.-]?\d{3}(?!\d)', re.I)
AVISO_PROHIBIDO = ('El texto de TikTok no puede mencionar WhatsApp ni llevar un teléfono o la página web (TikTok lo penaliza). '
                   'Usa «escríbenos» o similar.')


def pide_otra_plataforma(texto_post):
    """True si el texto menciona WhatsApp o lleva un celular o un enlace."""
    return bool(_PROHIBIDO.search(texto_post or ''))


def texto_sugerido(cfg, caso):
    clave = 'tiktok_texto_naturales' if caso == 'tiktok_naturales' else 'tiktok_texto_fantasia'
    t = cfg.get(clave, '')
    return DEFECTO_TIKTOK[clave] if pide_otra_plataforma(t) else t


GRUPO_AVISOS = '120363432968698149@g.us'   # grupo WhatsApp «Redes sociales» (TikTok + FB/IG, 17-dic-2026); el teléfono del panel queda de respaldo


def avisar_grupo(cfg, texto):
    """Aviso al grupo «Redes sociales» (línea LENTES); si no se puede, al WhatsApp configurado en el panel.
    También lo usan los avisos de Facebook/Instagram (bot_marketing, meta_metricas, meta_mensajes)."""
    import grupos_wsp
    return grupos_wsp.enviar_a_grupo(GRUPO_AVISOS, texto, 'default', (cfg.get('tiktok_aviso_tel') or '').strip() or None)


def avisar(cfg, caso, texto_post):
    try:
        nombre = 'naturales' if caso == 'tiktok_naturales' else 'fantasía'
        msg = (f"🎵 *TikTok:* ya está en tu bandeja el video de lentes {nombre}.\n"
               "Ábrelo en TikTok (notificaciones o borradores), pega este texto y publícalo 👇")
        if avisar_grupo(cfg, msg):
            time.sleep(1)
            avisar_grupo(cfg, texto_post)   # aparte, para copiarlo fácil
    except Exception as e:
        print('aviso WhatsApp TikTok falló:', e)


def enviar_pendientes(engine, log=print, max_intentos=3):
    ahora = datetime.datetime.now(LIMA).replace(tzinfo=None)
    with engine.begin() as conn:
        asegurar_tabla(conn)
        cfg = config(conn)
        if not cfg.get('tiktok_activo'):
            log('🎵 TikTok: desactivado en el panel.')
            return 0
    if conectado():
        revisar_en_proceso(engine, log)
    with engine.connect() as conn:
        filas = conn.execute(text("""
            SELECT t.id, t.programado, v.archivo, v.caso FROM tiktok_publicaciones t
            JOIN videos_generados v ON v.id = t.id_video
            WHERE t.fecha = :hoy AND t.enviado IS NULL AND t.programado <= :ahora AND t.intentos < :mx
            ORDER BY t.programado"""), {'hoy': ahora.date(), 'ahora': ahora, 'mx': max_intentos}).fetchall()
    if not filas:
        log('🎵 TikTok: nada pendiente por ahora.')
        return 0
    if not conectado():
        log('🎵 TikTok: la cuenta no está conectada.')
        return 0
    hechos = 0
    for f in filas:
        try:
            pid = subir_borrador(f.archivo)
            st, fr = esperar_estado(pid)
            ok = st not in ('FAILED', None)
            res = f'{st} {fr}'.strip()
        except Exception as e:
            ok, pid, st, res = False, None, None, str(e)[:300]
        with engine.begin() as conn:
            if ok:
                conn.execute(text("""UPDATE tiktok_publicaciones SET enviado = :t, publish_id = :p, estado = :s,
                    intentos = intentos + 1, resultado = :r WHERE id = :i"""),
                             {'t': datetime.datetime.now(LIMA).replace(tzinfo=None), 'p': pid, 's': st, 'r': res, 'i': f.id})
            else:
                conn.execute(text("UPDATE tiktok_publicaciones SET intentos = intentos + 1, resultado = :r WHERE id = :i"),
                             {'r': res, 'i': f.id})
        if ok:
            hechos += 1
            if st == 'SEND_TO_USER_INBOX':
                log(f'🎵 ✅ TikTok: video «{f.caso}» ya está en la bandeja de borradores.')
                _avisar_y_marcar(engine, cfg, f.id, f.caso)
            else:
                log(f'🎵 ⏳ TikTok: video «{f.caso}» subido, TikTok aún lo procesa ({st}); se avisará cuando llegue a la bandeja.')
        else:
            log(f'🎵 ❌ TikTok: no se pudo enviar «{f.caso}»: {res}')
            with engine.connect() as conn:
                n = conn.execute(text("SELECT intentos FROM tiktok_publicaciones WHERE id = :i"), {'i': f.id}).scalar()
            if n is not None and n >= max_intentos:
                avisar_grupo(cfg, f"⚠️ *TikTok:* no pude dejar en tu bandeja el video de lentes "
                                  f"{'naturales' if f.caso == 'tiktok_naturales' else 'fantasía'} de hoy "
                                  f"(lo intenté {n} veces). Motivo: {res[:200]}")
    return hechos


def _avisar_y_marcar(engine, cfg, id_pub, caso):
    """El WhatsApp sale SOLO cuando TikTok confirma que el video llegó a la bandeja de borradores."""
    avisar(cfg, caso, texto_sugerido(cfg, caso))
    with engine.begin() as conn:
        conn.execute(text("UPDATE tiktok_publicaciones SET avisado = :t, estado = 'SEND_TO_USER_INBOX' WHERE id = :i"),
                     {'t': datetime.datetime.now(LIMA).replace(tzinfo=None), 'i': id_pub})


def revisar_en_proceso(engine, log=print):
    """Videos ya subidos que TikTok seguía procesando: avisa cuando llegan a la bandeja o los reintenta si fallaron."""
    hoy = datetime.datetime.now(LIMA).date()
    with engine.connect() as conn:
        cfg = config(conn)
        filas = conn.execute(text("""SELECT t.id, t.publish_id, v.caso FROM tiktok_publicaciones t
            JOIN videos_generados v ON v.id = t.id_video
            WHERE t.fecha = :h AND t.enviado IS NOT NULL AND t.avisado IS NULL AND t.publish_id IS NOT NULL"""),
                             {'h': hoy}).fetchall()
    for f in filas:
        try:
            st, fr = estado_publicacion(f.publish_id)
        except Exception as e:
            log(f'🎵 TikTok: no se pudo consultar «{f.caso}»: {e}')
            continue
        if st == 'SEND_TO_USER_INBOX':
            log(f'🎵 ✅ TikTok: «{f.caso}» ya llegó a la bandeja; enviando aviso por WhatsApp.')
            _avisar_y_marcar(engine, cfg, f.id, f.caso)
        elif st == 'FAILED':
            log(f'🎵 ❌ TikTok: «{f.caso}» falló al procesarse ({fr}); se reintentará.')
            with engine.begin() as conn:
                conn.execute(text("UPDATE tiktok_publicaciones SET enviado = NULL, publish_id = NULL, estado = 'FAILED', "
                                  "resultado = :r WHERE id = :i"), {'r': f'FAILED {fr}', 'i': f.id})
