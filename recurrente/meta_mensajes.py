"""📩 Mensajes directos de Messenger e Instagram sin responder → aviso por WhatsApp.

Cada 5 min (cron) revisa las conversaciones de las 3 páginas (y sus Instagram) actualizadas en las
últimas 24 h. Una conversación está "esperando" si el último mensaje es del cliente, o si después de
él solo hubo respuestas automáticas de Meta (bienvenida, "en breve un encargado…"). Si espera más de
`espera_min`, avisa una vez; si sigue igual tras `recordatorio_min`, recuerda una vez más.
En horario de silencio (por defecto 22:00–08:00) no avisa; lo pendiente sale al terminar el silencio.

Solo lee: no responde mensajes (eso exigiría la revisión de Meta para pages_messaging /
instagram_manage_messages con acceso avanzado).

Config en ajustes → 'meta_mensajes' (JSON): activo, espera_min, recordatorio_min, silencio, automaticos.
Uso: .venv/bin/python recurrente/meta_mensajes.py [--prueba]   (--prueba: muestra sin avisar ni guardar)
"""
import datetime
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env'))
import requests  # noqa: E402
from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402
from recurrente import meta_publicar as mp  # noqa: E402

G = mp.GRAPH
CLAVE = 'meta_mensajes'
NOMBRE = {'lentes': 'K&M Lentes', 'pelucas': 'Pelucat', 'general': 'K&M Ventas Virtuales'}
DEFECTO = {
    'activo': True,
    'espera_min': 10,
    'recordatorio_min': 180,
    'silencio': ['22:00', '08:00'],
    # La bandeja de Instagram de K&M Ventas Virtuales es tan grande que Meta corta la consulta por tiempo (2-dic-2026).
    'omitir': ['general:instagram'],
    # Inicios de mensajes automáticos de Meta Business Suite (no cuentan como respuesta de una persona).
    'automaticos': ['Buenas en breve un encargado le atenderá', '¡Qué gusto tenerte en *Pelucat',
                    '¡Hola! 👋 ¡Bienvenido/a a KM Lentes', '🌐 En el siguiente enlace podra ver los modelo',
                    'Gracias por comunicarte con K&', '¿Cómo podemos ayudarte?', 'respondió un anuncio'],
}


def log(*a):
    print(datetime.datetime.now().strftime('%H:%M:%S'), *a, flush=True)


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
    conn.execute(text("""CREATE TABLE IF NOT EXISTS meta_mensajes_avisos (
        conversacion TEXT PRIMARY KEY,
        ultimo_msg TEXT NOT NULL,
        avisos INTEGER NOT NULL DEFAULT 0,
        ultimo_aviso TIMESTAMP)"""))


def _fecha(s):
    return datetime.datetime.strptime(s[:19], '%Y-%m-%dT%H:%M:%S') - datetime.timedelta(hours=5)


def _conversaciones(c, plataforma, horas=24):
    """Lista liviana (id, fecha) y luego los últimos mensajes solo de las conversaciones recientes:
    pedir todo junto hace que Meta rechace la consulta en las bandejas grandes."""
    limite = datetime.datetime.now() - datetime.timedelta(hours=horas)
    r = requests.get(f"{G}/{c['page_id']}/conversations", timeout=60,
                     params={'platform': plataforma, 'fields': 'id,updated_time', 'limit': 25, 'access_token': c['token']}).json()
    if 'error' in r:
        raise mp.MetaError(r['error'].get('message'))
    out = []
    for conv in r.get('data', []):
        if _fecha(conv['updated_time']) < limite:
            continue
        d = requests.get(f"{G}/{conv['id']}", timeout=60, params={
            'fields': 'messages.limit(6){id,message,from,created_time}', 'access_token': c['token']}).json()
        if 'error' in d:
            raise mp.MetaError(d['error'].get('message'))
        out.append({**conv, 'messages': d.get('messages', {})})
    return out


def esperando(cfg, c, conv):
    """Devuelve (cliente, texto, fecha, id_msg) del mensaje del cliente sin respuesta humana, o None."""
    propios = {c['page_id'], c['ig_id']}
    autos = [a.lower() for a in cfg.get('automaticos', [])]
    sin_texto = None
    for m in conv.get('messages', {}).get('data', []):       # del más nuevo al más viejo
        de = m.get('from') or {}
        texto = (m.get('message') or '').strip()
        if de.get('id') in propios:
            if any(texto.lower().startswith(a) or a in texto.lower()[:80] for a in autos):
                continue                                       # respuesta automática: sigue buscando
            return None                                        # respondió una persona
        if not texto:
            # Solo foto/adjunto sin texto: casi siempre spam que llega como respuesta a anuncios (2-dic-2026).
            # Si el cliente escribió algo antes, se avisa por ese mensaje.
            sin_texto = sin_texto or m
            continue
        cliente = de.get('name') or de.get('username') or 'cliente'
        extra = ' (+ foto/adjunto)' if sin_texto else ''
        return cliente, texto + extra, _fecha((sin_texto or m)['created_time']), (sin_texto or m)['id']
    return None


def en_silencio(cfg, ahora):
    ini, fin = (datetime.time(*map(int, x.split(':'))) for x in cfg.get('silencio') or ['00:00', '00:00'])
    t = ahora.time()
    return (ini <= t or t < fin) if ini > fin else (ini <= t < fin)


def revisar(prueba=False):
    with engine.begin() as conn:
        asegurar_tabla(conn)
        cfg = config(conn)
        estado = {r.conversacion: r for r in conn.execute(text("SELECT * FROM meta_mensajes_avisos"))}
    if not cfg.get('activo'):
        return
    ahora = datetime.datetime.now()
    if en_silencio(cfg, ahora) and not prueba:
        log('🌙 Horario de silencio: no se avisa.')
        return
    pendientes = []
    for cuenta in ('lentes', 'pelucas', 'general'):
        c = mp._cuenta(cuenta)
        for plataforma in ('messenger', 'instagram'):
            if f'{cuenta}:{plataforma}' in (cfg.get('omitir') or []):
                continue
            try:
                convs = _conversaciones(c, plataforma)
            except Exception as e:
                log(f'⚠️ {cuenta} {plataforma}: {e}')
                continue
            for conv in convs:
                if _fecha(conv['updated_time']) < ahora - datetime.timedelta(hours=24):
                    continue
                e = esperando(cfg, c, conv)
                if not e:
                    continue
                cliente, texto, fecha, mid = e
                minutos = (ahora - fecha).total_seconds() / 60
                if minutos < int(cfg['espera_min']):
                    continue
                prev = estado.get(conv['id'])
                if prev and prev.ultimo_msg == mid:
                    if prev.avisos >= 2 or minutos < int(cfg['recordatorio_min']):
                        continue
                    n = prev.avisos + 1
                else:
                    n = 1
                pendientes.append((cuenta, plataforma, c['page_id'], conv['id'], cliente, texto, minutos, mid, n))
    if not pendientes:
        log('📩 Sin mensajes esperando.')
        return
    lineas = ['📩 *Mensajes esperando respuesta:*']
    for cuenta, plat, page_id, cid, cliente, texto, minutos, mid, n in pendientes:
        hace = f'{int(minutos)} min' if minutos < 120 else f'{minutos / 60:.1f} h'
        red = 'Instagram' if plat == 'instagram' else 'Messenger'
        rec = ' (recordatorio)' if n > 1 else ''
        lineas.append(f'• {red} {NOMBRE[cuenta]} — {cliente}, hace {hace}{rec}: «{texto[:100]}»')
    ids = sorted({p[2] for p in pendientes})
    lineas.append('\nResponder: ' + ' | '.join(f'https://business.facebook.com/latest/inbox/all?asset_id={i}' for i in ids))
    msg = '\n'.join(lineas)
    if prueba:
        print(msg)
        return
    from videos.estados import config as cfg_videos
    from utils import enviar_mensaje_whatsapp
    with engine.connect() as conn:
        tel = (cfg_videos(conn).get('tiktok_aviso_tel') or '').strip()
    if tel:
        enviar_mensaje_whatsapp(tel, msg, session='default')
    with engine.begin() as conn:
        for cuenta, plat, page_id, cid, cliente, texto, minutos, mid, n in pendientes:
            conn.execute(text("""INSERT INTO meta_mensajes_avisos (conversacion, ultimo_msg, avisos, ultimo_aviso)
                VALUES (:c, :m, :n, NOW()) ON CONFLICT (conversacion) DO UPDATE
                SET ultimo_msg = EXCLUDED.ultimo_msg, avisos = EXCLUDED.avisos, ultimo_aviso = NOW()"""),
                         {'c': cid, 'm': mid, 'n': n})
    log(f'📨 Aviso enviado: {len(pendientes)} conversaciones.')


if __name__ == '__main__':
    if mp.configurado():
        revisar(prueba='--prueba' in sys.argv)
