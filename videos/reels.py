"""🎞️ Reels de Facebook e Instagram con los videos diarios de TikTok (naturales y fantasía).

Plan diario (recurrente/videos_diarios.py → `planificar()`): cada video a su hora, en cada destino
de `reels_destinos` (por defecto la página e Instagram de Lentes). El bot de marketing (Tarea 2D)
llama a `publicar_pendientes()` en cada pasada. Usa las credenciales META_* (recurrente/meta_publicar.py).

Tabla reels_publicaciones: un registro por video y destino (ej. 'facebook:lentes').
"""
import datetime
import json
from zoneinfo import ZoneInfo

from sqlalchemy import text

LIMA = ZoneInfo('America/Lima')
CLAVE = 'videos_auto'
CASOS_REELS = ('tiktok_naturales', 'tiktok_fantasia')
DEFECTO_REELS = {
    'reels_activo': True,
    'reels_hora_naturales': '11:00',
    'reels_hora_fantasia': '19:00',
    'reels_destinos': ['facebook:lentes', 'instagram:lentes'],
    # El texto sale de tiktok_texto_naturales / tiktok_texto_fantasia (los mismos del panel de TikTok) + CONTACTO.
}


# El video y el texto de TikTok ya no llevan WhatsApp ni la web; en Facebook/Instagram sí se puede poner, y va en el texto.
CONTACTO = '🛒 Encuéntralos por su número en kmlentes.pe/videos\n📲 Pídelos por WhatsApp: 936 041 531'


def texto_reel(cfg, caso):
    from videos.tiktok import texto_sugerido
    lineas = texto_sugerido(cfg, caso).split('\n')
    i = next((k for k, l in enumerate(lineas) if l.lstrip().startswith('#')), len(lineas))   # antes de los hashtags
    return '\n'.join(lineas[:i] + [CONTACTO] + lineas[i:])


def config(conn):
    from videos.tiktok import DEFECTO_TIKTOK
    v = conn.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {'k': CLAVE}).scalar()
    d = {**DEFECTO_TIKTOK, **DEFECTO_REELS}
    if v:
        try:
            d.update(json.loads(v))
        except Exception:
            pass
    return d


def asegurar_tabla(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS reels_publicaciones (
        id SERIAL PRIMARY KEY,
        fecha DATE NOT NULL,
        id_video INTEGER NOT NULL,
        destino TEXT NOT NULL,
        programado TIMESTAMP NOT NULL,
        publicado TIMESTAMP,
        post_id TEXT,
        intentos INTEGER DEFAULT 0,
        resultado TEXT,
        UNIQUE (id_video, destino))"""))


def planificar(conn, fecha, videos):
    """videos: {caso: id_video}. Devuelve [(caso, id_video, destino, hora)]."""
    asegurar_tabla(conn)
    cfg = config(conn)
    if not cfg.get('reels_activo'):
        return []
    plan = []
    for caso, vid in videos.items():
        if caso not in CASOS_REELS:
            continue
        hh, mm = (int(x) for x in cfg['reels_hora_naturales' if caso == 'tiktok_naturales' else 'reels_hora_fantasia'].split(':'))
        hora = datetime.datetime.combine(fecha, datetime.time(hh, mm))
        for k, destino in enumerate(cfg.get('reels_destinos') or []):
            h = hora + datetime.timedelta(minutes=2 * k)
            conn.execute(text("""INSERT INTO reels_publicaciones (fecha, id_video, destino, programado) VALUES (:f, :v, :d, :p)
                ON CONFLICT (id_video, destino) DO NOTHING"""), {'f': fecha, 'v': vid, 'd': destino, 'p': h})
            plan.append((caso, vid, destino, h))
    return plan


def publicar_pendientes(engine, log=print, avisar=None, max_intentos=3):
    from recurrente import meta_publicar as mp
    ahora = datetime.datetime.now(LIMA).replace(tzinfo=None)
    with engine.begin() as conn:
        asegurar_tabla(conn)
        cfg = config(conn)
        if not cfg.get('reels_activo'):
            log('🎞️ Reels: desactivados.')
            return 0
        filas = conn.execute(text("""
            SELECT r.id, r.destino, r.intentos, v.id AS id_video, v.archivo, v.caso, v.skus
            FROM reels_publicaciones r JOIN videos_generados v ON v.id = r.id_video
            WHERE r.fecha = :hoy AND r.publicado IS NULL AND r.programado <= :ahora AND r.intentos < :mx
            ORDER BY r.programado"""), {'hoy': ahora.date(), 'ahora': ahora, 'mx': max_intentos}).fetchall()
    if not filas:
        log('🎞️ Reels: nada pendiente por ahora.')
        return 0
    if not mp.configurado():
        log('🎞️ Reels: faltan credenciales META_* en .env.')
        return 0
    hechos = 0
    for f in filas:
        red, cuenta = f.destino.split(':', 1)
        texto = texto_reel(cfg, f.caso)
        try:
            c = mp._cuenta(cuenta)
            pid = (mp.publicar_reel_facebook(c, f.archivo, texto) if red == 'facebook'
                   else mp.publicar_reel_instagram(c, f.archivo, texto))
            ok, res = True, 'ok'
        except Exception as e:
            ok, pid, res = False, None, str(e)[:300]
        with engine.begin() as conn:
            if ok:
                conn.execute(text("""UPDATE reels_publicaciones SET publicado = :t, post_id = :p, intentos = intentos + 1,
                    resultado = :r WHERE id = :i"""), {'t': datetime.datetime.now(LIMA).replace(tzinfo=None), 'p': str(pid), 'r': res, 'i': f.id})
                skus = ','.join(f.skus) if isinstance(f.skus, (list, tuple)) else (f.skus or None)
                mp.registrar_post(conn, red, cuenta, 'reel', pid, sku=skus, macro='Lentes', id_video=f.id_video,
                                  subcategoria='Estilo Natural' if f.caso == 'tiktok_naturales' else 'Estilo Fantasía')
            else:
                conn.execute(text("UPDATE reels_publicaciones SET intentos = intentos + 1, resultado = :r WHERE id = :i"),
                             {'r': res, 'i': f.id})
        if ok:
            hechos += 1
            log(f'🎞️ ✅ Reel «{f.caso}» publicado en {red} {cuenta}: {pid}')
        else:
            log(f'🎞️ ❌ Reel «{f.caso}» en {red} {cuenta}: {res}')
            if avisar and f.intentos + 1 >= max_intentos:
                avisar(f'⚠️ *Reel no publicado* ({f.caso}) en {red} {cuenta} tras {max_intentos} intentos:\n{res}')
    return hechos
