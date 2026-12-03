"""📈 Métricas de TikTok (@km.lentes): qué videos funcionan.

Diario (cron 06:55):
  1. Vincula cada borrador enviado (tiktok_publicaciones.publish_id) con el video que se publicó
     en TikTok (publicaly_available_post_id) → columna post_id.
  2. Trae con video.list las vistas, me gusta, comentarios y compartidos de los videos públicos
     de la cuenta (automáticos y los subidos a mano) → tabla tiktok_videos.
  3. Los lunes manda por WhatsApp un resumen: mejores videos y promedio de vistas por tipo de video,
     plantilla, hora, día y cada dimensión de formato de la plantilla «Variable» (gancho,
     transición, fondo, precio, foto, texto, ritmo, cierre). Solo videos con ≥3 días y sin publicidad.

Requiere los scopes video.list (y user.info.stats) en la app de TikTok y reconectar la cuenta.
Uso: .venv/bin/python recurrente/tiktok_metricas.py [--resumen]
"""
import datetime
import os
import sys
from collections import defaultdict
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import requests  # noqa: E402
from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402
from videos import tiktok as tk  # noqa: E402

LIMA = ZoneInfo('America/Lima')
CAMPOS = 'id,create_time,title,video_description,duration,view_count,like_count,comment_count,share_count,share_url'
UMBRAL_PAGADO = 5000
DIAS_SEM = ['lun', 'mar', 'mié', 'jue', 'vie', 'sáb', 'dom']


def log(*a):
    print(datetime.datetime.now(LIMA).strftime('%H:%M:%S'), *a, flush=True)


def asegurar_tablas(conn):
    tk.asegurar_tabla(conn)
    conn.execute(text("ALTER TABLE tiktok_publicaciones ADD COLUMN IF NOT EXISTS post_id TEXT"))
    conn.execute(text("""CREATE TABLE IF NOT EXISTS tiktok_videos (
        video_id TEXT PRIMARY KEY,
        publicado TIMESTAMP,
        titulo TEXT,
        duracion INTEGER,
        vistas INTEGER,
        me_gusta INTEGER,
        comentarios INTEGER,
        compartidos INTEGER,
        url TEXT,
        actualizado TIMESTAMP)"""))
    # Videos con publicidad pagada: la API no separa vistas pagadas de orgánicas, así que se excluyen del análisis.
    # NULL = no se sabe → se trata como pagado si pasa de UMBRAL_PAGADO vistas.
    conn.execute(text("ALTER TABLE tiktok_videos ADD COLUMN IF NOT EXISTS promocionado BOOLEAN"))


def vincular_borradores():
    """Borradores ya publicados por la persona → id del video en TikTok."""
    with engine.connect() as conn:
        filas = conn.execute(text("""SELECT id, publish_id FROM tiktok_publicaciones
            WHERE publish_id IS NOT NULL AND post_id IS NULL AND fecha >= CURRENT_DATE - 30""")).fetchall()
    n = 0
    for f in filas:
        try:
            d = requests.post(f'{tk.API}/post/publish/status/fetch/', headers=tk._h(), json={'publish_id': f.publish_id},
                              timeout=30).json().get('data', {})
        except Exception as e:
            log(f'⚠️ estado de {f.publish_id}: {e}')
            continue
        ids = d.get('publicaly_available_post_id') or []
        if d.get('status') == 'PUBLISH_COMPLETE' and ids:
            with engine.begin() as conn:
                conn.execute(text("UPDATE tiktok_publicaciones SET post_id = :p, estado = 'PUBLISH_COMPLETE' WHERE id = :i"),
                             {'p': str(ids[0]), 'i': f.id})
            n += 1
    log(f'🔗 Borradores vinculados a su video publicado: {n} (de {len(filas)} pendientes).')


def traer_videos(dias=365):
    """video.list (máx. 20 por página), del más nuevo al más viejo, hasta `dias` atrás."""
    limite = datetime.datetime.now(LIMA).timestamp() - dias * 86400
    cursor, total = None, 0
    while True:
        body = {'max_count': 20}
        if cursor:
            body['cursor'] = cursor
        j = requests.post(f'{tk.API}/video/list/?fields={CAMPOS}', headers=tk._h(), json=body, timeout=60).json()
        if j.get('error', {}).get('code') not in (None, 'ok'):
            raise RuntimeError(f"video.list: {j['error'].get('code')} — {j['error'].get('message')}")
        d = j.get('data', {})
        videos = d.get('videos', [])
        with engine.begin() as conn:
            for v in videos:
                conn.execute(text("""INSERT INTO tiktok_videos (video_id, publicado, titulo, duracion, vistas, me_gusta, comentarios,
                        compartidos, url, actualizado)
                    VALUES (:i, :p, :t, :d, :v, :l, :c, :s, :u, NOW())
                    ON CONFLICT (video_id) DO UPDATE SET vistas = EXCLUDED.vistas, me_gusta = EXCLUDED.me_gusta,
                        comentarios = EXCLUDED.comentarios, compartidos = EXCLUDED.compartidos, titulo = EXCLUDED.titulo,
                        actualizado = NOW()"""),
                             {'i': str(v['id']), 'p': datetime.datetime.fromtimestamp(v['create_time'], LIMA).replace(tzinfo=None),
                              't': (v.get('title') or v.get('video_description') or '')[:500], 'd': v.get('duration'),
                              'v': v.get('view_count', 0), 'l': v.get('like_count', 0), 'c': v.get('comment_count', 0),
                              's': v.get('share_count', 0), 'u': v.get('share_url')})
        total += len(videos)
        if not d.get('has_more') or not videos or min(v['create_time'] for v in videos) < limite:
            break
        cursor = d.get('cursor')
    log(f'📈 Videos de TikTok actualizados: {total}.')
    return total


def _filas_analisis(conn, min_dias=3):
    return conn.execute(text("""
        SELECT tv.video_id, tv.publicado, tv.titulo, tv.vistas, tv.me_gusta, tv.comentarios, tv.compartidos, tv.url,
               vg.caso, vg.plantilla, vg.musica, vg.variante
        FROM tiktok_videos tv
        LEFT JOIN tiktok_publicaciones tp ON tp.post_id = tv.video_id
        LEFT JOIN videos_generados vg ON vg.id = tp.id_video
        WHERE tv.publicado <= NOW() - :d * INTERVAL '1 day' AND tv.publicado >= NOW() - INTERVAL '60 days'
          AND NOT COALESCE(tv.promocionado, tv.vistas > :u)"""),
                        {'d': min_dias, 'u': UMBRAL_PAGADO}).fetchall()


def _promedios(filas, clave):
    g = defaultdict(list)
    for f in filas:
        g[clave(f)].append(f.vistas or 0)
    return sorted(((k, sum(v) / len(v), len(v)) for k, v in g.items()), key=lambda x: -x[1])


def resumen():
    with engine.connect() as conn:
        filas = _filas_analisis(conn)
        semana = conn.execute(text("""SELECT COUNT(*), COALESCE(SUM(vistas), 0), COALESCE(SUM(me_gusta), 0),
            COALESCE(SUM(compartidos), 0) FROM tiktok_videos WHERE publicado >= NOW() - INTERVAL '7 days'
            AND NOT COALESCE(promocionado, vistas > :u)"""), {'u': UMBRAL_PAGADO}).fetchone()
    if not filas and not semana[0]:
        return None
    L = ['🎵 *TikTok @km.lentes — resumen* (sin videos con publicidad)', '',
         f'Últimos 7 días: {semana[0]} videos, {semana[1]} vistas, {semana[2]} me gusta, {semana[3]} compartidos.']
    if filas:
        L += ['', f'🏆 *Mejores videos* (con ≥3 días, últimos 60 días: {len(filas)})']
        for f in sorted(filas, key=lambda f: -(f.vistas or 0))[:5]:
            tipo = (f.caso or 'manual').replace('tiktok_', '')
            L.append(f'• {f.vistas} vistas, {f.me_gusta} ❤️, {f.compartidos} ↗️ — {tipo} {f.publicado:%d/%m} {f.url or ""}')
        grupos = [('Tipo', lambda f: (f.caso or 'manual').replace('tiktok_', '')),
                  # Sin «Música»: en TikTok se reemplaza el sonido por uno recomendado al publicar (3-dic-2026),
                  # así que la música del video no es la que escucha la gente.
                  ('Plantilla', lambda f: f.plantilla or '(manual)'),
                  ('Hora', lambda f: f'{f.publicado.hour:02d}:00'),
                  ('Día', lambda f: DIAS_SEM[f.publicado.weekday()])]
        from videos.plantillas.variable import DIMENSIONES
        con_var = [f for f in filas if f.variante]
        for dim in DIMENSIONES:
            grupos.append((f'Formato · {dim}', lambda f, d=dim: (f.variante or {}).get(d, '—')))
        for nombre, clave in grupos:
            base = con_var if nombre.startswith('Formato') else filas
            prom = _promedios(base, clave)
            if len(prom) > 1:
                L.append(f'\n*{nombre}* (promedio de vistas): ' + ', '.join(f'{k} {p:.0f} ({n})' for k, p, n in prom[:8]))
    return '\n'.join(L)


def enviar_resumen():
    msg = resumen()
    if not msg:
        log('Sin datos para el resumen de TikTok.')
        return
    from utils import enviar_mensaje_whatsapp
    with engine.connect() as conn:
        tel = (tk.config(conn).get('tiktok_aviso_tel') or '').strip()
    if tel:
        enviar_mensaje_whatsapp(tel, msg, session='default')
        log('📨 Resumen de TikTok enviado.')
    else:
        print(msg)


def main():
    if not tk.conectado():
        sys.exit('TikTok no está conectado.')
    with engine.begin() as conn:
        asegurar_tablas(conn)
    vincular_borradores()
    try:
        traer_videos()
    except Exception as e:
        log(f'❌ {e}')
        if 'scope_not_authorized' in str(e):
            log('   Falta autorizar video.list: agrega el scope en la app y reconecta TikTok en el panel.')
    if '--resumen' in sys.argv or datetime.datetime.now(LIMA).weekday() == 0:
        enviar_resumen()


if __name__ == '__main__':
    main()
