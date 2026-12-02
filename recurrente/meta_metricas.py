"""📊 Métricas de Facebook/Instagram → pesos de selección del bot de marketing.

Diario (cron 06:50):
  1. Trae alcance, vistas e interacciones de cada post de meta_posts de los últimos 60 días.
  2. Calcula un multiplicador por subcategoría (solo posts de foto con ≥2 días) y lo guarda en
     ajustes → 'meta_pesos'. El bot (buscar_producto_dinamico) multiplica la probabilidad de cada
     subcategoría por ese número. Con pocos datos el multiplicador se queda cerca de 1.
  3. Los lunes manda un resumen semanal por WhatsApp (mismo teléfono que los avisos de TikTok).

Puntaje de un post = alcance + 5 × interacciones + 3 × clics.

Uso:
    .venv/bin/python recurrente/meta_metricas.py            # actualiza métricas y pesos
    .venv/bin/python recurrente/meta_metricas.py --resumen  # además manda el resumen ahora
    .venv/bin/python recurrente/meta_metricas.py --importar # una vez: registra los posts que hizo Make
"""
import datetime
import json
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env'))
import requests  # noqa: E402
from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402
from recurrente import meta_publicar as mp  # noqa: E402

G = mp.GRAPH
DIAS = 60
K_SUAVIZADO = 5          # posts "imaginarios" con puntaje promedio que frenan conclusiones con pocos datos
MULT_MIN, MULT_MAX = 0.6, 1.6


def log(*a):
    print(datetime.datetime.now().strftime('%H:%M:%S'), *a, flush=True)


def _get(obj, params, tok):
    r = requests.get(f'{G}/{obj}', params={**params, 'access_token': tok}, timeout=60).json()
    if 'error' in r:
        raise mp.MetaError(r['error'].get('message'))
    return r


def _insights(obj, metricas, tok, endpoint='insights'):
    r = _get(f'{obj}/{endpoint}', {'metric': metricas} if metricas else {}, tok)
    return {x['name']: x['values'][0]['value'] for x in r.get('data', []) if x.get('values')}


def _suma(v):
    return sum(v.values()) if isinstance(v, dict) else (v or 0)


def metricas_post(p, tok):
    if p.red == 'instagram':
        m = _insights(p.post_id, 'reach,views,saved,shares,likes,comments,total_interactions', tok)
        return {'alcance': m.get('reach', 0), 'vistas': m.get('views', 0), 'interacciones': m.get('total_interactions', 0),
                'me_gusta': m.get('likes', 0), 'comentarios': m.get('comments', 0), 'guardados': m.get('saved', 0),
                'compartidos': m.get('shares', 0), 'clics': 0}
    if p.tipo == 'reel':
        m = _insights(p.post_id, None, tok, endpoint='video_insights')
        f = _get(p.post_id, {'fields': 'comments.summary(total_count)'}, tok)
        likes = _suma(m.get('post_video_likes_by_reaction_type'))
        com = f.get('comments', {}).get('summary', {}).get('total_count', 0)
        social = _suma(m.get('post_video_social_actions'))
        return {'alcance': m.get('fb_reels_total_plays', 0), 'vistas': m.get('fb_reels_total_plays', 0),
                'interacciones': max(social, likes + com), 'me_gusta': likes, 'comentarios': com,
                'guardados': 0, 'compartidos': 0, 'clics': 0}
    m = _insights(p.post_id, 'post_total_media_view_unique,post_media_view,post_clicks', tok)
    f = _get(p.post_id, {'fields': 'shares,reactions.summary(total_count),comments.summary(total_count)'}, tok)
    likes = f.get('reactions', {}).get('summary', {}).get('total_count', 0)
    com = f.get('comments', {}).get('summary', {}).get('total_count', 0)
    sh = (f.get('shares') or {}).get('count', 0)
    # En fotos post_total_media_view_unique suele venir en 0; entonces se usa post_media_view.
    return {'alcance': m.get('post_total_media_view_unique') or m.get('post_media_view', 0), 'vistas': m.get('post_media_view', 0),
            'interacciones': likes + com + sh, 'me_gusta': likes, 'comentarios': com, 'guardados': 0,
            'compartidos': sh, 'clics': m.get('post_clicks', 0)}


def importar_historial(dias=60):
    """Registra en meta_posts los posts que publicó Make, cruzando Historial_Facebook (pagina, sku, fecha)
    con los posts de cada página/Instagram publicados hasta 20 min después."""
    desde = datetime.datetime.now() - datetime.timedelta(days=dias)
    with engine.connect() as conn:
        hist = conn.execute(text("""SELECT h.pagina, h.sku, h.fecha, p.macro_categoria, p.categoria FROM Historial_Facebook h
            LEFT JOIN Variantes v ON v.sku = h.sku LEFT JOIN Productos p ON p.id_producto = v.id_producto
            WHERE h.fecha >= :d ORDER BY h.fecha"""), {'d': desde}).fetchall()
    publicados = {}
    for cuenta in ('lentes', 'pelucas', 'general'):
        c = mp._cuenta(cuenta)
        lst = []
        url = f"{G}/{c['page_id']}/posts"
        params = {'fields': 'id,created_time', 'since': int(desde.timestamp()), 'limit': 100, 'access_token': c['token']}
        while url:
            r = requests.get(url, params=params, timeout=60).json()
            lst += [('facebook', x['id'], x['created_time']) for x in r.get('data', [])]
            url, params = r.get('paging', {}).get('next'), None
        url = f"{G}/{c['ig_id']}/media"
        params = {'fields': 'id,timestamp,media_product_type', 'since': int(desde.timestamp()), 'limit': 100, 'access_token': c['token']}
        while url:
            r = requests.get(url, params=params, timeout=60).json()
            lst += [('instagram', x['id'], x['timestamp']) for x in r.get('data', []) if x.get('media_product_type') == 'FEED']
            url, params = r.get('paging', {}).get('next'), None
        publicados[cuenta] = [(red, pid, datetime.datetime.strptime(t[:19], '%Y-%m-%dT%H:%M:%S') - datetime.timedelta(hours=5))
                              for red, pid, t in lst]
    n = 0
    usados = set()
    with engine.begin() as conn:
        mp.asegurar_tablas(conn)
        for h in hist:
            for cuenta in ((h.pagina or '').strip().lower(), 'general'):
                for red in ('facebook', 'instagram'):
                    cands = [(t, pid) for r_, pid, t in publicados.get(cuenta, [])
                             if r_ == red and pid not in usados and datetime.timedelta(0) <= t - h.fecha <= datetime.timedelta(minutes=20)]
                    if cands:
                        _, pid = min(cands)
                        usados.add(pid)
                        mp.registrar_post(conn, red, cuenta, 'foto', pid, sku=h.sku, macro=h.macro_categoria, subcategoria=h.categoria)
                        conn.execute(text("UPDATE meta_posts SET fecha = :f WHERE post_id = :p"), {'f': h.fecha, 'p': pid})
                        n += 1
    log(f'📥 Importados {n} posts del historial de Make ({len(hist)} envíos en {dias} días).')
    return n


def puntaje(m):
    return (m.get('alcance') or 0) + 5 * (m.get('interacciones') or 0) + 3 * (m.get('clics') or 0)


def actualizar_metricas():
    with engine.begin() as conn:
        mp.asegurar_tablas(conn)
        posts = conn.execute(text("SELECT id, red, cuenta, tipo, post_id FROM meta_posts WHERE fecha >= NOW() - :d * INTERVAL '1 day'"),
                             {'d': DIAS}).fetchall()
    ok = err = 0
    for p in posts:
        try:
            m = metricas_post(p, mp._cuenta(p.cuenta)['token'])
            m['puntaje'] = puntaje(m)
            with engine.begin() as conn:
                conn.execute(text("UPDATE meta_posts SET metricas = :m, metricas_fecha = NOW() WHERE id = :i"),
                             {'m': json.dumps(m), 'i': p.id})
            ok += 1
        except Exception as e:
            err += 1
            log(f'  ⚠️ {p.red} {p.post_id}: {e}')
    log(f'📊 Métricas actualizadas: {ok} posts ({err} con error).')
    return ok, err


def calcular_pesos():
    """Multiplicador por (macro, subcategoría) con suavizado hacia el promedio de su línea."""
    with engine.connect() as conn:
        filas = conn.execute(text("""
            SELECT macro, subcategoria, (metricas->>'puntaje')::float AS pts FROM meta_posts
            WHERE tipo = 'foto' AND metricas IS NOT NULL AND macro IS NOT NULL AND subcategoria IS NOT NULL
              AND fecha >= NOW() - INTERVAL '60 days' AND fecha <= NOW() - INTERVAL '2 days'""")).fetchall()
    por_macro, por_sub = defaultdict(list), defaultdict(list)
    for f in filas:
        por_macro[f.macro.strip().lower()].append(f.pts or 0)
        por_sub[(f.macro.strip().lower(), f.subcategoria.strip().lower())].append(f.pts or 0)
    pesos = {}
    for (macro, sub), vals in por_sub.items():
        base = sum(por_macro[macro]) / len(por_macro[macro])
        if base <= 0:
            continue
        n = len(vals)
        suav = (sum(vals) + K_SUAVIZADO * base) / (n + K_SUAVIZADO)
        pesos[f'{macro}|{sub}'] = {'mult': round(max(MULT_MIN, min(MULT_MAX, suav / base)), 2), 'posts': n,
                                   'promedio': round(sum(vals) / n, 1)}
    with engine.begin() as conn:
        conn.execute(text("""INSERT INTO ajustes (clave, valor) VALUES ('meta_pesos', :v)
            ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor"""),
                     {'v': json.dumps({'actualizado': datetime.datetime.now().isoformat(timespec='minutes'), 'pesos': pesos})})
    log(f'⚖️ Pesos por subcategoría: {pesos or "sin datos suficientes todavía"}')
    return pesos


def multiplicador(conn, macro, subcategoria):
    """Lo usa el bot de marketing. 1.0 si no hay datos."""
    try:
        v = conn.execute(text("SELECT valor FROM ajustes WHERE clave = 'meta_pesos'")).scalar()
        return float(json.loads(v)['pesos'].get(f'{(macro or "").strip().lower()}|{(subcategoria or "").strip().lower()}', {}).get('mult', 1.0))
    except Exception:
        return 1.0


def resumen_semanal():
    with engine.connect() as conn:
        filas = conn.execute(text("""
            SELECT red, cuenta, tipo, sku, subcategoria, metricas FROM meta_posts
            WHERE metricas IS NOT NULL AND fecha >= NOW() - INTERVAL '7 days'""")).fetchall()
        pesos = json.loads(conn.execute(text("SELECT valor FROM ajustes WHERE clave = 'meta_pesos'")).scalar() or '{}').get('pesos', {})
    if not filas:
        return None
    tot = defaultdict(lambda: defaultdict(int))
    for f in filas:
        for k in ('alcance', 'interacciones', 'clics'):
            tot[f'{f.red} {f.cuenta}'][k] += f.metricas.get(k, 0) or 0
        tot[f'{f.red} {f.cuenta}']['posts'] += 1
    top = sorted(filas, key=lambda f: f.metricas.get('puntaje', 0), reverse=True)[:5]
    lineas = ['📊 *Facebook/Instagram — últimos 7 días*', '']
    for cta, t in sorted(tot.items()):
        lineas.append(f"• {cta}: {t['posts']} posts, alcance {t['alcance']}, interacciones {t['interacciones']}")
    lineas += ['', '🏆 *Mejores posts*']
    for f in top:
        m = f.metricas
        etiqueta = (f.sku or '')[:20] if f.tipo == 'foto' else f'Reel {f.subcategoria or ""}'
        lineas.append(f"• {etiqueta} ({f.red} {f.cuenta}): alcance {m.get('alcance', 0)}, interacciones {m.get('interacciones', 0)}")
    cambios = {k: v for k, v in pesos.items() if abs(v['mult'] - 1) >= 0.1}
    if cambios:
        lineas += ['', '⚖️ *Ajuste de probabilidad por rendimiento*']
        for k, v in sorted(cambios.items(), key=lambda kv: -kv[1]['mult']):
            lineas.append(f"• {k.split('|')[1].title()}: ×{v['mult']} ({v['posts']} posts)")
    return '\n'.join(lineas)


def enviar_resumen():
    msg = resumen_semanal()
    if not msg:
        log('Sin datos para el resumen.')
        return
    from videos.estados import config as cfg_videos
    from utils import enviar_mensaje_whatsapp
    with engine.connect() as conn:
        tel = (cfg_videos(conn).get('tiktok_aviso_tel') or '').strip()
    if tel:
        enviar_mensaje_whatsapp(tel, msg, session='default')
        log('📨 Resumen semanal enviado.')


if __name__ == '__main__':
    if not mp.configurado():
        sys.exit('Faltan credenciales META_* en .env')
    if '--importar' in sys.argv:
        importar_historial()
    actualizar_metricas()
    calcular_pesos()
    if '--resumen' in sys.argv or datetime.date.today().weekday() == 0:
        enviar_resumen()
