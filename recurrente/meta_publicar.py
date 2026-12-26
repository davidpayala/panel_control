"""Publicación directa en Facebook e Instagram con la Graph API (reemplaza el escenario de Make).

Flujo por producto (igual que el escenario "Publicación General" de Make):
  página de la categoría (lentes/pelucas): foto en Facebook + foto en Instagram
  página general (K&M Ventas Virtuales):  foto en Facebook + foto en Instagram

La foto se sube a Facebook como JPG y para Instagram se usa la URL JPG que devuelve Facebook,
así Instagram nunca recibe WEBP (error 9004 que desactivaba Make).

Credenciales en .env (las genera la app Bot_KMLentes; los tokens de página no vencen):
  META_PAGE_ID_{LENTES,PELUCAS,GENERAL}, META_PAGE_TOKEN_{...}, META_IG_ID_{...}
"""
import base64
import os
import time

import requests
from sqlalchemy import text

GRAPH = 'https://graph.facebook.com'
TIMEOUT = 60


class MetaError(Exception):
    subcodigo = None


def configurado():
    return all(os.getenv(f'META_PAGE_TOKEN_{k}') for k in ('LENTES', 'PELUCAS', 'GENERAL'))


def _cuenta(clave):
    clave = clave.upper()
    return {
        'clave': clave,
        'page_id': os.getenv(f'META_PAGE_ID_{clave}'),
        'token': os.getenv(f'META_PAGE_TOKEN_{clave}'),
        'ig_id': os.getenv(f'META_IG_ID_{clave}'),
    }


def _resp(r):
    try:
        d = r.json()
    except ValueError:
        raise MetaError(f'HTTP {r.status_code}: {r.text[:200]}')
    if 'error' in d:
        e = d['error']
        err = MetaError(f"{e.get('message')} (código {e.get('code')}/{e.get('error_subcode', '-')})")
        err.subcodigo = e.get('error_subcode')
        raise err
    return d


def publicar_foto_facebook(cuenta, jpg_bytes, mensaje):
    """Devuelve (post_id, url_jpg_cdn)."""
    r = requests.post(f"{GRAPH}/{cuenta['page_id']}/photos",
                      data={'message': mensaje, 'published': 'true', 'access_token': cuenta['token']},
                      files={'source': ('foto.jpg', jpg_bytes, 'image/jpeg')}, timeout=TIMEOUT)
    d = _resp(r)
    foto_id = d['id']
    post_id = d.get('post_id', foto_id)
    info = _resp(requests.get(f'{GRAPH}/{foto_id}', params={'fields': 'images', 'access_token': cuenta['token']},
                              timeout=TIMEOUT))
    imagenes = sorted(info.get('images', []), key=lambda i: i.get('width', 0), reverse=True)
    return post_id, (imagenes[0]['source'] if imagenes else None)


IG_NO_LISTO = 2207027  # «Media ID is not available»: Instagram aún no tiene lista la imagen o el video


def _publicar_contenedor_instagram(cuenta, cid, esperas=(10, 20, 30, 60)):
    """Publica un contenedor ya procesado. A veces Instagram dice FINISHED y aun así responde 2207027
    (26-dic-2026, FL090): no se publicó nada, así que se espera y se reintenta. Otros errores no se
    reintentan, para no arriesgar un post duplicado."""
    for espera in (*esperas, None):
        try:
            return _resp(requests.post(f"{GRAPH}/{cuenta['ig_id']}/media_publish",
                                       data={'creation_id': cid, 'access_token': cuenta['token']},
                                       timeout=TIMEOUT))['id']
        except MetaError as e:
            if e.subcodigo != IG_NO_LISTO or espera is None:
                raise
            time.sleep(espera)


def publicar_foto_instagram(cuenta, url_jpg, caption):
    """Crea el contenedor, espera a que Instagram lo procese y lo publica. Devuelve el id del post."""
    tok = cuenta['token']
    c = _resp(requests.post(f"{GRAPH}/{cuenta['ig_id']}/media",
                            data={'image_url': url_jpg, 'caption': caption, 'access_token': tok}, timeout=TIMEOUT))
    cid = c['id']
    for _ in range(12):
        st = _resp(requests.get(f'{GRAPH}/{cid}', params={'fields': 'status_code,status', 'access_token': tok},
                                timeout=TIMEOUT))
        if st.get('status_code') == 'FINISHED':
            break
        if st.get('status_code') in ('ERROR', 'EXPIRED'):
            raise MetaError(f"Instagram no procesó la imagen: {st.get('status')}")
        time.sleep(5)
    else:
        raise MetaError('Instagram tardó demasiado en procesar la imagen')
    return _publicar_contenedor_instagram(cuenta, cid)


def _esperar_video_facebook(cuenta, video_id, max_seg=300):
    fin = time.time() + max_seg
    while time.time() < fin:
        try:
            st = _resp(requests.get(f'{GRAPH}/{video_id}', params={'fields': 'status', 'access_token': cuenta['token']},
                                    timeout=TIMEOUT)).get('status', {})
        except MetaError as e:
            if 'does not exist' not in str(e):  # recién subido, Facebook tarda unos segundos en mostrarlo
                raise
            time.sleep(10)
            continue
        if st.get('video_status') == 'error' or (st.get('processing_phase') or {}).get('status') == 'error':
            raise MetaError(f'Facebook no procesó el video: {st}')
        if (st.get('publishing_phase') or {}).get('status') == 'complete' or st.get('video_status') == 'ready':
            return
        time.sleep(10)
    raise MetaError('Facebook tardó demasiado en procesar el Reel (quedó subido; revisar en la página)')


def publicar_reel_facebook(cuenta, ruta, descripcion):
    """Sube un MP4 vertical como Reel de la página. Devuelve el video_id."""
    tok = cuenta['token']
    ini = _resp(requests.post(f"{GRAPH}/{cuenta['page_id']}/video_reels",
                              data={'upload_phase': 'start', 'access_token': tok}, timeout=TIMEOUT))
    vid = ini['video_id']
    size = os.path.getsize(ruta)
    with open(ruta, 'rb') as f:
        _resp(requests.post(ini['upload_url'], data=f.read(), timeout=600,
                            headers={'Authorization': f'OAuth {tok}', 'offset': '0', 'file_size': str(size)}))
    _resp(requests.post(f"{GRAPH}/{cuenta['page_id']}/video_reels", timeout=TIMEOUT,
                        data={'upload_phase': 'finish', 'video_id': vid, 'video_state': 'PUBLISHED',
                              'description': descripcion, 'access_token': tok}))
    _esperar_video_facebook(cuenta, vid)
    return vid


def publicar_reel_instagram(cuenta, ruta, caption, max_seg=600):
    """Sube un MP4 vertical como Reel (también en el feed). Devuelve el id del post."""
    tok = cuenta['token']
    c = _resp(requests.post(f"{GRAPH}/{cuenta['ig_id']}/media", timeout=TIMEOUT,
                            data={'media_type': 'REELS', 'upload_type': 'resumable', 'caption': caption,
                                  'share_to_feed': 'true', 'access_token': tok}))
    cid = c['id']
    size = os.path.getsize(ruta)
    with open(ruta, 'rb') as f:
        _resp(requests.post(c['uri'], data=f.read(), timeout=600,
                            headers={'Authorization': f'OAuth {tok}', 'offset': '0', 'file_size': str(size)}))
    fin = time.time() + max_seg
    while True:
        st = _resp(requests.get(f'{GRAPH}/{cid}', params={'fields': 'status_code,status', 'access_token': tok},
                                timeout=TIMEOUT))
        if st.get('status_code') == 'FINISHED':
            break
        if st.get('status_code') in ('ERROR', 'EXPIRED'):
            raise MetaError(f"Instagram no procesó el video: {st.get('status')}")
        if time.time() > fin:
            raise MetaError('Instagram tardó demasiado en procesar el Reel')
        time.sleep(10)
    return _publicar_contenedor_instagram(cuenta, cid)


# ---------------------------------------------------------------- registro de posts (para métricas y comentarios)
def asegurar_tablas(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS meta_posts (
        id SERIAL PRIMARY KEY,
        fecha TIMESTAMP NOT NULL DEFAULT NOW(),
        red TEXT NOT NULL,              -- facebook | instagram
        cuenta TEXT NOT NULL,           -- lentes | pelucas | general
        tipo TEXT NOT NULL,             -- foto | reel
        post_id TEXT NOT NULL UNIQUE,
        sku TEXT,                       -- foto: el SKU; reel: lista separada por comas
        macro TEXT,
        subcategoria TEXT,
        id_video INTEGER,
        metricas JSONB,
        metricas_fecha TIMESTAMP)"""))


def registrar_post(conn, red, cuenta, tipo, post_id, sku=None, macro=None, subcategoria=None, id_video=None):
    asegurar_tablas(conn)
    conn.execute(text("""INSERT INTO meta_posts (red, cuenta, tipo, post_id, sku, macro, subcategoria, id_video)
        VALUES (:r, :c, :t, :p, :s, :m, :sc, :v) ON CONFLICT (post_id) DO NOTHING"""),
                 {'r': red, 'c': cuenta, 't': tipo, 'p': str(post_id), 's': sku, 'm': macro, 'sc': subcategoria, 'v': id_video})


def publicar_producto(categoria, mensaje, imagen_jpg_b64, log=print):
    """Publica en la página de la categoría y en la general (FB + IG en cada una).

    Devuelve una lista de dicts {destino, ok, id|error}. Nunca lanza excepción.
    """
    resultados = []
    try:
        jpg = base64.b64decode(imagen_jpg_b64) if imagen_jpg_b64 else None
    except Exception:
        jpg = None
    if not jpg:
        return [{'destino': 'imagen', 'ok': False, 'error': 'No se pudo obtener la imagen JPG del producto'}]

    for clave in (categoria, 'general'):
        cuenta = _cuenta(clave)
        url_jpg = None
        try:
            post_id, url_jpg = publicar_foto_facebook(cuenta, jpg, mensaje)
            resultados.append({'destino': f'Facebook {clave}', 'ok': True, 'id': post_id})
            log(f'  ✅ Facebook {clave}: {post_id}')
        except Exception as e:
            resultados.append({'destino': f'Facebook {clave}', 'ok': False, 'error': str(e)})
            log(f'  ❌ Facebook {clave}: {e}')
        if not url_jpg:
            resultados.append({'destino': f'Instagram {clave}', 'ok': False,
                               'error': 'sin imagen de Facebook para subir a Instagram'})
            continue
        try:
            ig_id = publicar_foto_instagram(cuenta, url_jpg, mensaje)
            resultados.append({'destino': f'Instagram {clave}', 'ok': True, 'id': ig_id})
            log(f'  ✅ Instagram {clave}: {ig_id}')
        except Exception as e:
            resultados.append({'destino': f'Instagram {clave}', 'ok': False, 'error': str(e)})
            log(f'  ❌ Instagram {clave}: {e}')
    return resultados


def verificar(log=print):
    """Chequeo de solo lectura de las 3 páginas e Instagram. Devuelve lista de problemas."""
    problemas = []
    for clave in ('LENTES', 'PELUCAS', 'GENERAL'):
        c = _cuenta(clave)
        try:
            p = _resp(requests.get(f"{GRAPH}/{c['page_id']}", params={'fields': 'name', 'access_token': c['token']},
                                   timeout=TIMEOUT))
            i = _resp(requests.get(f"{GRAPH}/{c['ig_id']}", params={'fields': 'username', 'access_token': c['token']},
                                   timeout=TIMEOUT))
            log(f"  {clave}: {p.get('name')} / @{i.get('username')} OK")
        except Exception as e:
            problemas.append(f'{clave}: {e}')
            log(f'  {clave}: ❌ {e}')
    return problemas


if __name__ == '__main__':
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env'))
    print('Configurado:', configurado())
    print('Problemas:', verificar() or 'ninguno')
