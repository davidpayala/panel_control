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

GRAPH = 'https://graph.facebook.com'
TIMEOUT = 60


class MetaError(Exception):
    pass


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
        raise MetaError(f"{e.get('message')} (código {e.get('code')}/{e.get('error_subcode', '-')})")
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
    p = _resp(requests.post(f"{GRAPH}/{cuenta['ig_id']}/media_publish",
                            data={'creation_id': cid, 'access_token': tok}, timeout=TIMEOUT))
    return p['id']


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
