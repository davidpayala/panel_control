"""
blog_publicacion.py — Publicación de artículos del blog de kmlentes.pe y aviso por WhatsApp.

Desde el 13-dic-2026 Claude se encarga de publicar los artículos (decisión del usuario) y avisa con el
enlace para que lo revise: desde el 17-dic en el grupo de WhatsApp «SEO» (seo_grupo.py); si falla, al 986203398.

  python recurrente/blog_publicacion.py --publicar ID [ID…]   publica ya (fecha de hoy) y avisa
  python recurrente/blog_publicacion.py --programar ID AAAA-MM-DD[THH:MM]   deja el artículo programado
  python recurrente/blog_publicacion.py                       revisión diaria (cron):
      • publica los programados cuya fecha ya pasó y WordPress no publicó ("missed schedule");
      • avisa por WhatsApp de cada artículo publicado en los últimos 7 días que aún no se avisó.

El registro de avisos va en la tabla blog_avisos (un aviso por artículo).
"""
import argparse
import os
import sys
from datetime import datetime, timedelta, timezone

_RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _RAIZ not in sys.path:
    sys.path.insert(0, _RAIZ)

import requests  # noqa: E402
from dotenv import load_dotenv  # noqa: E402
from sqlalchemy import text  # noqa: E402

load_dotenv(os.path.join(_RAIZ, ".env"))

from database import engine  # noqa: E402

API = "https://kmlentes.pe/wp-json/wp/v2"
AVISO_TEL = "51986203398"      # WhatsApp del dueño (pedido el 13-dic-2026)
AVISO_SESION = "principal"     # misma línea que las alertas de boletas


def log(msg):
    print(f"[{datetime.now():%Y-%m-%d %H:%M}] {msg}", flush=True)


def _wp():
    s = requests.Session()
    s.auth = (os.getenv("WP_USER", ""), os.getenv("WP_APP_PASSWORD", ""))
    return s


def _tabla(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS blog_avisos (
        post_id INTEGER PRIMARY KEY, titulo TEXT, enlace TEXT, avisado TIMESTAMP DEFAULT NOW())"""))


def ya_avisado(post_id):
    with engine.begin() as c:
        _tabla(c)
        return c.execute(text("SELECT 1 FROM blog_avisos WHERE post_id=:i"), {"i": post_id}).fetchone() is not None


def avisar(s, post):
    """Manda el enlace por WhatsApp (con la imagen destacada) y lo registra."""
    from utils import enviar_mensaje_whatsapp
    titulo = post["title"]["rendered"] if isinstance(post["title"], dict) else post["title"]
    titulo = titulo.replace("&#8217;", "'").replace("&#8220;", "«").replace("&#8221;", "»").replace("&#8230;", "…")
    imagen = None
    if post.get("featured_media"):
        m = s.get(f"{API}/media/{post['featured_media']}", timeout=30)
        if m.ok:
            imagen = m.json().get("source_url")
    msg = (f"📝 *Nuevo artículo en el blog de kmlentes.pe*\n\n*{titulo}*\n\n{post['link']}\n\n"
           "Revísalo cuando puedas. Si quieres cambiar algo, dime qué y lo corrijo.")
    try:
        import seo_grupo
        ok = seo_grupo.enviar(msg, url_imagen=imagen)
    except Exception as e:
        log(f"No se pudo avisar en el grupo SEO ({e}); se avisa al WhatsApp del dueño")
        ok = enviar_mensaje_whatsapp(AVISO_TEL, msg, url_imagen=imagen, session=AVISO_SESION)
    if ok:
        with engine.begin() as c:
            _tabla(c)
            c.execute(text("INSERT INTO blog_avisos (post_id, titulo, enlace) VALUES (:i,:t,:e) "
                           "ON CONFLICT (post_id) DO NOTHING"), {"i": post["id"], "t": titulo, "e": post["link"]})
    log(f"{'✅ Aviso enviado' if ok else '❌ No se pudo enviar el aviso'}: {titulo} → {post['link']}")
    return ok


def publicar(s, post_id, fecha=None):
    datos = {"status": "publish", "date": (fecha or datetime.now()).strftime("%Y-%m-%dT%H:%M:%S")}
    r = s.post(f"{API}/posts/{post_id}", json=datos, timeout=60)
    r.raise_for_status()
    post = r.json()
    # Verificar en el sitio publicado
    vivo = requests.get(post["link"], timeout=60)
    log(f"Publicado {post_id}: {post['link']} (HTTP {vivo.status_code})")
    return post if vivo.status_code == 200 else None


def programar(s, post_id, cuando):
    r = s.post(f"{API}/posts/{post_id}", json={"status": "future", "date": cuando.strftime("%Y-%m-%dT%H:%M:%S")},
               timeout=60)
    r.raise_for_status()
    log(f"Programado {post_id} para {r.json()['date']} ({r.json()['status']})")


def revision_diaria(s):
    ahora_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    futuros = s.get(f"{API}/posts", params={"status": "future", "per_page": 50, "context": "edit"}, timeout=60).json()
    for p in futuros if isinstance(futuros, list) else []:
        if datetime.fromisoformat(p["date_gmt"]) < ahora_utc - timedelta(minutes=30):
            log(f"Programado vencido sin publicar: {p['id']} ({p['date']}) → se publica ahora")
            publicar(s, p["id"])
    desde = (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S")
    pubs = s.get(f"{API}/posts", params={"status": "publish", "after": desde, "per_page": 50}, timeout=60).json()
    for p in pubs if isinstance(pubs, list) else []:
        if not ya_avisado(p["id"]):
            avisar(s, p)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--publicar", nargs="+", type=int)
    ap.add_argument("--programar", nargs=2, metavar=("ID", "FECHA"))
    ap.add_argument("--marcar-avisados", nargs="+", type=int, help="registrar como avisados sin mandar WhatsApp")
    a = ap.parse_args()
    s = _wp()
    if a.publicar:
        for pid in a.publicar:
            post = publicar(s, pid)
            if post and not ya_avisado(pid):
                avisar(s, post)
    elif a.programar:
        programar(s, int(a.programar[0]), datetime.fromisoformat(a.programar[1] if "T" in a.programar[1]
                                                                  else a.programar[1] + "T10:00:00"))
    elif a.marcar_avisados:
        with engine.begin() as c:
            _tabla(c)
            for pid in a.marcar_avisados:
                c.execute(text("INSERT INTO blog_avisos (post_id, titulo) VALUES (:i,'(previo al aviso)') "
                               "ON CONFLICT DO NOTHING"), {"i": pid})
        log(f"Marcados como avisados: {a.marcar_avisados}")
    else:
        revision_diaria(s)
