"""
seo_grupo.py — Grupo de WhatsApp «SEO»: resumen de avances de Claude y pendientes del usuario.

- Cuando la revisión semanal (tarea programada de los sábados) guarda su análisis en seo_reportes,
  se publica en el grupo un resumen: cifras, lo que hizo Claude, preguntas y los pendientes del usuario.
  Los pendientes quedan en la tabla seo_pendientes con un número (#id) para poder marcarlos desde el grupo.
- Los artículos nuevos del blog también se avisan en el grupo (blog_publicacion.py).
- Lo que el usuario escribe en el grupo lo atiende agente_grupos.py con la herramienta seo_cli.py.

Uso:
    python seo_grupo.py --si-nuevo          # cron: publica el resumen del último análisis si aún no se publicó
    python seo_grupo.py --resumen [ID]      # (re)publica el resumen del reporte ID (o el último con análisis)
    python seo_grupo.py --resumen ID --ver  # solo muestra el mensaje, sin publicar ni tocar pendientes
    python seo_grupo.py --avisar "texto"    # publica un avance suelto en el grupo
"""
import argparse
import base64
import io
import json
import os
import re
import subprocess
import sys
from datetime import datetime

import requests
from dotenv import load_dotenv
from sqlalchemy import text

RAIZ = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(RAIZ, ".env"))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

from database import engine
from waha_motor import url_waha, headers_waha

NOMBRE_GRUPO = "SEO"
LINEA = "principal"
CLAUDE = os.path.expanduser("~/.local/bin/claude")
MODELO = "sonnet"

PROMPT_RESUMEN = """Este es el análisis semanal de SEO de kmlentes.pe (Markdown):
<<<
{analisis}
>>>

Pendientes del usuario que siguen abiertos (id: texto):
{abiertos}

Pendientes que el usuario ya cerró en las últimas semanas (hecho o descartado): NO los vuelvas a poner, salvo que el
análisis muestre con datos nuevos que sigue igual (en ese caso dilo en el texto):
{cerrados}

Responde SOLO un JSON (sin texto adicional) con:
{{"titulo": "Revisión semanal · <fecha corta>",
 "resumen": "2-3 frases",
 "cifras": ["cifra clave con su cambio", ... (3 a 5)],
 "avances": ["lo que hizo Claude, una línea cada uno", ...],
 "preguntas": ["pregunta para el usuario con la recomendación de Claude", ...],
 "pendientes": [{{"id": id del pendiente abierto si es la MISMA tarea, si no null,
                 "texto": "tarea del usuario, una línea", "prioridad": "alta|media|baja", "como": "cómo hacerlo, una línea"}}, ...]}}
- avances en primera persona («Publiqué…», «Adapté…»): es Claude quien habla.
- preguntas = solo las preguntas que el análisis le hace al usuario (p. ej. búsquedas sin página), con la recomendación; no repitas ahí los pendientes.
- pendientes = solo lo que le toca hacer al usuario según el análisis (sección «Lo que te toca a ti» o similar), en su orden.
- Si un pendiente abierto no aparece en el análisis, no lo incluyas.
- Español claro y breve, sin Markdown."""


# ==========================================
# Tablas y grupo
# ==========================================
def asegurar_tablas():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS seo_pendientes (
            id SERIAL PRIMARY KEY, texto TEXT NOT NULL, como TEXT, prioridad TEXT DEFAULT 'media',
            origen TEXT, estado TEXT NOT NULL DEFAULT 'pendiente', nota TEXT,
            creado TIMESTAMP DEFAULT NOW(), cerrado TIMESTAMP)"""))
        # para = 'usuario' (le toca al usuario) o 'claude' (pedido desde el grupo para la revisión semanal)
        c.execute(text("ALTER TABLE seo_pendientes ADD COLUMN IF NOT EXISTS para TEXT NOT NULL DEFAULT 'usuario'"))
        c.execute(text("CREATE TABLE IF NOT EXISTS ajustes (clave TEXT PRIMARY KEY, valor TEXT)"))


def grupo_id(c=None):
    q = text("SELECT grupo_id FROM grupos_wsp WHERE nombre = :n ORDER BY actualizado DESC LIMIT 1")
    if c is not None:
        return c.execute(q, {"n": NOMBRE_GRUPO}).scalar()
    with engine.connect() as c2:
        return c2.execute(q, {"n": NOMBRE_GRUPO}).scalar()


def enviar(texto, url_imagen=None):
    """Publica en el grupo SEO (con imagen si se da; si la imagen falla, solo texto)."""
    gid = grupo_id()
    if not gid:
        raise RuntimeError(f"no existe el grupo «{NOMBRE_GRUPO}»")
    if url_imagen:
        try:
            from PIL import Image
            img = requests.get(url_imagen, timeout=30)
            img.raise_for_status()
            buf = io.BytesIO()
            Image.open(io.BytesIO(img.content)).convert("RGB").save(buf, format="JPEG", quality=85)
            r = requests.post(f"{url_waha('enviar_imagen')}/api/sendImage", headers=headers_waha(), timeout=60,
                              json={"session": LINEA, "chatId": gid, "caption": texto,
                                    "file": {"mimetype": "image/jpeg", "filename": "imagen.jpg",
                                             "data": base64.b64encode(buf.getvalue()).decode()}})
            if r.status_code in (200, 201):
                return True
            print(f"[seo_grupo] imagen rechazada ({r.status_code}); se manda solo texto")
        except Exception as e:
            print(f"[seo_grupo] imagen falló ({e}); se manda solo texto")
    r = requests.post(f"{url_waha('enviar_texto')}/api/sendText", headers=headers_waha(), timeout=20,
                      json={"session": LINEA, "chatId": gid, "text": texto})
    if r.status_code not in (200, 201):
        raise RuntimeError(f"WAHA respondió {r.status_code}: {r.text[:200]}")
    return True


# ==========================================
# Pendientes
# ==========================================
def abiertos(para="usuario"):
    asegurar_tablas()
    with engine.connect() as c:
        return [dict(r) for r in c.execute(text(
            "SELECT * FROM seo_pendientes WHERE estado = 'pendiente' AND para = :para ORDER BY "
            "CASE prioridad WHEN 'alta' THEN 0 WHEN 'media' THEN 1 ELSE 2 END, id"), {"para": para}).mappings()]


def cerrar_pendiente(id_, estado="hecho", nota=""):
    """Cierra el pendiente #id. Devuelve su texto, o None si no estaba abierto."""
    with engine.begin() as c:
        return c.execute(text("""UPDATE seo_pendientes SET estado = :e, cerrado = NOW(),
                                 nota = CASE WHEN :n = '' THEN nota ELSE COALESCE(nota || ' · ', '') || :n END
                                 WHERE id = :i AND estado = 'pendiente' RETURNING texto"""),
                         {"e": estado, "n": nota or "", "i": id_}).scalar()


def cerrados(dias=45):
    with engine.connect() as c:
        return [f"{r.texto} → {r.estado}{' (' + r.nota + ')' if r.nota else ''}" for r in c.execute(text(
            "SELECT texto, estado, nota FROM seo_pendientes WHERE estado IN ('hecho', 'descartado') AND para = 'usuario' "
            "AND cerrado > NOW() - make_interval(days => :d) ORDER BY cerrado DESC"), {"d": dias})]


def texto_pendientes(lista=None):
    lista = abiertos() if lista is None else lista
    if not lista:
        return "No tienes pendientes de SEO. 🎉"
    ico = {"alta": "🔴", "media": "🟡", "baja": "⚪"}
    return "\n".join(f"{ico.get(p['prioridad'], '•')} *#{p['id']}* {p['texto']}" + (f"\n    _Cómo:_ {p['como']}" if p.get("como") else "")
                     for p in lista)


# ==========================================
# Resumen del reporte semanal
# ==========================================
def _claude_json(prompt):
    r = subprocess.run([CLAUDE, "-p", prompt, "--model", MODELO, "--output-format", "json", "--tools", "",
                        "--strict-mcp-config", "--setting-sources", ""],
                       capture_output=True, text=True, timeout=300, cwd=RAIZ)
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(str(salida.get("result"))[:300])
    m = re.search(r"\{.*\}", salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError(f"respuesta sin JSON: {salida.get('result', '')[:300]}")
    return json.loads(m.group(0))


def resumen(id_reporte=None, publicar=True):
    asegurar_tablas()
    with engine.connect() as c:
        q = "SELECT id, fecha, analisis FROM seo_reportes WHERE analisis IS NOT NULL"
        rep = c.execute(text(q + (" AND id = :i" if id_reporte else " ORDER BY id DESC LIMIT 1")),
                        {"i": id_reporte}).mappings().fetchone()
    if not rep:
        print("[seo_grupo] no hay reporte con análisis")
        return None
    previos = abiertos()
    datos = _claude_json(PROMPT_RESUMEN.format(
        analisis=rep["analisis"][:30000],
        abiertos="\n".join(f"{p['id']}: {p['texto']}" for p in previos) or "(ninguno)",
        cerrados="\n".join(cerrados()) or "(ninguno)"))

    nuevos = []
    if publicar:
        ids_previos = {p["id"] for p in previos}
        usados = set()
        with engine.begin() as c:
            for p in datos.get("pendientes") or []:
                pid = p.get("id") if p.get("id") in ids_previos else None
                if pid:
                    c.execute(text("UPDATE seo_pendientes SET texto = :t, como = :c, prioridad = :p WHERE id = :i"),
                              {"t": p["texto"], "c": p.get("como"), "p": p.get("prioridad") or "media", "i": pid})
                else:
                    pid = c.execute(text("""INSERT INTO seo_pendientes (texto, como, prioridad, origen)
                                            VALUES (:t, :c, :p, :o) RETURNING id"""),
                                    {"t": p["texto"], "c": p.get("como"), "p": p.get("prioridad") or "media",
                                     "o": f"reporte {rep['id']}"}).scalar()
                usados.add(pid)
            # los del reporte anterior que ya no aparecen se dan por resueltos (los agregados a mano no se tocan)
            for p in previos:
                if p["id"] not in usados and (p["origen"] or "").startswith("reporte"):
                    c.execute(text("""UPDATE seo_pendientes SET estado = 'resuelto', cerrado = NOW(),
                                      nota = COALESCE(nota || ' · ', '') || :n WHERE id = :i"""),
                              {"n": f"ya no aparece en el reporte {rep['id']}", "i": p["id"]})
        nuevos = abiertos()
    else:
        nuevos = [{"id": p.get("id") or "?", **p} for p in datos.get("pendientes") or []]

    partes = [f"📈 *SEO · {datos.get('titulo') or 'Revisión semanal'}*", datos.get("resumen") or ""]
    if datos.get("cifras"):
        partes.append("*Cifras*\n" + "\n".join(f"• {x}" for x in datos["cifras"]))
    if datos.get("avances"):
        partes.append("*✅ Lo que hice*\n" + "\n".join(f"• {x}" for x in datos["avances"]))
    if datos.get("preguntas"):
        partes.append("*❓ Preguntas para ti*\n" + "\n".join(f"• {x}" for x in datos["preguntas"]))
    partes.append("*📌 Tus pendientes*\n" + texto_pendientes(nuevos))
    partes.append("_Respóndeme aquí: p. ej. «el #3 ya está», tus respuestas a las preguntas o lo que quieras que haga._")
    msg = "\n\n".join(p for p in partes if p)
    if publicar:
        enviar(msg)
        with engine.begin() as c:
            c.execute(text("""INSERT INTO ajustes (clave, valor) VALUES ('seo_grupo_reporte', :v)
                              ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor"""), {"v": str(rep["id"])})
    print(msg)
    return msg


def si_nuevo():
    asegurar_tablas()
    with engine.connect() as c:
        ultimo = c.execute(text("SELECT MAX(id) FROM seo_reportes WHERE analisis IS NOT NULL")).scalar()
        hecho = c.execute(text("SELECT valor FROM ajustes WHERE clave = 'seo_grupo_reporte'")).scalar()
    if ultimo and (not hecho or int(hecho) < ultimo):
        print(f"[seo_grupo] {datetime.now():%d/%m %H:%M} publicando resumen del reporte {ultimo}")
        resumen(ultimo)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--si-nuevo", action="store_true")
    ap.add_argument("--resumen", nargs="?", const=0, type=int)
    ap.add_argument("--ver", action="store_true")
    ap.add_argument("--avisar")
    a = ap.parse_args()
    if a.si_nuevo:
        si_nuevo()
    elif a.resumen is not None:
        resumen(a.resumen or None, publicar=not a.ver)
    elif a.avisar:
        enviar(a.avisar)
    else:
        ap.print_help()
