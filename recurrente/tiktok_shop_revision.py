"""🛍️ Revisión mensual: ¿TikTok ya permite vender / enlazar productos desde Perú?

Claude (sonnet, con búsqueda web) revisa si TikTok Shop, el escaparate (Showcase), enlaces de producto en
videos, afiliados u otra función de compra ya están disponibles para vendedores peruanos. Avisa al grupo
WhatsApp «Redes sociales» (antes «Tiktok»): con detalle si hay novedad, una línea si sigue igual.
El último resultado se guarda en ajustes (clave tiktok_shop_revision) para comparar mes a mes.

Cron: día 3 de cada mes, 11:17.  Prueba sin enviar: --seco
"""
import datetime
import json
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402

CLAUDE = os.path.expanduser("~/.local/bin/claude")
CLAVE = "tiktok_shop_revision"


def anterior():
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {"k": CLAVE}).scalar()
    try:
        return json.loads(v) if v else {}
    except ValueError:
        return {}


def guardar(d):
    with engine.begin() as c:
        c.execute(text("""INSERT INTO ajustes (clave, valor) VALUES (:k, :v)
            ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor"""), {"k": CLAVE, "v": json.dumps(d, ensure_ascii=False)})


def revisar(prev):
    hoy = datetime.date.today().isoformat()
    previo = prev.get("resumen") or "Al 21-dic-2026: TikTok Shop NO disponible en Perú (en Latinoamérica solo México y Brasil); " \
                                    "sin enlaces de producto en videos; solo enlace en el perfil y anuncios con enlace a la web."
    prompt = f"""Revisión mensual de TikTok Shop para una tienda peruana (hoy es {hoy}).
Somos KM Lentes (@km.lentes), vendemos lentes de contacto de color en Perú con tienda propia WooCommerce (kmlentes.pe).

Busca en la web (fuentes oficiales primero: seller.tiktok.com, newsroom.tiktok.com, ads.tiktok.com/help,
support.tiktok.com; luego prensa peruana/latinoamericana reciente) si ya está disponible PARA VENDEDORES EN PERÚ
alguna de estas opciones:
1. TikTok Shop (Seller Center para tiendas peruanas).
2. Enlaces o etiquetas de producto en videos o LIVE (bolsita de compra) sin TikTok Shop.
3. Escaparate / Showcase / pestaña de tienda en el perfil.
4. Catálogo conectado a TikTok Ads (anuncios de catálogo / Shopping Ads) disponible en Perú, o integración con WooCommerce.
5. Cualquier otra función nueva para vender o enlazar productos desde TikTok en Perú.

Lo que sabíamos el mes pasado: {previo}

Sé estricto: solo cuenta como novedad algo anunciado oficialmente o reportado por prensa seria, que aplique a Perú
y que sea posterior a lo que sabíamos. Rumores van aparte. Considera categorías restringidas (lentes de contacto
pueden ser producto sanitario regulado) si encuentras información.

Responde al final SOLO con un JSON:
{{"novedad": true/false,
  "resumen": "estado actual en 1-2 frases (para comparar el próximo mes)",
  "detalle": "si hay novedad: qué cambió, desde cuándo, requisitos y primer paso para activarlo (máx. 6 líneas). Si no, vacío",
  "rumores": "solo rumores NUEVOS o importantes, máx. 2 frases cortas, o vacío",
  "fuentes": ["url", ...]}}"""
    r = subprocess.run([CLAUDE, "-p", "--model", "sonnet", "--output-format", "json",
                        "--tools", "WebSearch,WebFetch", "--allowedTools", "WebSearch,WebFetch"],
                       input=prompt, capture_output=True, text=True, timeout=1500, cwd="/tmp")
    salida = json.loads(r.stdout or "{}")
    m = re.search(r"\{.*\}", salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError("Claude no devolvió JSON: " + (r.stdout or r.stderr)[:500])
    return json.loads(m.group(0))


def mensaje(d):
    if d.get("novedad"):
        t = ("🛍️ *TikTok Shop / venta en TikTok — ¡HAY NOVEDAD!*\n\n"
             f"{d.get('resumen', '')}\n\n{d.get('detalle', '')}")
    else:
        t = f"🛍️ *Revisión mensual TikTok Shop:* sin novedades para Perú.\n{d.get('resumen', '')}"
    if d.get("rumores"):
        t += f"\n\n👀 Rumores: {d['rumores']}"
    fuentes = [f for f in d.get("fuentes", []) if isinstance(f, str)][:4]
    if fuentes and d.get("novedad"):
        t += "\n\nFuentes:\n" + "\n".join(fuentes)
    return t


def main():
    seco = "--seco" in sys.argv
    prev = anterior()
    d = revisar(prev)
    t = mensaje(d)
    print(datetime.datetime.now().isoformat(timespec="minutes"), json.dumps(d, ensure_ascii=False))
    if seco:
        print("--- (seco, no se envía) ---\n" + t)
        return
    from videos import tiktok
    with engine.connect() as c:
        cfg = tiktok.config(c)
    tiktok.avisar_grupo(cfg, t)
    d["fecha"] = datetime.date.today().isoformat()
    guardar(d)


if __name__ == "__main__":
    main()
