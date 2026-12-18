"""
🛒 Publicar lentes NATURALES en Mercado Libre, uno por SKU (decisión del usuario, 18-dic-2026).

  python meli_publicar.py SKU [SKU ...]             → valida con Mercado Libre, NO publica (vista previa)
  python meli_publicar.py --publicar SKU [SKU ...]  → publica

Cada publicación:
  · Categoría «Lentes sin Graduación» (MPE435297), Premium (gold_pro), S/ 99, nuevo, envío gratis (Mercado Envíos).
  · Stock = solo almacén (lo mantiene meli_sync cada 5 minutos).
  · SELLER_SKU = SKU exacto del panel (los que tienen medida van con -0000 = sin medida).
  · Fotos de meli_fotos.py (lente sobre blanco, caja si hay, modelos sin texto).
  · Ficha técnica tomada de la web (mejorar_descripciones.datos_lente).
  · Registro sanitario DIGEMID por marca, desde el ajuste del panel (FreshLady DM23897E, Meetone DM24247E).
Se guarda en la tabla meli_publicaciones (sku → item_id).
"""
import json
import os
import re
import sys

import requests
from dotenv import load_dotenv

RAIZ = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(RAIZ, ".env"))
sys.path[:0] = [RAIZ, os.path.join(RAIZ, "recurrente")]

from sqlalchemy import text  # noqa: E402
from database import engine  # noqa: E402
import meli  # noqa: E402
import meli_fotos  # noqa: E402

CATEGORIA = "MPE435297"
PRECIO = 99
TIPO = "gold_pro"


def registros():
    """Registro sanitario por marca, desde el panel (ajuste promo_lentes → registro_sanitario).
    {"freshlady": "DM23897E", "meetone": "DM24247E", ...}"""
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave = 'promo_lentes'")).scalar()
    d = (json.loads(v) if v else {}).get("registro_sanitario") or {}
    out = {}
    for marca, rs in d.items():
        m = re.search(r"\b(DM\w+)", rs or "", re.I)
        if m:
            out[marca.lower().replace(" ", "")] = m.group(1).upper()
    return out
COLOR_ML = {"marrón": "Marrón", "marron": "Marrón", "miel": "Marrón", "avellana": "Marrón", "café": "Marrón",
            "dorado": "Dorado", "azul": "Azul", "celeste": "Celeste", "gris": "Gris", "verde": "Verde",
            "negro": "Negro", "violeta": "Violeta", "morado": "Violeta", "rosa": "Rosa", "rojo": "Rojo",
            "amarillo": "Amarillo", "blanco": "Blanco", "naranja": "Naranja", "plateado": "Plateado"}


def crear_tabla():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS meli_publicaciones (
            sku TEXT PRIMARY KEY, item_id TEXT, titulo TEXT, precio NUMERIC(10,2), publicado TIMESTAMP DEFAULT NOW())"""))


def ficha(sku):
    import seo_woo
    import mejorar_descripciones as md
    base = re.sub(r"-\d{4}$", "", sku)
    p = seo_woo.conectar_woo().get("products", params={"sku": base, "status": "any"}).json()
    if not p:
        raise RuntimeError(f"{base} no está en la web")
    return md.datos_lente(p[0])


def stock(sku):
    with engine.connect() as c:
        return int(c.execute(text("SELECT COALESCE(stock_interno, 0) FROM Variantes WHERE sku = :s"), {"s": sku}).scalar() or 0)


def titulo(d):
    nombre = d["nombre"] if d["marca"].lower() in d["nombre"].lower() else f"{d['marca']} {d['nombre']}"
    nombre = " ".join(w[:1].upper() + w[1:] for w in nombre.split())
    for pre in ("Lentes De Contacto Naturales ", "Lentes De Contacto ", "Lentes Naturales ", "Lentes "):
        t = pre + nombre
        if len(t) <= 60:
            return t
    return nombre[:60]


def descripcion(d, registro):
    sin_medida = "sin medida (plano), de uso estético"
    filas = [f"Lentes de contacto de color natural {d['nombre']}.",
             "Dan un cambio de color suave y natural a tus ojos, para el día a día.",
             "",
             "CARACTERÍSTICAS",
             f"- Marca: {d['marca']}",
             f"- Modelo: {d['modelo'] or d['nombre']}",
             f"- Color: {d['color']}" if d["color"] else None,
             f"- Diámetro: {d['diametro']}" if d["diametro"] else None,
             f"- Contorno: {d['contorno'].lower()}" if d["contorno"] else None,
             f"- Contenido acuoso: {d['acuoso']}" if d["acuoso"] else None,
             f"- Duración: {d['duracion']} desde que se abre el envase" if d["duracion"] else None,
             f"- Graduación: {sin_medida}",
             f"- Registro sanitario DIGEMID: {registro}" if registro else None,
             "",
             "INCLUYE"] + [f"- {i}" for i in (d["incluye"] or ["Un (1) par de lentes de contacto",
                                                               "Estuche de guardado para las lentillas"])] + [
             "",
             "RECOMENDACIONES DE USO",
             "- Lávate y sécate bien las manos antes de manipular los lentes.",
             "- Usa solución multipropósito para lentes de contacto; nunca agua del caño.",
             "- No duermas con los lentes puestos y respeta las horas de uso diario (máximo 8 horas).",
             "- No compartas tus lentes con otras personas.",
             "- Si sientes molestia o enrojecimiento, retíralos y consulta a un especialista.",
             "",
             "El color final puede variar según el color natural de tus ojos y la luz."]
    return "\n".join(f for f in filas if f is not None)


def atributos(d, sku, registro):
    a = [{"id": "BRAND", "value_name": d["marca"]},
         {"id": "MODEL", "value_name": d["nombre"].replace(d["marca"], "").strip() or d["modelo"]},
         {"id": "LINE", "value_name": d["modelo"]} if d["modelo"] else None,
         {"id": "COLOR", "value_name": d["color"]} if d["color"] else None,
         {"id": "MAIN_COLOR", "value_name": COLOR_ML.get((d["color"] or "").lower())} if COLOR_ML.get((d["color"] or "").lower()) else None,
         {"id": "PAIRS_NUMBER", "value_name": "1"},
         {"id": "INCLUDES_CASE", "value_name": "Sí"},
         {"id": "SELLER_SKU", "value_name": sku},
         {"id": "EMPTY_GTIN_REASON", "value_name": "El producto no tiene código registrado"},
         {"id": "DIGEMID_SANITARY_AUTHORIZATION_NUMBER", "value_name": registro} if registro else None]
    m = re.search(r"(\d+(?:[.,]\d+)?)\s*mm", d["diametro"] or "")
    if m:
        a.append({"id": "DIAMETER", "value_name": f"{m.group(1).replace(',', '.')} mm"})
    if "año" in (d["duracion"] or ""):
        a.append({"id": "DURATION", "value_name": "365 días"})
    return [x for x in a if x]


def subir_foto(ruta):
    with open(ruta, "rb") as f:
        r = requests.post(f"{meli.API}/pictures/items/upload", files={"file": (os.path.basename(ruta), f, "image/jpeg")},
                          headers={"Authorization": f"Bearer {meli.token()}"}, timeout=120)
    if r.status_code >= 400:
        raise RuntimeError(f"no se pudo subir {ruta}: {r.text[:300]}")
    return r.json()["id"]


def armar(sku):
    d = ficha(sku)
    registro = registros().get(d["marca"].lower().replace(" ", ""))
    carpeta = os.path.join(meli_fotos.SALIDA, sku)
    fotos = sorted(os.path.join(carpeta, f) for f in os.listdir(carpeta) if re.fullmatch(r"\d\d\.jpg", f)) \
        if os.path.isdir(carpeta) else []
    if not fotos:
        raise RuntimeError("sin fotos (corre meli_fotos.py)")
    # cuenta con «user products»: ML exige family_name y arma el título él mismo (no acepta title)
    item = {"family_name": titulo(d), "category_id": CATEGORIA, "price": PRECIO, "currency_id": "PEN",
            "available_quantity": stock(sku), "buying_mode": "buy_it_now", "listing_type_id": TIPO,
            "condition": "new", "pictures": [], "attributes": atributos(d, sku, registro),
            "shipping": {"mode": "me2", "local_pick_up": False, "free_shipping": True},
            "sale_terms": [{"id": "WARRANTY_TYPE", "value_name": "Garantía de fábrica"},
                           {"id": "WARRANTY_TIME", "value_name": "2 días"}]}
    return item, fotos, descripcion(d, registro)


def procesar(sku, publicar=False):
    with engine.connect() as c:
        ya = c.execute(text("SELECT item_id FROM meli_publicaciones WHERE sku = :s"), {"s": sku}).scalar()
    if ya:
        return f"ya publicado ({ya})"
    item, fotos, desc = armar(sku)
    if item["available_quantity"] <= 0:
        return "sin stock en almacén: no se publica"
    item["pictures"] = [{"id": subir_foto(f)} for f in fotos]
    if not publicar:
        r = requests.post(f"{meli.API}/items/validate", json=item, timeout=60,
                          headers={"Authorization": f"Bearer {meli.token()}"})
        errores = [] if r.status_code == 204 else [c for c in r.json().get("cause", []) if c.get("type") == "error"] \
            or ([] if r.json().get("cause") else [r.json()])
        estado = "✅ válido" if not errores else f"❌ {json.dumps(errores, ensure_ascii=False)[:500]}"
        return f"{item['family_name']} | stock {item['available_quantity']} | {len(fotos)} fotos | {estado}"
    nuevo = meli.post("/items", item)
    try:
        meli.post(f"/items/{nuevo['id']}/description", {"plain_text": desc})
    except Exception as e:
        print(f"   ⚠️ descripción no guardada: {e}")
    with engine.begin() as c:
        c.execute(text("INSERT INTO meli_publicaciones (sku, item_id, titulo, precio) VALUES (:s, :i, :t, :p)"),
                  {"s": sku, "i": nuevo["id"], "t": nuevo.get("title") or item["family_name"], "p": PRECIO})
    return f"✅ publicado {nuevo['id']} {nuevo.get('permalink')}"


if __name__ == "__main__":
    crear_tabla()
    pub = "--publicar" in sys.argv
    for s in [a for a in sys.argv[1:] if not a.startswith("--")]:
        try:
            print(f"{s}: {procesar(s, pub)}", flush=True)
        except Exception as e:
            print(f"{s}: ERROR {e}", flush=True)
