"""
🛒 Mercado Libre: stock y nombres de variantes desde el panel.

  python meli_sync.py            → muestra lo que cambiaría (no toca nada)
  python meli_sync.py --aplicar  → actualiza Mercado Libre
  python meli_sync.py --nombres  → además renombra las variantes con el nombre de la web

Reglas (18-dic-2026):
  · Stock = solo almacén (variantes.stock_interno; si el SKU tiene medidas, la suma).
    El stock del proveedor NO va a Mercado Libre.
  · Variante «Aleatorio» (SKU base sin letra, p.ej. FL002) = suma del resto de la publicación;
    el vendedor elige qué color mandar.
  · Nombre de variante = el de la web sin «Lentes de Contacto Fantasía» ni el código,
    p.ej. «Sharingan Triple Tomoe». El SKU no cambia.
  · Mercado Libre borra las variantes que no se envían en un PUT, así que siempre van todas.
"""
import os
import re
import sys

import psycopg2
from dotenv import load_dotenv

_raiz = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(_raiz, ".env"))
sys.path[:0] = [_raiz, os.path.join(_raiz, "recurrente")]

import meli

USER_ID = 130521325
ALEATORIO = "Aleatorio"


def _sku(v):
    for a in v.get("attributes", []):
        if a["id"] == "SELLER_SKU":
            return (a.get("value_name") or "").strip()
    return ""


def stock_panel(cur, sku):
    cur.execute("select coalesce(sum(greatest(stock_interno,0)),0), count(*) from variantes "
                "where sku=%s or sku like %s", (sku, sku + "-%"))
    total, n = cur.fetchone()
    return int(total) if n else None


def aleatorios_pendientes(cur, base):
    """Unidades «Aleatorio» ya vendidas en ML cuyo color aún no se eligió (no se descontaron del panel)."""
    try:
        cur.execute("select pendiente_color from pedidos_ml where pendiente_color is not null")
    except psycopg2.Error:
        cur.connection.rollback()
        return 0
    n = 0
    for (pc,) in cur.fetchall():
        for p in pc.split(";"):
            b, c, _ = p.split(":")
            if b == base:
                n += int(c)
    return n


def nombres_web(skus):
    import seo_woo
    w = seo_woo.conectar_woo()
    out = {}
    for s in skus:
        p = w.get("products", params={"sku": s, "status": "any"}).json()
        if p:
            n = re.sub(r"\s*\([^)]*\)\s*$", "", p[0]["name"])
            n = re.sub(r"^Lentes? de Contacto( Fantas[ií]a)?\s+", "", n, flags=re.I)
            out[s] = n.strip()[:60]
    return out


def publicaciones():
    ids, desde = [], 0
    while True:
        r = meli.get(f"/users/{USER_ID}/items/search", offset=desde, limit=50)
        ids += r["results"]
        desde += 50
        if desde >= r["paging"]["total"]:
            return ids


def sincronizar(aplicar=False, renombrar=False, log=print):
    cur = psycopg2.connect(os.environ["DATABASE_URL"]).cursor()
    cambios = 0
    for item_id in publicaciones():
        it = meli.get(f"/items/{item_id}", include_attributes="all")
        if it["status"] not in ("active", "paused"):
            continue
        if not it.get("variations"):
            # publicación de un solo SKU (naturales): SELLER_SKU a nivel de publicación
            sku = _sku(it)
            nuevo = stock_panel(cur, sku) if sku else None
            if nuevo is None:
                log(f"{item_id} {it['title']}: ⚠️ sin SKU del panel, se deja igual")
            elif nuevo != it["available_quantity"]:
                log(f"{item_id} {it['title']} ({sku}): stock {it['available_quantity']} → {nuevo}")
                cambios += 1
                if aplicar:
                    meli.put(f"/items/{item_id}", {"available_quantity": nuevo})
            continue
        vars_ = it["variations"]
        skus = {v["id"]: _sku(v) for v in vars_}
        stock = {vid: stock_panel(cur, s) if s else None for vid, s in skus.items()}
        # «Aleatorio» o SKU base que no está en el panel: suma de los demás
        for v in vars_:
            nombre = v["attribute_combinations"][0].get("value_name", "") if v["attribute_combinations"] else ""
            if stock[v["id"]] is None and (nombre == ALEATORIO or re.fullmatch(r"[A-Z]+\d+", skus[v["id"]])):
                stock[v["id"]] = max(0, sum(q for k, q in stock.items() if k != v["id"] and q is not None)
                                     - aleatorios_pendientes(cur, skus[v["id"]]))
        web = nombres_web([s for s in skus.values() if s]) if renombrar else {}

        cuerpo, hay = [], False
        log(f"{item_id} {it['title']}")
        for v in vars_:
            sku, actual = skus[v["id"]], v["available_quantity"]
            nuevo = stock[v["id"]]
            comb = v["attribute_combinations"][0]
            nombre = comb.get("value_name", "")
            fila = {"id": v["id"]}
            nota = []
            if nuevo is None:
                nota.append("⚠️ SKU no está en el panel, se deja igual")
            elif nuevo != actual:
                fila["available_quantity"] = nuevo
                nota.append(f"stock {actual} → {nuevo}")
            nombre_nuevo = web.get(sku)
            if renombrar and nombre != ALEATORIO and nombre_nuevo and nombre_nuevo != nombre:
                fila["attribute_combinations"] = [{"id": comb["id"], "value_name": nombre_nuevo}]
                nota.append(f"nombre «{nombre}» → «{nombre_nuevo}»")
            if len(fila) > 1:
                hay = True
            cuerpo.append(fila)
            log(f"   {sku or '(sin SKU)':8} {nombre[:28]:28} ML={actual:3}  {'; '.join(nota) or 'ok'}")
        if hay:
            cambios += 1
            if aplicar:
                try:
                    r = meli.put(f"/items/{item_id}", {"variations": cuerpo})
                except RuntimeError as e:
                    if "has_bids" not in str(e):
                        raise
                    # ML no deja renombrar variantes que ya tuvieron ventas: va solo el stock
                    for f in cuerpo:
                        f.pop("attribute_combinations", None)
                    r = meli.put(f"/items/{item_id}", {"variations": cuerpo})
                    log("   ⚠️ Mercado Libre no deja renombrar variantes con ventas: solo stock")
                log(f"   ✅ actualizado ({r.get('status')})")
    log(f"{'Aplicado' if aplicar else 'Simulación'}: {cambios} publicaciones con cambios")
    return cambios


if __name__ == "__main__":
    sincronizar(aplicar="--aplicar" in sys.argv, renombrar="--nombres" in sys.argv)
