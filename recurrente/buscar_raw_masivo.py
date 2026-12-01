"""
📚 Pasada completa (una vez, o cuando se agregue una biblioteca grande): busca la RAW de TODAS las fotos
publicadas que no la tienen, solo en la biblioteca local (proveedor + presentaciones). Sin internet, sin costo.
Usa la misma verificación que buscar_raw.py (misma foto + mismo color y dibujo del iris).
No marca "no encontrada": esas fotos siguen en la búsqueda nocturna con Yandex.

Uso:
    .venv/bin/python recurrente/buscar_raw_masivo.py [--procesos 6] [--limite 50] [--simular]
"""
import io
import os
import sys
import time
from multiprocessing import Pool

_raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _raiz)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import requests
from PIL import Image
from sqlalchemy import text

import buscar_raw as br
import seo_woo
from database import engine

_CACHE = None


def _init():
    global _CACHE
    os.nice(10)
    _CACHE = br.cache_local()
    br.log = lambda m: None                     # en los procesos hijos no se imprime el detalle


def _trabajo(t):
    """(sku, pos, img) → resultado o None. Corre en un proceso hijo."""
    sku, pos, img = t
    try:
        im_web = Image.open(io.BytesIO(requests.get(img["src"], headers=br.UA, timeout=60).content)).convert("RGB")
        obj = br.rasgos_objetivo(im_web)
        n, ruta, H = br.buscar_local(obj, _CACHE, im_web)
        if not ruta:
            return {"sku": sku, "pos": pos, "img": img, "ok": False}
        tam = Image.open(ruta).size
        cx, cy, z = br.encuadre(im_web.size, H, tam)
        return {"sku": sku, "pos": pos, "img": img, "ok": True, "raw": br.raw_rel(ruta), "centro": (cx, cy),
                "zoom": z, "n": n, "tam": tam}
    except Exception as e:
        return {"sku": sku, "pos": pos, "img": img, "ok": False, "error": str(e)[:150]}


def main():
    args = sys.argv[1:]
    procesos = int(args[args.index("--procesos") + 1]) if "--procesos" in args else 6
    limite = int(args[args.index("--limite") + 1]) if "--limite" in args else 0
    simular = "--simular" in args
    br.log(f"📚 Pasada completa en la biblioteca local · {procesos} procesos")
    br.cache_local()                              # índice al día antes de repartir
    w = seo_woo.conectar_woo()
    with engine.begin() as c:
        c.execute(text(br.SQL))
        con_raw = {r[0] for r in c.execute(text("SELECT wp_media_id FROM imagenes_raw WHERE wp_media_id IS NOT NULL"))}
    trabajos, productos = [], {}
    for p in seo_woo.descargar_productos(w):
        cats = " ".join(c["slug"] for c in p["categories"])
        if p["status"] != "publish" or not ("natural" in cats or "fantasia" in cats) or not p.get("sku"):
            continue
        for pos, img in enumerate(p["images"]):
            if img["id"] not in con_raw:
                productos[p["sku"]] = p
                trabajos.append((p["sku"], pos, {"id": img["id"], "src": img["src"]}))
    if limite:
        trabajos = trabajos[:limite]
    br.log(f"   {len(trabajos)} fotos sin RAW")
    t0, hechos, encontradas, errores = time.time(), 0, 0, 0
    with Pool(procesos, initializer=_init) as pool:
        for r in pool.imap_unordered(_trabajo, trabajos):
            hechos += 1
            if r.get("error"):
                errores += 1
            if r["ok"]:
                encontradas += 1
                br.guardar(productos[r["sku"]], r["pos"], r["img"], r["raw"], r["centro"], r["zoom"], r["n"],
                           r["tam"], "local", "pasada completa", simular)
            if hechos % 25 == 0:
                rest = (time.time() - t0) / hechos * (len(trabajos) - hechos)
                br.log(f"   … {hechos}/{len(trabajos)} revisadas · {encontradas} encontradas · faltan ~{rest / 60:.0f} min")
    br.log(f"🏁 {encontradas} de {len(trabajos)} fotos con RAW encontrada en la biblioteca ({errores} con error al bajar)")
    if not simular:
        br.actualizar_estado_fotos()


if __name__ == "__main__":
    main()
