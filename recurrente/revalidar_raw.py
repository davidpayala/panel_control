"""
✔️ Vuelve a verificar, con las reglas ACTUALES de buscar_raw.verificar_color, las RAW halladas por la
búsqueda (nocturna o pasada completa). Las que no pasan se quitan de imagenes_raw y quedan en busqueda_raw
como 'descartada' con el motivo (vuelven a la lista de fotos sin RAW).

Uso:
    .venv/bin/python recurrente/revalidar_raw.py [--procesos 6] [--simular]
"""
import io
import os
import sys
from multiprocessing import Pool

_raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _raiz)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import requests
from PIL import Image
from sqlalchemy import text

import buscar_raw as br
from database import engine
from regenerar_imagenes import ruta_raw


def _init():
    os.nice(10)


def _revisar(fila):
    bid, sku, media, src, raw = fila
    try:
        im_web = Image.open(io.BytesIO(requests.get(src, headers=br.UA, timeout=60).content)).convert("RGB")
        cand = Image.open(ruta_raw(raw))
        n, H = br.comparar(br.rasgos_objetivo(im_web), br.rasgos(cand))
        if not n:
            return bid, sku, media, raw, False, "ya no coincide la forma (pocos puntos)"
        ok, _, _, motivo = br.verificar_color(im_web, cand, H)
        return bid, sku, media, raw, ok, motivo
    except Exception as e:
        return bid, sku, media, raw, None, f"error: {str(e)[:120]}"


def main():
    args = sys.argv[1:]
    procesos = int(args[args.index("--procesos") + 1]) if "--procesos" in args else 6
    simular = "--simular" in args
    with engine.connect() as c:
        filas = c.execute(text("""SELECT b.id, b.sku, b.wp_media_id, b.img_src, b.raw FROM busqueda_raw b
                                  JOIN imagenes_raw r ON r.wp_media_id = b.wp_media_id AND r.raw = b.raw
                                  WHERE b.resultado IN ('local', 'web')""")).fetchall()
    print(f"✔️ Revisando {len(filas)} RAW halladas por la búsqueda…", flush=True)
    quedan, fuera, errores = 0, [], 0
    with Pool(procesos, initializer=_init) as pool:
        for bid, sku, media, raw, ok, motivo in pool.imap_unordered(_revisar, [tuple(f) for f in filas]):
            if ok is None:
                errores += 1
            elif ok:
                quedan += 1
            else:
                fuera.append((bid, sku, media, raw, motivo))
    print(f"   ✅ siguen válidas: {quedan} · ❌ descartadas: {len(fuera)} · errores: {errores}")
    for x in fuera[:40]:
        print(f"   ❌ {x[1]}: {x[4]}")
    if simular:
        return
    with engine.begin() as c:
        for bid, sku, media, raw, motivo in fuera:
            c.execute(text("DELETE FROM imagenes_raw WHERE wp_media_id = :m AND raw = :r"), {"m": media, "r": raw})
            c.execute(text("UPDATE busqueda_raw SET resultado = 'descartada', detalle = :d WHERE id = :i"),
                      {"d": motivo[:500], "i": bid})
    br.actualizar_estado_fotos()
    print("🏁 registro actualizado")


if __name__ == "__main__":
    main()
