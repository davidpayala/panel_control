"""
🔁 Regenera las fotos de kmlentes.pe desde sus RAW con el diseño ACTUAL (generar_imagenes.componer).

Para cambiar el diseño: se edita componer() en recurrente/generar_imagenes.py (marco, título, código…),
se corre este script en simulación para ver cómo quedan y luego con --aplicar para publicarlas.

Usa el registro imagenes_raw (ver registrar_raw.py): cada foto de la web con su RAW, encuadre y título.
  · título: el guardado al subirla, o «Modelo Color» del panel
  · diámetro y código: los del panel (lentes con medida: código sin -0000)
  · la RAW se toma del servidor; si no está, se baja del Synology

Simulación: guarda las imágenes nuevas en /home/panel-control/imagenes_km/regeneradas/<fecha>/ para revisarlas.
--aplicar:  sube cada imagen nueva a WordPress y la pone en el MISMO lugar de la galería que la foto que
            reemplaza (las fotos viejas quedan en la biblioteca de medios, no se borran).

Uso:
    .venv/bin/python recurrente/regenerar_imagenes.py [--sku NL193A,NL194A] [--limite 20]
    .venv/bin/python recurrente/regenerar_imagenes.py --aplicar [--sku ...]
"""
import os
import shlex
import subprocess
import sys
from collections import defaultdict
from datetime import datetime

_raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _raiz not in sys.path:
    sys.path.insert(0, _raiz)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from sqlalchemy import text
from database import engine
import imagenes_producto as ip

RAW_PROVEEDOR = "/home/panel-control/catalogo_proveedor"
SALIDA = "/home/panel-control/imagenes_km/regeneradas"


def _arg(nombre):
    for i, a in enumerate(sys.argv):
        if a.startswith(nombre + "="):
            return a.split("=", 1)[1]
        if a == nombre and i + 1 < len(sys.argv):
            return sys.argv[i + 1]
    return ""


def titulo_panel(modelo, color):
    t = " ".join(f"{modelo or ''} {color or ''}".split())
    return " ".join(w.capitalize() if w.isupper() and len(w) > 3 else w[:1].upper() + w[1:] for w in t.split())


def ruta_raw(raw):
    """Ruta local de la RAW; si no está en el servidor la baja del Synology."""
    origen, resto = raw.split("/", 1)
    if origen == "proveedor":
        local, nas = os.path.join(RAW_PROVEEDOR, resto), f"{ip.NAS_IMAGENES}/RAW proveedor/{resto}"
    elif origen == "presentacion":                     # extraídas de los PowerPoint (importar_presentaciones.py)
        local = os.path.join("/home/panel-control/biblioteca_presentaciones", resto)
        nas = f"{ip.NAS_IMAGENES}/RAW presentaciones/{resto}"
    elif origen == "encontrada":                       # halladas por buscar_raw.py
        local = os.path.join("/home/panel-control/imagenes_km/raw_encontradas", resto)
        nas = f"{ip.NAS_IMAGENES}/RAW encontradas/{resto}"
    else:
        local, nas = os.path.join(ip.LOCAL, resto), f"{ip.NAS_IMAGENES}/{resto}"
    if not os.path.exists(local):
        os.makedirs(os.path.dirname(local), exist_ok=True)
        with open(local, "wb") as f:
            subprocess.run(["ssh", "-o", "BatchMode=yes", ip.NAS_SSH, f"cat {shlex.quote(nas)}"],
                           stdout=f, check=True, timeout=300)
    return local


def registros(skus=None):
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT r.*, p.modelo, p.nombre, p.diametro
            FROM imagenes_raw r
            LEFT JOIN LATERAL (SELECT p.modelo, p.nombre, p.diametro FROM Variantes v JOIN Productos p USING (id_producto)
                               WHERE v.sku = r.sku OR v.sku ~ ('^' || r.sku || '-[0-9]{4}$') LIMIT 1) p ON TRUE
            ORDER BY r.sku, r.posicion""")).mappings().all()
    return [dict(f) for f in filas if not skus or f["sku"] in skus]


def main():
    aplicar = "--aplicar" in sys.argv
    skus = {s.strip().upper() for s in _arg("--sku").split(",") if s.strip()}
    limite = int(_arg("--limite") or 0)
    regs = registros(skus)
    if limite:
        regs = regs[:limite]
    carpeta = os.path.join(SALIDA, datetime.now().strftime("%Y%m%d_%H%M%S"))
    os.makedirs(carpeta, exist_ok=True)
    print(f"{'APLICANDO' if aplicar else 'SIMULACIÓN'} · {len(regs)} imágenes con RAW · vista previa en {carpeta}")

    nuevas, errores = defaultdict(list), []
    for r in regs:
        try:
            im = ip.abrir_raw(open(ruta_raw(r["raw"]), "rb").read())
            centro = (r["centro_x"], r["centro_y"]) if r["centro_x"] is not None else None
            titulo = r["titulo"] or titulo_panel(r["modelo"], r["nombre"])
            km, modo = ip.generar_km(im, r["sku"], titulo, r["diametro"], centro=centro, zoom=r["zoom"] or 1.0)
            destino = os.path.join(carpeta, f"{r['sku']}_{r['posicion']}.webp")
            km.save(destino, "WEBP", quality=88)
            nuevas[r["sku"]].append((r, destino))
        except Exception as e:
            errores.append((r["sku"], r["raw"], str(e)[:120]))
    print(f"🖼️ {sum(len(v) for v in nuevas.values())} generadas · {len(errores)} con error")
    for e in errores[:20]:
        print("   ❌", e)
    if not aplicar:
        print("Revisa las imágenes y vuelve a correr con --aplicar para publicarlas.")
        return

    hechos, sin_lugar = 0, []
    for sku, lista in nuevas.items():
        prod, gal = ip.leer_galeria(sku)
        if not prod:
            sin_lugar += [f"{sku} (no está en la web)"]
            continue
        ids = [g["id"] for g in gal]
        cambios = []
        for r, ruta in lista:
            if r["wp_media_id"] not in ids:
                sin_lugar.append(f"{sku} foto {r['posicion']} (ya no está en la galería)")
                continue
            pos = ids.index(r["wp_media_id"])
            alt = prod["name"] if pos == 0 else f"{prod['name']} - foto {pos + 1}"
            mid, _ = ip.subir_a_wordpress(open(ruta, "rb").read(), f"{sku}_{pos + 1}.webp", alt, prod["name"])
            ids[pos] = mid
            cambios.append((r["id"], mid))
        if cambios:
            ip.guardar_orden(prod, ids)
            with engine.begin() as c:
                for rid, mid in cambios:
                    c.execute(text("UPDATE imagenes_raw SET wp_media_id = :m, actualizado = NOW() WHERE id = :i"),
                              {"m": mid, "i": rid})
            hechos += len(cambios)
            print(f"   ✅ {sku}: {len(cambios)} foto(s) reemplazada(s)")
    print(f"✅ {hechos} fotos publicadas con el diseño nuevo · sin lugar en la web: {len(sin_lugar)}")
    for x in sin_lugar[:30]:
        print("   ↷", x)


if __name__ == "__main__":
    main()
