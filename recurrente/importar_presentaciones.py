"""
📑 Extrae las fotos de los PowerPoint (.pptx, y .prdx que es el mismo formato) que el usuario deja en el Synology
   (Neko/Panel-Control/Presentaciones/) y las suma a la biblioteca de RAW.

Un .pptx es un zip: cada imagen insertada está tal cual en ppt/media/ (con la resolución con que se pegó).
  · se copian al servidor en /home/panel-control/biblioteca_presentaciones/<presentación>/
    y al Synology en Imagenes/RAW presentaciones/<presentación>/
  · se omiten íconos/logos (lado menor < 300 px o < 15 KB), formatos vectoriales (emf/wmf) y duplicados exactos
  · cada presentación se procesa una sola vez (registro en biblioteca_presentaciones/procesadas.json;
    si se reemplaza el archivo por otro de distinto tamaño, se vuelve a procesar)

Después, buscar_raw.py las usa como biblioteca local (antes de buscar en Yandex).

Uso:
    .venv/bin/python recurrente/importar_presentaciones.py
"""
import hashlib
import io
import json
import os
import re
import shlex
import subprocess
import sys
import zipfile

from PIL import Image

_raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, _raiz)
import imagenes_producto as ip

NAS_PRES = "/volume1/Neko/Panel-Control/Presentaciones"
BIBLIOTECA = "/home/panel-control/biblioteca_presentaciones"
REGISTRO = os.path.join(BIBLIOTECA, "procesadas.json")
TMP = "/home/panel-control/tmp_presentaciones"
MIN_LADO, MIN_BYTES = 300, 15000


def ssh(cmd, **kw):
    return subprocess.run(["ssh", "-o", "BatchMode=yes", ip.NAS_SSH, cmd], capture_output=True, text=True, **kw)


def listar():
    r = ssh(f"find {shlex.quote(NAS_PRES)} -type f \\( -iname '*.pptx' -o -iname '*.prdx' -o -iname '*.potx' \\) -printf '%s\\t%p\\n'", timeout=120)
    if r.returncode:
        raise RuntimeError(r.stderr[-300:])
    return [(int(t), p) for t, p in (l.split("\t", 1) for l in r.stdout.splitlines() if "\t" in l)]


def nombre_carpeta(ruta):
    base = os.path.splitext(os.path.relpath(ruta, NAS_PRES))[0]
    return re.sub(r"[^\w\-. ()&]+", "_", base).strip(" ._")[:80]


def main():
    os.makedirs(BIBLIOTECA, exist_ok=True)
    os.makedirs(TMP, exist_ok=True)
    try:
        hechas = json.load(open(REGISTRO))
    except (OSError, ValueError):
        hechas = {}
    vistos = set()
    for raiz, _, archivos in os.walk(BIBLIOTECA):
        for a in archivos:
            if a.endswith((".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tif", ".tiff")):
                vistos.add(a.split("__")[0])                # nombre = <md5>__<original>
    total_nuevas = 0
    for tam, ruta in listar():
        if hechas.get(ruta) == tam:
            continue
        carpeta = nombre_carpeta(ruta)
        local = os.path.join(TMP, "actual.pptx")
        print(f"📑 {os.path.basename(ruta)} ({tam / 1e6:.0f} MB)…", flush=True)
        with open(local, "wb") as f:
            r = subprocess.run(["ssh", "-o", "BatchMode=yes", ip.NAS_SSH, f"cat {shlex.quote(ruta)}"],
                               stdout=f, stderr=subprocess.PIPE, timeout=3600)
        if r.returncode or os.path.getsize(local) != tam:
            print(f"   ❌ no se pudo copiar: {r.stderr.decode(errors='ignore')[-200:]}")
            continue
        nuevas = omitidas = 0
        destino = os.path.join(BIBLIOTECA, carpeta)
        try:
            z = zipfile.ZipFile(local)
        except zipfile.BadZipFile:
            print("   ❌ no es un .pptx válido")
            hechas[ruta] = tam
            continue
        for info in z.infolist():
            if not info.filename.startswith("ppt/media/") or info.file_size < MIN_BYTES:
                continue
            ext = os.path.splitext(info.filename)[1].lower()
            if ext in (".emf", ".wmf", ".svg", ".mp4", ".mov", ".wav", ".mp3", ".m4a", ".wdp"):
                continue
            datos = z.read(info)
            md5 = hashlib.md5(datos).hexdigest()
            if md5 in vistos:
                omitidas += 1
                continue
            try:
                im = Image.open(io.BytesIO(datos))
                if min(im.size) < MIN_LADO:
                    continue
            except Exception:
                continue
            vistos.add(md5)
            os.makedirs(destino, exist_ok=True)
            archivo = f"{md5}__{os.path.basename(info.filename)}"
            open(os.path.join(destino, archivo), "wb").write(datos)
            nuevas += 1
        z.close()
        os.remove(local)
        total_nuevas += nuevas
        print(f"   ✅ {nuevas} fotos nuevas ({omitidas} repetidas)", flush=True)
        # copia al Synology (tar por SSH)
        if nuevas:
            q = shlex.quote(f"{ip.NAS_IMAGENES}/RAW presentaciones/{carpeta}")
            tar = subprocess.Popen(["tar", "-C", destino, "-cf", "-", "."], stdout=subprocess.PIPE)
            subprocess.run(["ssh", "-o", "BatchMode=yes", ip.NAS_SSH, f"mkdir -p {q} && tar -xf - -C {q}"],
                           stdin=tar.stdout, check=False, timeout=3600)
            tar.wait()
        hechas[ruta] = tam
        json.dump(hechas, open(REGISTRO, "w"), ensure_ascii=False, indent=1)
    print(f"🏁 {total_nuevas} fotos nuevas en la biblioteca de presentaciones")


if __name__ == "__main__":
    main()
