#!/home/panel-control/panel-control/.venv/bin/python
"""
archivo_nas.py — Deja liviano el servidor: lo reciente queda en el disco (lectura rápida) y lo viejo pasa al Synology.
(Pedido del usuario, 21-dic-2026, antes de mudar el servidor a Contabo.)

Cómo funciona (cron diario 03:20):
  1. Para cada carpeta de CARPETAS busca archivos multimedia con más de N días sin cambios.
  2. Los copia al Synology por SSH (tar), en /volume1/Neko/Panel-Control/Archivo/<nombre>/<misma ruta relativa>.
  3. Compara el sha256 de cada archivo en los dos lados; solo si coincide borra la copia local.
  4. Anota cada archivo en la tabla archivo_nas (ruta local, ruta en el NAS, tamaño, sha256, fecha).
  Si el Synology no responde, no borra nada.

Traer de vuelta un archivo (o una carpeta entera) que ya pasó al Synology:
    ./recurrente/archivo_nas.py traer /home/panel-control/videos_auto/2026-11-27/video.mp4
    ./recurrente/archivo_nas.py traer /home/panel-control/videos_auto/2026-11-27     # todo lo de esa carpeta
  o desde Python:  from recurrente.archivo_nas import traer;  traer(ruta)   (devuelve la ruta local o None)

Otros usos:
    ./recurrente/archivo_nas.py --prueba     # solo muestra qué se movería y cuánto pesa
    ./recurrente/archivo_nas.py resumen      # cuánto hay archivado por carpeta

En .env (opcional):  NAS_SSH=synology-respaldo   NAS_ARCHIVO=/volume1/Neko/Panel-Control/Archivo
"""
import hashlib
import os
import shlex
import subprocess
import sys
import time
from datetime import datetime

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)
from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402

CASA = os.path.expanduser("~")
NAS_SSH = os.getenv("NAS_SSH", "synology-respaldo")
NAS_ARCHIVO = os.getenv("NAS_ARCHIVO", "/volume1/Neko/Panel-Control/Archivo").rstrip("/")
MEDIA = {".mp4", ".mov", ".webm", ".jpg", ".jpeg", ".png", ".webp", ".gif", ".img"}

# (nombre en el NAS, carpeta local, días que se queda en el servidor, extensiones o None = MEDIA)
CARPETAS = [
    ("videos_auto", f"{CASA}/videos_auto", 10, None),          # videos diarios: se publican el mismo día; a los 10 días pasan
                                                               # al NAS (videos_diarios.py borra las carpetas de más de 14 días)
    ("recap_navidad", f"{CASA}/recap_navidad", 20, None),      # recaps por cliente (solo mp4/jpg; el json/xlsx se quedan)
    ("shalom_capturas", f"{CASA}/shalom_capturas", 30, None),
    ("sunat_capturas", f"{CASA}/sunat_capturas", 30, None),
    ("claude_sesiones", f"{CASA}/.claude/projects", 30, {".jsonl"}),   # registros de sesiones (claude_consumo ya los importó)
]
LOTE = 300
NO_TOCAR = {"memory", "_cache", "cache", ".cache"}


def log(msg):
    print(f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}", flush=True)


def ssh(cmd, entrada=None, timeout=900):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", NAS_SSH, cmd],
                       input=entrada, capture_output=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"Synology: {r.stderr.decode(errors='ignore')[-300:]}")
    return r.stdout.decode(errors="ignore")


def sha_local(ruta):
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def asegurar_tabla():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS archivo_nas (
            ruta_local TEXT PRIMARY KEY, carpeta TEXT, ruta_nas TEXT, bytes BIGINT, sha256 TEXT,
            modificado TIMESTAMP, archivado TIMESTAMP DEFAULT NOW(), traido TIMESTAMP)"""))


def candidatos(base, dias, exts):
    limite = time.time() - dias * 86400
    exts = exts or MEDIA
    for raiz, dirs, archivos in os.walk(base):
        dirs[:] = [d for d in dirs if d not in NO_TOCAR]    # memoria de Claude y cachés (se regeneran solas)
        for a in archivos:
            ruta = os.path.join(raiz, a)
            if os.path.splitext(a)[1].lower() not in exts or a.endswith(".parcial"):
                continue
            try:
                st = os.lstat(ruta)
            except FileNotFoundError:
                continue
            if os.path.isfile(ruta) and not os.path.islink(ruta) and st.st_mtime < limite:
                yield ruta, st.st_size, st.st_mtime


def archivar_lote(nombre, base, lote):
    """lote = [(ruta, bytes, mtime)]. Copia, verifica y borra. Devuelve (archivos, bytes) movidos."""
    destino = f"{NAS_ARCHIVO}/{nombre}"
    rel = [os.path.relpath(r, base) for r, _, _ in lote]
    lista = "\0".join(rel).encode() + b"\0"
    tar = subprocess.Popen(["tar", "-C", base, "--null", "-T", "-", "-cf", "-"], stdin=subprocess.PIPE,
                           stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    tar.stdin.write(lista)
    tar.stdin.close()
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", NAS_SSH,
                        f"mkdir -p {shlex.quote(destino)} && tar -C {shlex.quote(destino)} -xf -"],
                       stdin=tar.stdout, capture_output=True, timeout=3600)
    tar.wait()
    if r.returncode != 0:
        raise RuntimeError(f"Synology (tar): {r.stderr.decode(errors='ignore')[-300:]}")
    remoto = {}
    for linea in ssh(f"cd {shlex.quote(destino)} && xargs -0 sha256sum --", entrada=lista).splitlines():
        h, _, ruta = linea.partition("  ")
        remoto[ruta] = h
    movidos, peso = 0, 0
    with engine.begin() as c:
        for (ruta, tam, mt), r_rel in zip(lote, rel):
            h = sha_local(ruta)
            if remoto.get(r_rel) != h:
                log(f"   ⚠️ no coincide en el NAS, se deja en el servidor: {ruta}")
                continue
            c.execute(text("""INSERT INTO archivo_nas (ruta_local, carpeta, ruta_nas, bytes, sha256, modificado, archivado, traido)
                VALUES (:l, :c, :n, :b, :h, to_timestamp(:m), NOW(), NULL)
                ON CONFLICT (ruta_local) DO UPDATE SET ruta_nas = EXCLUDED.ruta_nas, bytes = EXCLUDED.bytes,
                  sha256 = EXCLUDED.sha256, modificado = EXCLUDED.modificado, archivado = NOW(), traido = NULL"""),
                      {"l": ruta, "c": nombre, "n": f"{destino}/{r_rel}", "b": tam, "h": h, "m": mt})
            os.remove(ruta)
            movidos += 1
            peso += tam
    return movidos, peso


def borrar_vacias(base):
    for raiz, dirs, archivos in os.walk(base, topdown=False):
        if raiz != base and not dirs and not archivos and os.path.basename(raiz) not in NO_TOCAR:
            try:
                os.rmdir(raiz)
            except OSError:
                pass


def archivar(prueba=False):
    asegurar_tabla()
    if not prueba:
        try:
            ssh(f"mkdir -p {shlex.quote(NAS_ARCHIVO)}")
        except Exception as e:
            log(f"❌ El Synology no responde, no se mueve nada: {e}")
            return
        try:      # que el consumo de Claude quede importado antes de archivar sus registros
            subprocess.run([sys.executable, os.path.join(RAIZ, "claude_consumo.py"), "importar"],
                           capture_output=True, timeout=900, cwd=RAIZ)
        except Exception as e:
            log(f"⚠️ claude_consumo importar: {e}")
    total_n, total_b = 0, 0
    for nombre, base, dias, exts in CARPETAS:
        if not os.path.isdir(base):
            continue
        lista = sorted(candidatos(base, dias, exts))
        peso = sum(t for _, t, _ in lista)
        if prueba:
            log(f"{nombre}: {len(lista)} archivos, {peso / 1048576:.0f} MB con más de {dias} días")
            continue
        n_c, b_c = 0, 0
        for i in range(0, len(lista), LOTE):
            try:
                n, b = archivar_lote(nombre, base, lista[i:i + LOTE])
            except Exception as e:
                log(f"❌ {nombre}: {e}")
                break
            n_c += n
            b_c += b
        borrar_vacias(base)
        if n_c:
            log(f"📦 {nombre}: {n_c} archivos ({b_c / 1048576:.0f} MB) pasaron al Synology")
        total_n += n_c
        total_b += b_c
    if not prueba:
        log(f"✅ Listo: {total_n} archivos, {total_b / 1048576:.0f} MB liberados")


def traer(ruta):
    """Trae del Synology un archivo archivado (o todos los de una carpeta). Devuelve la ruta local, o None."""
    ruta = os.path.abspath(os.path.expanduser(ruta))
    if os.path.exists(ruta) and not os.path.isdir(ruta):
        return ruta
    with engine.connect() as c:
        filas = c.execute(text("""SELECT ruta_local, ruta_nas, sha256 FROM archivo_nas
            WHERE ruta_local = :r OR ruta_local LIKE :p"""), {"r": ruta, "p": ruta.rstrip("/") + "/%"}).fetchall()
    if not filas:
        return None
    for f in filas:
        os.makedirs(os.path.dirname(f.ruta_local), exist_ok=True)
        parcial = f.ruta_local + ".parcial"
        with open(parcial, "wb") as out:
            r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", NAS_SSH,
                                f"cat {shlex.quote(f.ruta_nas)}"], stdout=out, stderr=subprocess.PIPE, timeout=1800)
        if r.returncode != 0 or sha_local(parcial) != f.sha256:
            os.remove(parcial)
            raise RuntimeError(f"no se pudo traer {f.ruta_nas}")
        os.replace(parcial, f.ruta_local)
        with engine.begin() as c:
            c.execute(text("UPDATE archivo_nas SET traido = NOW() WHERE ruta_local = :r"), {"r": f.ruta_local})
    return ruta


def resumen():
    asegurar_tabla()
    with engine.connect() as c:
        for r in c.execute(text("""SELECT carpeta, COUNT(*) n, SUM(bytes) b, MAX(archivado) ultimo,
                COUNT(*) FILTER (WHERE traido IS NOT NULL) traidos FROM archivo_nas GROUP BY 1 ORDER BY 3 DESC""")):
            print(f"{r.carpeta:16} {r.n:6} archivos  {int(r.b or 0) / 1048576:8.0f} MB  último {r.ultimo:%d/%m %H:%M}"
                  f"{f'  ({r.traidos} traídos de vuelta)' if r.traidos else ''}")


if __name__ == "__main__":
    args = sys.argv[1:]
    if args[:1] == ["traer"] and len(args) == 2:
        print(traer(args[1]) or "No está archivado en el Synology.")
    elif args[:1] == ["resumen"]:
        resumen()
    else:
        archivar(prueba="--prueba" in args)
