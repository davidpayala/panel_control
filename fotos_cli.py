#!/home/panel-control/panel-control/.venv/bin/python
"""
fotos_cli.py — Registro de fotos de lentes puestos (base del futuro probador virtual) para el agente del
grupo «Registro de fotos Lentes».

El celular (Open Camera, JPG + DNG) sube solo cada foto al Synology (Synology Photos, cuenta KM.Ventas).
Esta herramienta las lee de ahí, mide nitidez y exposición, deja una vista previa para mirarla con Read,
las registra por lente (SKU) y copia las aprobadas con su nombre ordenado a
/volume1/Neko/Panel-Control/Probador virtual/<SKU>/SKU_AAAAMMDD_luz_encuadre_estado.jpg|.dng

Protocolo (desde el 21-dic-2026: 36 fotos de la BASE una sola vez + 39 por lente):
  • BASE (--sku BASE): por luz, carta de color + los 8 encuadres SIN lente. Sirve para todos los lentes
  • cada lente (su SKU): por luz, carta de color + los 8 encuadres CON lente; más el lente solo
  • estado «carta»: foto de la carta de color con esa luz (encuadre «carta»), en cada sesión
  • estado «solo» (una vez por lente, cualquier luz): el lente fuera del ojo, encuadres negro, blanco, contraluz
  • encuadres «sin» (solo en BASE) / «con» (solo en lentes), siempre con la misma posición de cámara, luz y cara:
      ojo, ojos, cara, izq, der, arriba, abajo, selfie
Luces: ventana, artificial, exterior, casero (aro = extra, no obligatoria)

    ./fotos_cli.py nuevas [--desde "AAAA-MM-DD HH:MM"] [--hasta "AAAA-MM-DD HH:MM"] [--todas]
        fotos del celular en ese rango (por defecto: las que aún no están registradas, últimos 3 días):
        hora, DNG, ISO, velocidad, balance de blancos, nitidez, % quemado / negro y la VISTA PREVIA para Read
    ./fotos_cli.py recorte ARCHIVO X Y ANCHO      # recorte al 100 % (X, Y = centro en % de la foto; ANCHO en %)
    ./fotos_cli.py registrar ARCHIVO --sku SKU|BASE --luz LUZ --encuadre ENC --estado sin|con|solo|carta
                             --resultado ok|repetir [--obs "texto"]
        ok → se copia JPG + DNG al Synology con el nombre ordenado; repetir → queda anotada con el motivo
    ./fotos_cli.py descartar ARCHIVO... [--obs "texto"]   # pruebas o fotos que no son del protocolo
    ./fotos_cli.py progreso [SKU]                 # qué falta por lente (sin SKU: resumen de todos)
    ./fotos_cli.py historial [--dias N]           # fotos registradas recientes
    ./fotos_cli.py caja ARCHIVO --sku SKU --x X --y Y --zoom Z        # vista previa de la foto de caja, NO publica
    ./fotos_cli.py subir-caja ARCHIVO --sku SKU --x X --y Y --zoom Z  # la publica: reemplaza a la foto de caja anterior (--reemplaza N) o va al final (0)
        X, Y = centro del recorte cuadrado en % de la foto; ZOOM = ancho de la foto / ancho del recorte (1 = todo el
        ancho); --titulo "texto" solo si el del catálogo no sirve
    ./fotos_cli.py quitar-caja ARCHIVO            # saca de la galería una foto de caja subida desde aquí
    ./fotos_cli.py sku TEXTO                      # buscar el SKU de un lente por nombre, modelo o color
"""
import argparse
import os
import re
import shlex
import subprocess
import sys
from datetime import datetime, timedelta
from io import BytesIO

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())

import numpy as np
from PIL import Image, ExifTags, ImageOps
from sqlalchemy import text

from database import engine

NAS_SSH = os.getenv("NAS_SSH", "synology-respaldo")
NAS_CAMARA = "/volume1/homes/KM.Ventas/Photos/MobileBackup/Redmi Note 9/DCIM/OpenCamera"
NAS_DESTINO = "/volume1/Neko/Panel-Control/Probador virtual"
LOCAL = "/tmp/fotos_lentes"            # vistas previas y recortes (el agente puede mirarlas con Read)
PREVIA_LADO = 1568

LUCES = ["ventana", "artificial", "exterior", "casero"]
LUCES_EXTRA = ["aro"]
ENCUADRES_PAR = ["ojo", "ojos", "cara", "izq", "der", "arriba", "abajo", "selfie"]
ENCUADRES_SOLO = ["negro", "blanco", "contraluz"]
BASE = "BASE"                          # «SKU» de las fotos sin lente, comunes a todos los lentes
ESTADOS = ["sin", "con", "solo", "carta"]
PATRON = re.compile(r"^(IMG|VID)_(\d{8})_(\d{6})(?:_\d+)?$")


# ==========================================
# Base
# ==========================================
def asegurar_tabla():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS fotos_lentes (
            id SERIAL PRIMARY KEY, archivo TEXT UNIQUE NOT NULL, carpeta TEXT, fecha_toma TIMESTAMP,
            tiene_dng BOOLEAN, ancho INTEGER, alto INTEGER, iso INTEGER, exposicion TEXT, balance TEXT,
            nitidez NUMERIC, quemado NUMERIC, negro NUMERIC, brillo NUMERIC,
            sku TEXT, luz TEXT, encuadre TEXT, estado TEXT, resultado TEXT, observacion TEXT,
            nombre_final TEXT, creado TIMESTAMP DEFAULT NOW(), actualizado TIMESTAMP DEFAULT NOW())"""))
        c.execute(text("ALTER TABLE fotos_lentes ADD COLUMN IF NOT EXISTS wp_media_id INTEGER"))


# ==========================================
# Synology
# ==========================================
def ssh(cmd, binario=False, timeout=120):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", NAS_SSH, cmd],
                       capture_output=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"Synology: {r.stderr.decode(errors='replace')[-300:]}")
    return r.stdout if binario else r.stdout.decode(errors="replace")


def listar_camara(desde, hasta):
    """{nombre_base: {'carpeta', 'jpg', 'dng'}} de las fotos del celular entre desde y hasta (según el nombre)."""
    meses, d = set(), desde.replace(day=1)
    while d <= hasta:
        meses.add(f"{d:%Y/%m}")
        d = (d + timedelta(days=32)).replace(day=1)
    rutas = " ".join(shlex.quote(f"{NAS_CAMARA}/{m}") for m in sorted(meses))
    salida = ssh(f"for d in {rutas}; do [ -d \"$d\" ] && find \"$d\" -maxdepth 1 -type f \\( -iname '*.jpg' -o -iname '*.dng' \\); done; true")
    fotos = {}
    for ruta in salida.splitlines():
        carpeta, nombre = os.path.split(ruta.strip())
        base, ext = os.path.splitext(nombre)
        m = PATRON.match(base)
        if not m:
            continue
        toma = datetime.strptime(m.group(2) + m.group(3), "%Y%m%d%H%M%S")
        if not (desde <= toma <= hasta):
            continue
        f = fotos.setdefault(base, {"carpeta": carpeta, "toma": toma, "jpg": None, "dng": None})
        f["jpg" if ext.lower() == ".jpg" else "dng"] = nombre
    return dict(sorted(fotos.items(), key=lambda kv: kv[1]["toma"]))


def ruta_de(archivo):
    """Carpeta en el Synology y nombres JPG/DNG de un archivo (registrado o buscándolo por su fecha)."""
    base = os.path.splitext(os.path.basename(archivo))[0]
    m = PATRON.match(base)
    if not m:
        raise SystemExit(f"Nombre no reconocido: {archivo} (se espera IMG_AAAAMMDD_HHMMSS)")
    toma = datetime.strptime(m.group(2) + m.group(3), "%Y%m%d%H%M%S")
    f = listar_camara(toma - timedelta(seconds=1), toma + timedelta(seconds=1)).get(base)
    if not f:
        raise SystemExit(f"No encuentro {base} en el Synology (¿ya se subió desde el celular?).")
    return base, f


# ==========================================
# Medidas de la foto
# ==========================================
def exif_jpg(img):
    datos = {}
    try:
        ex = img.getexif()
        sub = ex.get_ifd(0x8769)
        todo = {**{ExifTags.TAGS.get(k, k): v for k, v in ex.items()}, **{ExifTags.TAGS.get(k, k): v for k, v in sub.items()}}
        iso = todo.get("ISOSpeedRatings") or todo.get("PhotographicSensitivity")
        datos["iso"] = int(iso[0] if isinstance(iso, tuple) else iso) if iso else None
        t = todo.get("ExposureTime")
        if t:
            t = float(t)
            datos["exposicion"] = f"1/{round(1 / t)} s" if t < 1 else f"{t:g} s"
        wb = todo.get("WhiteBalance")
        datos["balance"] = {0: "automático", 1: "manual"}.get(wb, None if wb is None else str(wb))
    except Exception:
        pass
    return datos


def medir(img):
    """Nitidez (varianza del laplaciano en la zona más nítida), % quemado, % negro y brillo medio."""
    g = np.asarray(img.convert("L"), dtype=np.float32)
    quemado = float((g >= 250).mean() * 100)
    negro = float((g <= 5).mean() * 100)
    brillo = float(g.mean())
    # nitidez: se reduce a ~1600 px y se toma el mejor bloque (el ojo enfocado), no el promedio de la foto
    esc = max(1, int(max(g.shape) / 1600))
    h = g[::esc, ::esc]
    lap = (-4 * h[1:-1, 1:-1] + h[:-2, 1:-1] + h[2:, 1:-1] + h[1:-1, :-2] + h[1:-1, 2:])
    bh, bw = max(1, lap.shape[0] // 8), max(1, lap.shape[1] // 8)
    bloques = [lap[i:i + bh, j:j + bw].var() for i in range(0, lap.shape[0] - bh + 1, bh) for j in range(0, lap.shape[1] - bw + 1, bw)]
    nitidez = float(max(bloques)) if bloques else float(lap.var())
    return {"nitidez": round(nitidez, 1), "quemado": round(quemado, 2), "negro": round(negro, 2), "brillo": round(brillo, 1)}


def bajar_jpg(f):
    return ssh(f"cat {shlex.quote(f['carpeta'] + '/' + f['jpg'])}", binario=True)


def vista_previa(base, datos):
    os.makedirs(LOCAL, exist_ok=True)
    img = Image.open(BytesIO(datos))
    img.load()
    img = ImageOps.exif_transpose(img)
    previa = img.copy()
    previa.thumbnail((PREVIA_LADO, PREVIA_LADO))
    ruta = os.path.join(LOCAL, f"{base}.jpg")
    previa.convert("RGB").save(ruta, quality=88)
    return img, ruta


def nitidez_texto(n):
    return "?" if n is None else f"{n:.0f}"


# ==========================================
# Comandos
# ==========================================
def fecha_arg(s, defecto):
    if not s:
        return defecto
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d", "%d/%m %H:%M", "%H:%M"):
        try:
            d = datetime.strptime(s, fmt)
            if fmt == "%H:%M":
                d = datetime.now().replace(hour=d.hour, minute=d.minute, second=0, microsecond=0)
            elif fmt == "%d/%m %H:%M":
                d = d.replace(year=datetime.now().year)
            return d
        except ValueError:
            pass
    raise SystemExit(f"Fecha no válida: {s} (usa AAAA-MM-DD HH:MM)")


def nuevas(a):
    ahora = datetime.now()
    desde = fecha_arg(a.desde, ahora - timedelta(days=3))
    hasta = fecha_arg(a.hasta, ahora)
    fotos = listar_camara(desde, hasta)
    with engine.connect() as c:
        registradas = {r.archivo: r for r in c.execute(text("SELECT * FROM fotos_lentes WHERE archivo = ANY(:a)"),
                                                       {"a": list(fotos)}).fetchall()}
    if not a.todas:
        fotos = {k: v for k, v in fotos.items() if k not in registradas or registradas[k].resultado is None}
    print(f"Fotos del celular entre {desde:%d/%m %H:%M} y {hasta:%d/%m %H:%M}: {len(fotos)}"
          + ("" if a.todas else " sin registrar"))
    if not fotos:
        print("(Si acaba de tomarlas, puede que Synology Photos aún no las haya subido: espera unos minutos.)")
        return
    if len(fotos) > 60:
        print(f"Son muchas: muestro las primeras 60. Usa --desde/--hasta para acotar.")
        fotos = dict(list(fotos.items())[:60])
    for base, f in fotos.items():
        linea = f"\n• {base} · {f['toma']:%d/%m %H:%M:%S} · DNG {'sí' if f['dng'] else 'NO'}"
        if not f["jpg"]:
            print(linea + " · sin JPG (solo DNG): no se puede previsualizar")
            continue
        try:
            datos = bajar_jpg(f)
            img, ruta = vista_previa(base, datos)
            ex = exif_jpg(Image.open(BytesIO(datos)))
            md = medir(img)
        except Exception as e:
            print(linea + f" · error al leer: {e}")
            continue
        print(linea)
        print(f"  {img.width}×{img.height} · ISO {ex.get('iso') or '?'} · {ex.get('exposicion') or '?'} · balance {ex.get('balance') or '?'}"
              f" · nitidez {nitidez_texto(md['nitidez'])} · quemado {md['quemado']} % · negro {md['negro']} % · brillo {md['brillo']}/255")
        print(f"  vista previa: {ruta}")
        r = registradas.get(base)
        if r:
            print(f"  ya registrada: {r.sku} {r.luz} {r.encuadre} {r.estado} → {r.resultado}")
        with engine.begin() as c:
            c.execute(text("""INSERT INTO fotos_lentes (archivo, carpeta, fecha_toma, tiene_dng, ancho, alto, iso, exposicion, balance,
                                                        nitidez, quemado, negro, brillo)
                              VALUES (:a, :c, :t, :d, :w, :h, :iso, :e, :b, :n, :q, :ng, :br)
                              ON CONFLICT (archivo) DO UPDATE SET tiene_dng = EXCLUDED.tiene_dng, iso = EXCLUDED.iso,
                                  exposicion = EXCLUDED.exposicion, balance = EXCLUDED.balance, nitidez = EXCLUDED.nitidez,
                                  quemado = EXCLUDED.quemado, negro = EXCLUDED.negro, brillo = EXCLUDED.brillo, actualizado = NOW()"""),
                      {"a": base, "c": f["carpeta"], "t": f["toma"], "d": bool(f["dng"]), "w": img.width, "h": img.height,
                       "iso": ex.get("iso"), "e": ex.get("exposicion"), "b": ex.get("balance"), "ng": md["negro"], "n": md["nitidez"], "q": md["quemado"], "br": md["brillo"]})
    print("\nGuía: la nitidez es un número relativo (depende de la escena): sirve para comparar fotos del MISMO encuadre "
          "(p. ej. el «sin» y el «con» de un par); para juzgar el enfoque mira el recorte al 100 % del iris. Quemado > 2 % en "
          "una foto de ojo suele ser el blanco del ojo o el reflejo de la luz. ISO > 400 = poca luz (ruido).")


def recorte(a):
    base, f = ruta_de(a.archivo)
    img = Image.open(BytesIO(bajar_jpg(f)))
    img = ImageOps.exif_transpose(img)
    W, H = img.size
    ancho = max(2.0, min(100.0, a.ancho)) / 100 * W
    alto = ancho * 0.75
    cx, cy = a.x / 100 * W, a.y / 100 * H
    caja = (int(max(0, cx - ancho / 2)), int(max(0, cy - alto / 2)), int(min(W, cx + ancho / 2)), int(min(H, cy + alto / 2)))
    rec = img.crop(caja)
    if max(rec.size) > PREVIA_LADO:
        rec.thumbnail((PREVIA_LADO, PREVIA_LADO))
    os.makedirs(os.path.join(LOCAL, "recortes"), exist_ok=True)
    ruta = os.path.join(LOCAL, "recortes", f"{base}_{int(a.x)}_{int(a.y)}_{int(a.ancho)}.jpg")
    rec.convert("RGB").save(ruta, quality=92)
    print(f"Recorte {caja} de {W}×{H} (nitidez {nitidez_texto(medir(img.crop(caja))['nitidez'])}): {ruta}")


def sku_valido(sku):
    with engine.connect() as c:
        r = c.execute(text("""SELECT v.sku, COALESCE(p.marca,'') || ' ' || COALESCE(p.nombre,'') AS prod
                              FROM variantes v JOIN productos p USING (id_producto) WHERE UPPER(v.sku) = UPPER(:s) LIMIT 1"""),
                      {"s": sku}).fetchone()
    return r


def nombre_final(sku, toma, luz, encuadre, estado):
    return f"{sku}_{toma:%Y%m%d}_{luz}_{encuadre}_{estado}"


def registrar(a):
    if a.estado not in ESTADOS:
        raise SystemExit(f"estado debe ser uno de {ESTADOS}")
    if a.luz not in LUCES + LUCES_EXTRA:
        raise SystemExit(f"luz debe ser una de {LUCES + LUCES_EXTRA}")
    validos = {"carta": ["carta"], "solo": ENCUADRES_SOLO}.get(a.estado, ENCUADRES_PAR)
    if a.encuadre not in validos:
        raise SystemExit(f"con estado «{a.estado}» el encuadre debe ser uno de {validos}")
    es_base = a.sku.upper() == BASE
    if a.estado == "sin" and not es_base:
        raise SystemExit(f"Las fotos sin lente son comunes a todos los lentes: regístralas con --sku {BASE}.")
    if es_base and a.estado not in ("sin", "carta"):
        raise SystemExit(f"{BASE} es solo para fotos sin lente (estado sin) y su carta de color.")
    if es_base:
        sku, prod = BASE, "sin lente (base común)"
    else:
        p = sku_valido(a.sku)
        if not p:
            raise SystemExit(f"SKU {a.sku} no existe. Búscalo con «sku TEXTO».")
        sku, prod = p.sku, p.prod.strip()
    base, f = ruta_de(a.archivo)
    final = None
    if a.resultado == "ok":
        nombre = nombre_final(sku, f["toma"], a.luz, a.encuadre, a.estado)
        carpeta = f"{NAS_DESTINO}/{sku}"
        # si ya hay otra foto con ese nombre (otra toma del mismo encuadre), se numera
        existentes = ssh(f"mkdir -p {shlex.quote(carpeta)} && ls {shlex.quote(carpeta)} 2>/dev/null; true").split("\n")
        final, n = nombre, 2
        with engine.connect() as c:
            propio = c.execute(text("SELECT nombre_final FROM fotos_lentes WHERE archivo = :a"), {"a": base}).scalar()
        while any(e.startswith(final + ".") for e in existentes) and final != propio:
            final, n = f"{nombre}_{n}", n + 1
        if propio and propio != final:      # se reclasificó: se quita la copia anterior
            ssh(f"rm -f {shlex.quote(carpeta + '/' + propio)}.jpg {shlex.quote(carpeta + '/' + propio)}.dng; "
                f"rm -f {shlex.quote(NAS_DESTINO)}/*/{shlex.quote(propio)}.jpg {shlex.quote(NAS_DESTINO)}/*/{shlex.quote(propio)}.dng; true")
        for clave, ext in (("jpg", ".jpg"), ("dng", ".dng")):
            if f[clave]:
                ssh(f"cp -p {shlex.quote(f['carpeta'] + '/' + f[clave])} {shlex.quote(carpeta + '/' + final + ext)}")
    else:
        with engine.connect() as c:
            propio = c.execute(text("SELECT nombre_final FROM fotos_lentes WHERE archivo = :a"), {"a": base}).scalar()
        if propio:
            ssh(f"rm -f {shlex.quote(NAS_DESTINO)}/*/{shlex.quote(propio)}.jpg {shlex.quote(NAS_DESTINO)}/*/{shlex.quote(propio)}.dng; true")
    with engine.begin() as c:
        c.execute(text("""INSERT INTO fotos_lentes (archivo, carpeta, fecha_toma, tiene_dng, sku, luz, encuadre, estado, resultado,
                                                    observacion, nombre_final)
                          VALUES (:a, :c, :t, :d, :s, :l, :e, :es, :r, :o, :n)
                          ON CONFLICT (archivo) DO UPDATE SET sku = :s, luz = :l, encuadre = :e, estado = :es, resultado = :r,
                              observacion = :o, nombre_final = :n, tiene_dng = :d, actualizado = NOW()"""),
                  {"a": base, "c": f["carpeta"], "t": f["toma"], "d": bool(f["dng"]), "s": sku, "l": a.luz, "e": a.encuadre,
                   "es": a.estado, "r": a.resultado, "o": a.obs, "n": final})
    if final:
        print(f"OK {base} → {sku}/{final}.jpg{' + .dng' if f['dng'] else ' (sin DNG)'} · {prod}")
    else:
        print(f"Anotada para REPETIR: {base} · {sku} {a.luz} {a.encuadre} {a.estado}" + (f" · {a.obs}" if a.obs else ""))


def descartar(a):
    for archivo in a.archivos:
        base = os.path.splitext(os.path.basename(archivo))[0]
        with engine.begin() as c:
            propio = c.execute(text("SELECT nombre_final FROM fotos_lentes WHERE archivo = :a"), {"a": base}).scalar()
            c.execute(text("""INSERT INTO fotos_lentes (archivo, resultado, observacion) VALUES (:a, 'descartada', :o)
                              ON CONFLICT (archivo) DO UPDATE SET resultado = 'descartada', observacion = :o, nombre_final = NULL,
                                  actualizado = NOW()"""), {"a": base, "o": a.obs})
        if propio:
            ssh(f"rm -f {shlex.quote(NAS_DESTINO)}/*/{shlex.quote(propio)}.jpg {shlex.quote(NAS_DESTINO)}/*/{shlex.quote(propio)}.dng; true")
        print(f"Descartada: {base}")


def progreso(a):
    with engine.connect() as c:
        filas = c.execute(text("""SELECT sku, luz, encuadre, estado, resultado, archivo FROM fotos_lentes
                                  WHERE sku IS NOT NULL AND resultado IN ('ok', 'repetir')
                                    AND (:s IS NULL OR UPPER(sku) = UPPER(:s)) ORDER BY fecha_toma"""),
                          {"s": a.sku}).fetchall()
    if not filas:
        print("Aún no hay fotos registradas" + (f" de {a.sku}." if a.sku else "."))
        return
    por_sku = {}
    for f in filas:
        d = por_sku.setdefault(f.sku, {})
        clave = (f.luz, f.encuadre, f.estado)
        if f.resultado == "ok" or clave not in d:
            d[clave] = f.resultado
    total_base = len(LUCES) * (1 + len(ENCUADRES_PAR))
    total_lente = total_base + len(ENCUADRES_SOLO)
    if BASE not in por_sku and not a.sku:
        print(f"\n■ {BASE} (sin lente): sin empezar, 0/{total_base}. Conviene hacerla antes que los lentes.")
    for sku, d in sorted(por_sku.items(), key=lambda kv: kv[0] != BASE):
        es_base = sku == BASE
        estado = "sin" if es_base else "con"
        ok = {k for k, v in d.items() if v == "ok"}
        solo = {e for (_, e, s) in ok if s == "solo"}
        hechos = sum(1 for (l, e, s) in ok if l in LUCES and s in (estado, "carta")) + len(solo)
        print(f"\n■ {sku}{' (sin lente)' if es_base else ''}: {hechos}/{total_base if es_base else total_lente} fotos del protocolo")
        if not es_base:
            falta_solo = [e for e in ENCUADRES_SOLO if e not in solo]
            print(f"  Lente solo: {'completo' if not falta_solo else 'falta ' + ', '.join(falta_solo)}")
        for luz in LUCES:
            de_luz = {(e, s) for (l, e, s) in ok if l == luz}
            if not de_luz and not a.sku:
                print(f"  {luz}: sin empezar")
                continue
            faltan = [] if ("carta", "carta") in de_luz else ["carta"]
            faltan += [e for e in ENCUADRES_PAR if (e, estado) not in de_luz]
            n = sum(1 for e in ENCUADRES_PAR if (e, estado) in de_luz)
            rep = sorted({f"{e} {s}" for (l, e, s), v in d.items() if l == luz and v == "repetir" and (e, s) not in de_luz})
            print(f"  {luz}: {n}/{len(ENCUADRES_PAR)} encuadres · "
                  + ("completo" if not faltan else "falta " + ", ".join(faltan))
                  + (f" · por repetir: {', '.join(rep)}" if rep else ""))
        extra = sorted({f"{l} {e} {s}" for (l, e, s) in ok if l in LUCES_EXTRA})
        if extra:
            print(f"  extra: {', '.join(extra)}")


def historial(a):
    with engine.connect() as c:
        filas = c.execute(text("""SELECT * FROM fotos_lentes WHERE resultado IS NOT NULL AND actualizado > NOW() - make_interval(days => :d)
                                  ORDER BY fecha_toma NULLS LAST"""), {"d": a.dias}).fetchall()
    if not filas:
        print("Nada registrado en ese periodo.")
    for f in filas:
        print(f"  {f.archivo} · {f.fecha_toma:%d/%m %H:%M} · {f.sku or '-'} {f.luz or ''} {f.encuadre or ''} {f.estado or ''} → {f.resultado}"
              + (f" · {f.observacion}" if f.observacion else "") if f.fecha_toma else f"  {f.archivo} → {f.resultado}")


def sku(a):
    palabras = [w for w in a.texto.split() if w]
    cond = " AND ".join(f"(v.sku || ' ' || COALESCE(p.marca,'') || ' ' || COALESCE(p.modelo,'') || ' ' || COALESCE(p.nombre,'') || ' ' || "
                        f"COALESCE(p.color_principal,'') || ' ' || COALESCE(v.nombre_variante,'')) ILIKE :w{i}" for i in range(len(palabras)))
    with engine.connect() as c:
        filas = c.execute(text(f"""SELECT v.sku, COALESCE(p.marca,'') || ' ' || COALESCE(p.modelo,'') || ' ' || COALESCE(p.nombre,'') AS prod,
                                          p.color_principal, v.medida
                                   FROM variantes v JOIN productos p USING (id_producto)
                                   WHERE {cond} AND COALESCE(NULLIF(v.medida::text, ''), '0') ~ '^-?0+(\\.0+)?$'
                                   ORDER BY v.sku LIMIT 30"""), {f"w{i}": f"%{w}%" for i, w in enumerate(palabras)}).fetchall()
    if not filas:
        print("Sin resultados (busca por marca, modelo, nombre o color; p. ej. «Russian Brown»).")
    for f in filas:
        print(f"  {f.sku} · {f.prod.strip()} · {f.color_principal or ''}")
    print("(Solo códigos SIN medida: son los que se usan para las fotos.)")


# ==========================================
# Fotos de caja → galería de kmlentes.pe (mismo formato que Catálogo → Editar)
# ==========================================
def preparar_caja(a):
    """(sku base, base del archivo, jpg original, imagen KM, centro, título)"""
    import imagenes_producto as ip
    if not (0 <= a.x <= 100 and 0 <= a.y <= 100 and 1 <= a.zoom <= 4):
        raise SystemExit("X e Y van de 0 a 100 (% de la foto) y ZOOM de 1 a 4.")
    sku = ip.sku_base(a.sku).upper()
    with engine.connect() as c:
        p = c.execute(text("""SELECT p.modelo, p.nombre, p.diametro FROM variantes v JOIN productos p USING (id_producto)
                              WHERE UPPER(v.sku) = :s OR UPPER(v.sku) ~ ('^' || :s || '-[0-9]{4}$') LIMIT 1"""), {"s": sku}).fetchone()
    if not p:
        raise SystemExit(f"SKU {a.sku} no existe. Búscalo con «sku TEXTO».")
    base, f = ruta_de(a.archivo)
    if not f["jpg"]:
        raise SystemExit(f"{base} no tiene JPG en el Synology todavía.")
    raw = bajar_jpg(f)
    titulo = a.titulo or " ".join(f"{p.modelo or ''} {p.nombre or ''}".split())
    centro = (a.x / 100, a.y / 100)
    km, _ = ip.generar_km(ip.abrir_raw(raw), sku, titulo, p.diametro, centro=centro, zoom=a.zoom)
    return sku, base, f, raw, km, centro, titulo


def caja_anterior(sku, gal, n=None):
    """Posición (0 = principal) de la foto de caja que ya está en la web y que la nueva debe reemplazar, o None.
    n = número de foto indicado con --reemplaza (0 = no reemplazar); si no se indica, la última que subió este grupo."""
    if n is not None:
        if not 0 <= n <= len(gal):
            raise SystemExit(f"--reemplaza va de 1 a {len(gal)} (o 0 para no reemplazar ninguna).")
        return n - 1 if n else None
    with engine.connect() as c:
        mias = {x[0] for x in c.execute(text("SELECT wp_media_id FROM fotos_lentes WHERE sku = :s AND wp_media_id IS NOT NULL "
                                             "AND observacion = 'foto de caja'"), {"s": sku})}
    pos = [i for i, g in enumerate(gal) if g["id"] in mias]
    return pos[-1] if pos else None


def hoja_galeria(sku, gal):
    """Una sola imagen con las fotos que el producto tiene en la web, numeradas, para ver si ya hay una de caja."""
    import requests
    from PIL import ImageDraw
    hoja = Image.new("RGB", (320 * min(len(gal), 5), 340 * ((len(gal) - 1) // 5 + 1)), "white")
    d = ImageDraw.Draw(hoja)
    for i, g in enumerate(gal):
        r = requests.get(g["src"], timeout=40, headers={"User-Agent": "KM-panel-fotos"})
        r.raise_for_status()
        x, y = (i % 5) * 320, (i // 5) * 340
        hoja.paste(Image.open(BytesIO(r.content)).convert("RGB").resize((310, 310)), (x, y + 24))
        d.text((x + 4, y + 4), f"FOTO {i + 1}", fill="black", font_size=16)
    ruta = os.path.join(LOCAL, f"galeria_{sku}.jpg")
    hoja.save(ruta, quality=88)
    return ruta


def caja(a):
    import imagenes_producto as ip
    sku, base, _, _, km, _, titulo = preparar_caja(a)
    prod, gal = ip.leer_galeria(sku)
    os.makedirs(LOCAL, exist_ok=True)
    ruta = os.path.join(LOCAL, f"caja_{sku}_{base}.jpg")
    km.resize((1000, 1000)).save(ruta, quality=90)
    print(f"Vista previa (NO publicada) de {sku} «{titulo}»: {ruta}")
    if not prod:
        print("OJO: este SKU todavía no existe en kmlentes.pe: no se puede subir.")
        return
    pos = caja_anterior(sku, gal, a.reemplaza)
    print(f"En la web: {prod['name']} · {prod['status']} · {len(gal)} foto(s) → "
          + (f"REEMPLAZARÍA a la foto {pos + 1}" if pos is not None else
             f"sería la foto {len(gal) + 1}" + (" (y la PRINCIPAL, porque no tiene ninguna)" if not gal else " (al final)")))
    if gal:
        print(f"Fotos que ya tiene en la web: {hoja_galeria(sku, gal)}\n"
              "MÍRALA: si ya hay una foto de la caja o del blíster, indica cuál con --reemplaza N (aquí y en «subir-caja»); "
              "si no hay ninguna, usa --reemplaza 0.")


def subir_caja(a):
    import imagenes_producto as ip
    base = os.path.splitext(os.path.basename(a.archivo))[0]
    with engine.connect() as c:
        previa = c.execute(text("SELECT sku FROM fotos_lentes WHERE archivo = :a AND wp_media_id IS NOT NULL"), {"a": base}).scalar()
    if previa:
        raise SystemExit(f"{base} ya está subida a la web en {previa}. Para rehacerla: «quitar-caja {base}» y súbela de nuevo.")
    sku, base, f, raw, km, centro, titulo = preparar_caja(a)
    prod, gal = ip.leer_galeria(sku)
    if not prod:
        raise SystemExit(f"{sku} todavía no existe en kmlentes.pe: no se subió nada.")
    if gal and a.reemplaza is None and caja_anterior(sku, gal) is None:
        raise SystemExit(f"{sku} ya tiene {len(gal)} foto(s) en la web: mira la hoja que da «caja» y repite con --reemplaza N "
                         "(la foto de caja anterior) o --reemplaza 0 si no hay ninguna de caja. No se subió nada.")
    antes = [g["id"] for g in gal]
    pos = caja_anterior(sku, gal, a.reemplaza)
    lugar = len(antes) if pos is None else pos
    nuevo, url, nas = ip.publicar_foto(prod, antes, lugar, km, raw, ".jpg", reemplazar=pos is not None,
                                       centro=centro, zoom=a.zoom, titulo=a.titulo, es_caja=True)
    ids = [i["id"] for i in nuevo["images"]]
    if len(ids) != len(antes) + (pos is None) or ids[:lugar] + ids[lugar + 1:] != antes[:lugar] + antes[lugar + (pos is not None):]:
        print(f"OJO: la galería no quedó como se esperaba (antes {antes}, ahora {ids}): avisa a David.")
    with engine.begin() as c:
        if pos is not None:   # la anterior salió de la galería (sigue en la biblioteca de WordPress)
            c.execute(text("UPDATE fotos_lentes SET wp_media_id = NULL, observacion = 'foto de caja reemplazada', actualizado = NOW() "
                           "WHERE wp_media_id = :m"), {"m": antes[pos]})
        c.execute(text("""INSERT INTO fotos_lentes (archivo, carpeta, fecha_toma, tiene_dng, sku, resultado, observacion, wp_media_id)
                          VALUES (:a, :c, :t, :d, :s, 'web', 'foto de caja', :m)
                          ON CONFLICT (archivo) DO UPDATE SET sku = :s, resultado = 'web', observacion = 'foto de caja',
                              wp_media_id = :m, actualizado = NOW()"""),
                  {"a": base, "c": f["carpeta"], "t": f["toma"], "d": bool(f["dng"]), "s": sku, "m": ids[lugar]})
    print(f"SUBIDA: {sku} «{titulo}» es ahora la foto {lugar + 1} de {len(ids)}"
          + (" (principal: no tenía ninguna)" if not antes else " (al final)" if pos is None else " (reemplazó a la anterior)")
          + f" · {nuevo['permalink']}" + ("" if nuevo["status"] == "publish" else f" · el producto está en «{nuevo['status']}», no visible"))
    print(nas)


def quitar_caja(a):
    import imagenes_producto as ip
    base = os.path.splitext(os.path.basename(a.archivo))[0]
    with engine.connect() as c:
        r = c.execute(text("SELECT sku, wp_media_id FROM fotos_lentes WHERE archivo = :a AND wp_media_id IS NOT NULL"), {"a": base}).fetchone()
    if not r:
        raise SystemExit(f"{base} no fue subida a la web desde aquí: solo se pueden quitar las que subió este grupo.")
    prod, gal = ip.leer_galeria(r.sku)
    ids = [g["id"] for g in gal]
    if prod and r.wp_media_id in ids:
        ip.guardar_orden(prod, [i for i in ids if i != r.wp_media_id])
    with engine.begin() as c:
        c.execute(text("UPDATE fotos_lentes SET wp_media_id = NULL, resultado = NULL, observacion = 'caja quitada de la web', "
                       "actualizado = NOW() WHERE archivo = :a"), {"a": base})
    print(f"Quitada de la galería de {r.sku}: {base} (el archivo sigue en la biblioteca de WordPress).")


def main():
    ap = argparse.ArgumentParser(description="Registro de fotos de lentes puestos (probador virtual)")
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("nuevas"); p.add_argument("--desde"); p.add_argument("--hasta"); p.add_argument("--todas", action="store_true")
    p.set_defaults(fn=nuevas)
    p = sp.add_parser("recorte"); p.add_argument("archivo"); p.add_argument("x", type=float); p.add_argument("y", type=float)
    p.add_argument("ancho", type=float); p.set_defaults(fn=recorte)
    p = sp.add_parser("registrar"); p.add_argument("archivo"); p.add_argument("--sku", required=True); p.add_argument("--luz", required=True)
    p.add_argument("--encuadre", required=True); p.add_argument("--estado", required=True)
    p.add_argument("--resultado", required=True, choices=["ok", "repetir"]); p.add_argument("--obs"); p.set_defaults(fn=registrar)
    p = sp.add_parser("descartar"); p.add_argument("archivos", nargs="+"); p.add_argument("--obs"); p.set_defaults(fn=descartar)
    p = sp.add_parser("progreso"); p.add_argument("sku", nargs="?"); p.set_defaults(fn=progreso)
    p = sp.add_parser("historial"); p.add_argument("--dias", type=int, default=7); p.set_defaults(fn=historial)
    p = sp.add_parser("sku"); p.add_argument("texto"); p.set_defaults(fn=sku)
    for nombre, fn in (("caja", caja), ("subir-caja", subir_caja)):
        p = sp.add_parser(nombre); p.add_argument("archivo"); p.add_argument("--sku", required=True)
        p.add_argument("--x", type=float, default=50); p.add_argument("--y", type=float, default=50)
        p.add_argument("--zoom", type=float, default=1); p.add_argument("--titulo")
        p.add_argument("--reemplaza", type=int, help="nº de la foto de caja que ya está en la web (0 = no hay)"); p.set_defaults(fn=fn)
    p = sp.add_parser("quitar-caja"); p.add_argument("archivo"); p.set_defaults(fn=quitar_caja)
    a = ap.parse_args()
    asegurar_tabla()
    a.fn(a)


if __name__ == "__main__":
    main()
