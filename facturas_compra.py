"""
facturas_compra.py — Registro de facturas de compra (las que emiten los proveedores a KM Lentes).

Fuentes:
  1. Correo Gmail (GMAIL_USER + GMAIL_APP_PASSWORD en .env, por IMAP y solo lectura): correos con adjuntos
     PDF, XML o ZIP desde la fecha del ajuste facturas_correo_desde. El XML (formato UBL de SUNAT) se lee
     directo, sin IA; los PDF sin XML los lee Claude Haiku. Lo que no es factura se ignora.
  2. Grupo de WhatsApp «SUNAT»: cualquier foto o PDF que se mande al grupo. Haiku lo lee; si es una factura
     se registra y se confirma en el grupo (si no es factura, no se responde).

Cada factura:
  - se guarda en el Synology: /volume1/Neko/Panel-Control/Facturas/AAAA/MM/
        AAAA-MM-DD_RUC_SERIE-NUMERO_PROVEEDOR.pdf (y .xml / .jpg si los hay)
  - se anota en la tabla facturas_compra (panel: Compras → 🧾 Facturas de compra)
  - se regenera el índice Facturas/registro_facturas.xlsx (detalle + totales por mes)
  - si ya estaba registrada (mismo RUC + serie-número) no se duplica: solo se agrega el archivo que faltaba.
  - si no se puede leer bien o está a nombre de otro RUC queda «revisar» y se avisa en el grupo SUNAT.

Uso:
    python facturas_compra.py --whatsapp          # fotos/PDF nuevos del grupo SUNAT (cron cada minuto)
    python facturas_compra.py --correo            # correos nuevos (cron cada 15 min)
    python facturas_compra.py --correo --simular  # muestra qué correos tomaría, sin registrar nada
    python facturas_compra.py --leer ARCHIVO      # prueba la lectura de un archivo (PDF, XML, foto o ZIP)
    python facturas_compra.py --indice            # vuelve a generar el Excel del Synology
"""
import argparse
import email
import email.header
import email.utils
import fcntl
import hashlib
import imaplib
import io
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import unicodedata
import zipfile
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from xml.etree import ElementTree as ET

from dotenv import load_dotenv
from sqlalchemy import text

RAIZ = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(RAIZ, ".env"))
from dotenv import dotenv_values  # noqa: E402

from database import engine  # noqa: E402

CLAUDE = os.path.expanduser("~/.local/bin/claude")
MODELO = "haiku"
GRUPO_SUNAT = "120363430458650002@g.us"
ALERTA_TEL = "51986203398"                 # respaldo si el grupo no recibe el aviso
NAS_SSH = os.getenv("NAS_SSH", "synology-respaldo")
NAS_FACTURAS = os.getenv("NAS_FACTURAS", "/volume1/Neko/Panel-Control/Facturas")
MI_RUC = (dotenv_values(os.path.join(RAIZ, ".env")).get("SUNAT.RUC") or "").strip()
LOCK = os.path.expanduser("~/.facturas_compra.lock")
MAX_ARCHIVO = 20 * 1024 * 1024
MESES = ["Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto", "Septiembre", "Octubre",
         "Noviembre", "Diciembre"]
TIPOS = {"01": "Factura", "03": "Boleta", "07": "Nota de crédito", "08": "Nota de débito"}

PROMPT = """Lee el archivo {ruta}. Debe ser un comprobante de pago peruano (factura, boleta, nota de crédito/débito,
recibo) emitido por un proveedor. Si NO es un comprobante de pago (cotización, guía, estado de cuenta, publicidad,
captura de un chat, foto de un producto, etc.) responde solo {{"es_comprobante": false, "que_es": "..."}}.
Si lo es, responde SOLO un JSON (sin texto adicional):
{{"es_comprobante": true, "tipo": "Factura" | "Boleta" | "Nota de crédito" | "Nota de débito" | "Recibo" | "Otro",
 "serie_numero": "F001-00001234", "fecha_emision": "AAAA-MM-DD",
 "ruc_emisor": "11 dígitos", "razon_social_emisor": "...",
 "ruc_receptor": "11 dígitos u otro documento del cliente", "nombre_receptor": "...",
 "moneda": "PEN" | "USD", "subtotal": número o null, "igv": número o null, "total": número,
 "descripcion": "resumen corto de lo comprado (máx. 80 caracteres)"}}
- serie_numero: tal como figura (serie, guion y número).
- Montos como números (sin "S/" ni comas de miles). subtotal = op. gravada / valor de venta; igv = IGV total.
- Si un dato no se lee con seguridad pon null (no adivines).{nota}"""


# ==========================================
# Tablas y ajustes
# ==========================================
def asegurar_tablas():
    with engine.begin() as c:
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS facturas_compra (
                id SERIAL PRIMARY KEY,
                tipo TEXT, serie_numero TEXT, fecha_emision DATE,
                ruc_emisor TEXT, razon_social TEXT, ruc_receptor TEXT,
                moneda TEXT, subtotal NUMERIC(12,2), igv NUMERIC(12,2), total NUMERIC(12,2),
                descripcion TEXT,
                origen TEXT,                    -- correo | whatsapp
                origen_detalle TEXT,            -- asunto/remitente del correo o texto del mensaje
                estado TEXT DEFAULT 'registrada',   -- registrada | revisar
                motivo TEXT,
                datos JSONB,
                creado TIMESTAMP DEFAULT (NOW() - INTERVAL '5 hours'))"""))
        c.execute(text("""CREATE UNIQUE INDEX IF NOT EXISTS ux_facturas_compra_doc
                          ON facturas_compra (ruc_emisor, serie_numero) WHERE ruc_emisor IS NOT NULL AND serie_numero IS NOT NULL"""))
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS facturas_compra_archivos (
                id SERIAL PRIMARY KEY,
                id_factura INTEGER REFERENCES facturas_compra(id) ON DELETE CASCADE,
                sha256 TEXT UNIQUE, nombre_original TEXT, extension TEXT, ruta_nas TEXT, bytes INTEGER,
                creado TIMESTAMP DEFAULT (NOW() - INTERVAL '5 hours'))"""))
        # lo que ya se miró (correos y mensajes), sea factura o no, para no volver a leerlo
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS facturas_compra_vistos (
                origen TEXT, ref TEXT, fecha TIMESTAMP DEFAULT (NOW() - INTERVAL '5 hours'),
                resultado TEXT, PRIMARY KEY (origen, ref))"""))
        c.execute(text("CREATE TABLE IF NOT EXISTS ajustes (clave TEXT PRIMARY KEY, valor TEXT)"))
        ahora = datetime.now().isoformat(timespec="seconds")
        for k, v in (("facturas_wsp_desde", ahora), ("facturas_correo_desde", date.today().replace(day=1).isoformat())):
            c.execute(text("INSERT INTO ajustes (clave, valor) VALUES (:k, :v) ON CONFLICT (clave) DO NOTHING"),
                      {"k": k, "v": v})


def ajuste(clave):
    with engine.connect() as c:
        return c.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {"k": clave}).scalar()


def ya_visto(origen, ref):
    with engine.connect() as c:
        return bool(c.execute(text("SELECT 1 FROM facturas_compra_vistos WHERE origen = :o AND ref = :r"),
                              {"o": origen, "r": ref}).scalar())


def marcar_visto(origen, ref, resultado):
    with engine.begin() as c:
        c.execute(text("""INSERT INTO facturas_compra_vistos (origen, ref, resultado) VALUES (:o, :r, :t)
                          ON CONFLICT (origen, ref) DO UPDATE SET resultado = EXCLUDED.resultado"""),
                  {"o": origen, "r": ref, "t": (resultado or "")[:500]})


# ==========================================
# Utilidades
# ==========================================
def sha(b):
    return hashlib.sha256(b).hexdigest()


def extension(nombre, datos):
    if datos[:4] == b"%PDF":
        return "pdf"
    if datos[:3] == b"\xff\xd8\xff":
        return "jpg"
    if datos[:8] == b"\x89PNG\r\n\x1a\n":
        return "png"
    if datos[:4] == b"RIFF" and datos[8:12] == b"WEBP":
        return "webp"
    if datos[:4] == b"PK\x03\x04":
        return "zip"
    if datos.lstrip()[:5] in (b"<?xml", b"<Invo", b"<Cred", b"<Debi") or (nombre or "").lower().endswith(".xml"):
        return "xml"
    e = os.path.splitext(nombre or "")[1].lower().lstrip(".")
    return e or "bin"


def slug(s, largo=40):
    s = unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode()
    s = re.sub(r"[^A-Za-z0-9]+", "-", s).strip("-").upper()
    return s[:largo].strip("-") or "SIN-NOMBRE"


def num(v):
    if v is None or v == "":
        return None
    try:
        return Decimal(str(v).replace(",", "").replace("S/", "").strip()).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError):
        return None


def limpiar_datos(d):
    """Normaliza lo leído (de XML o de Haiku)."""
    d = dict(d)
    d["ruc_emisor"] = re.sub(r"\D", "", str(d.get("ruc_emisor") or "")) or None
    d["ruc_receptor"] = re.sub(r"\D", "", str(d.get("ruc_receptor") or "")) or None
    sn = re.sub(r"\s+", "", str(d.get("serie_numero") or "")).upper()
    m = re.match(r"^([A-Z0-9]{1,4})-?0*(\d+)$", sn)
    d["serie_numero"] = f"{m.group(1)}-{int(m.group(2))}" if m else (sn or None)
    try:
        d["fecha_emision"] = date.fromisoformat(str(d.get("fecha_emision") or "")[:10]).isoformat()
    except ValueError:
        d["fecha_emision"] = None
    for k in ("subtotal", "igv", "total"):
        d[k] = num(d.get(k))
    mon = str(d.get("moneda") or "PEN").upper()
    d["moneda"] = "USD" if mon in ("USD", "US$", "DOLARES", "DÓLARES", "$") else "PEN"
    d["razon_social_emisor"] = re.sub(r"\s+", " ", str(d.get("razon_social_emisor") or "")).strip() or None
    desc = re.sub(r"<[^>]+>", " ", str(d.get("descripcion") or ""))      # algunos XML traen <strong> etc.
    d["descripcion"] = re.sub(r"\s+", " ", desc).strip()[:120] or None
    return d


def problemas(d):
    """Por qué una factura leída queda «revisar» (lista vacía = todo bien)."""
    p = []
    if not d.get("ruc_emisor") or len(d["ruc_emisor"]) != 11:
        p.append("no se leyó bien el RUC del proveedor")
    if not d.get("serie_numero") or "-" not in d["serie_numero"]:
        p.append("no se leyó bien la serie-número")
    if not d.get("fecha_emision"):
        p.append("no se leyó la fecha")
    if d.get("total") is None:
        p.append("no se leyó el total")
    # Regla del usuario (19-dic): solo vale como factura si dice «Factura» y está a nombre de su RUC
    if d.get("tipo") != "Factura":
        p.append(f"no es una factura (es {d.get('tipo') or 'otro comprobante'})")
    if MI_RUC and d.get("ruc_receptor") and d["ruc_receptor"] != MI_RUC:
        p.append(f"está a nombre de otro documento ({d['ruc_receptor']}), no de tu RUC {MI_RUC}")
    elif MI_RUC and not d.get("ruc_receptor"):
        p.append(f"no aparece tu RUC {MI_RUC}")
    if d.get("subtotal") is not None and d.get("igv") is not None and d.get("total") is not None:
        if abs(d["subtotal"] + d["igv"] - d["total"]) > Decimal("1.00"):
            p.append(f"subtotal + IGV ({d['subtotal'] + d['igv']}) no da el total ({d['total']})")
    return p


# ==========================================
# Lectura: XML UBL (exacto) o Haiku (PDF / foto)
# ==========================================
def _local(tag):
    return tag.rsplit("}", 1)[-1]


def _hijo(nodo, *ruta):
    for nombre in ruta:
        if nodo is None:
            return None
        nodo = next((h for h in nodo if _local(h.tag) == nombre), None)
    return nodo


def _txt(nodo, *ruta):
    n = _hijo(nodo, *ruta)
    return (n.text or "").strip() if n is not None and n.text else None


def leer_xml(datos):
    """Factura/nota electrónica en UBL 2.1. Devuelve dict o None si no es un comprobante (p. ej. la CDR)."""
    try:
        raiz = ET.fromstring(datos)
    except ET.ParseError:
        return None
    tipo_raiz = _local(raiz.tag)
    if tipo_raiz not in ("Invoice", "CreditNote", "DebitNote"):
        return None
    codigo = _txt(raiz, "InvoiceTypeCode") or {"CreditNote": "07", "DebitNote": "08"}.get(tipo_raiz, "01")
    prov = _hijo(raiz, "AccountingSupplierParty", "Party")
    cli = _hijo(raiz, "AccountingCustomerParty", "Party")
    tot = _hijo(raiz, "LegalMonetaryTotal")
    if tot is None:
        tot = _hijo(raiz, "RequestedMonetaryTotal")
    igv = None
    tt = _hijo(raiz, "TaxTotal")
    if tt is not None:
        igv = _txt(tt, "TaxAmount")
    lineas = [_txt(l, "Item", "Description") for l in raiz if _local(l.tag) in ("InvoiceLine", "CreditNoteLine", "DebitNoteLine")]
    desc = "; ".join(x for x in lineas if x)[:80] or None
    return {
        "es_comprobante": True,
        "tipo": TIPOS.get(codigo, "Otro"),
        "serie_numero": _txt(raiz, "ID"),
        "fecha_emision": _txt(raiz, "IssueDate"),
        "ruc_emisor": _txt(prov, "PartyIdentification", "ID"),
        "razon_social_emisor": _txt(prov, "PartyLegalEntity", "RegistrationName") or _txt(prov, "PartyName", "Name"),
        "ruc_receptor": _txt(cli, "PartyIdentification", "ID"),
        "nombre_receptor": _txt(cli, "PartyLegalEntity", "RegistrationName"),
        "moneda": _txt(raiz, "DocumentCurrencyCode") or "PEN",
        "subtotal": _txt(tot, "LineExtensionAmount") if tot is not None else None,
        "igv": igv,
        "total": _txt(tot, "PayableAmount") if tot is not None else None,
        "descripcion": desc,
        "_fuente": "xml",
    }


def leer_con_haiku(datos, ext, nota=None):
    with tempfile.TemporaryDirectory(prefix="factura_") as tmp:
        ruta = os.path.join(tmp, f"comprobante.{ext}")
        with open(ruta, "wb") as f:
            f.write(datos)
        extra = (f"\nContexto: quien lo envió escribió «{nota.replace('»', '\"')[:300]}»." if nota else "")
        r = subprocess.run([CLAUDE, "-p", PROMPT.format(ruta=ruta, nota=extra), "--model", MODELO,
                            "--output-format", "json", "--tools", "Read", "--allowedTools", "Read"],
                           capture_output=True, text=True, timeout=240, cwd=tmp)
    if r.returncode != 0:
        raise RuntimeError(f"claude terminó con código {r.returncode}: {(r.stderr or r.stdout)[-300:]}")
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(f"claude devolvió error: {str(salida.get('result'))[:300]}")
    m = re.search(r"\{.*\}", salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError(f"respuesta sin JSON: {salida.get('result', '')[:200]}")
    d = json.loads(m.group(0))
    d["_fuente"] = "haiku"
    return d


def expandir(nombre, datos):
    """Un adjunto → lista de (nombre, bytes, ext). Los ZIP se abren (dentro suele venir el XML y el PDF)."""
    ext = extension(nombre, datos)
    if ext != "zip":
        return [(nombre, datos, ext)]
    salida = []
    try:
        with zipfile.ZipFile(io.BytesIO(datos)) as z:
            for info in z.infolist():
                if info.is_dir() or info.file_size > MAX_ARCHIVO:
                    continue
                b = z.read(info)
                e = extension(info.filename, b)
                if e in ("pdf", "xml", "jpg", "png"):
                    salida.append((os.path.basename(info.filename), b, e))
    except zipfile.BadZipFile:
        pass
    return salida


# ==========================================
# Synology
# ==========================================
def _ssh(cmd, stdin=None):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", NAS_SSH, cmd],
                       input=stdin, capture_output=True, timeout=180)
    if r.returncode != 0:
        raise RuntimeError(f"Synology: {r.stderr.decode(errors='ignore')[-300:]}")
    return r.stdout.decode(errors="ignore")


def subir_nas(datos, carpeta, nombre):
    """Copia por SSH, verifica el sha256 y devuelve la ruta final (no pisa un archivo distinto con el mismo nombre)."""
    _ssh(f"mkdir -p {shlex.quote(carpeta)}")
    base, ext = os.path.splitext(nombre)
    final = f"{carpeta}/{nombre}"
    for i in range(2, 50):
        existe = _ssh(f"test -e {shlex.quote(final)} && sha256sum {shlex.quote(final)} || true").split()
        if not existe:
            break
        if existe[0] == sha(datos):
            return final
        final = f"{carpeta}/{base}_{i}{ext}"
    parcial = final + ".parcial"
    _ssh(f"cat > {shlex.quote(parcial)}", stdin=datos)
    if _ssh(f"sha256sum {shlex.quote(parcial)}").split()[0] != sha(datos):
        _ssh(f"rm -f {shlex.quote(parcial)}")
        raise RuntimeError("la copia en el Synology no coincide (se borró)")
    _ssh(f"mv -f {shlex.quote(parcial)} {shlex.quote(final)}")
    return final


def carpeta_y_nombre(d, ext, estado):
    if estado == "registrada" and d.get("fecha_emision"):
        f = date.fromisoformat(d["fecha_emision"])
        carpeta = f"{NAS_FACTURAS}/{f.year}/{f.month:02d}-{MESES[f.month - 1]}"
        nombre = f"{f.isoformat()}_{d['ruc_emisor']}_{d['serie_numero']}_{slug(d.get('razon_social_emisor'))}.{ext}"
    else:
        carpeta = f"{NAS_FACTURAS}/Por revisar"
        partes = [datetime.now().strftime("%Y-%m-%d_%H%M%S"), d.get("ruc_emisor") or "", d.get("serie_numero") or "",
                  slug(d.get("razon_social_emisor"), 30) if d.get("razon_social_emisor") else ""]
        nombre = "_".join(p for p in partes if p) + f".{ext}"
    return carpeta, nombre


# ==========================================
# Registro
# ==========================================
def registrar(d, archivos, origen, origen_detalle):
    """d = datos leídos (limpios); archivos = [(nombre, bytes, ext)]. Devuelve (id, estado, nuevo, motivo)."""
    probs = problemas(d)
    estado = "revisar" if probs else "registrada"
    motivo = "; ".join(probs) or None
    with engine.begin() as c:
        existente = None
        if d.get("ruc_emisor") and d.get("serie_numero"):
            existente = c.execute(text("SELECT id, estado FROM facturas_compra WHERE ruc_emisor = :r AND serie_numero = :s"),
                                  {"r": d["ruc_emisor"], "s": d["serie_numero"]}).fetchone()
        if existente:
            id_f, nuevo = existente[0], False
            estado = existente[1]
            # el XML manda: si antes se leyó un PDF con Haiku y ahora llega el XML, se corrigen los datos
            if d.get("_fuente") == "xml":
                c.execute(text("""UPDATE facturas_compra SET tipo=:tipo, fecha_emision=:fe, razon_social=:rs, ruc_receptor=:rr,
                                  moneda=:mon, subtotal=:sub, igv=:igv, total=:tot, descripcion=COALESCE(:desc, descripcion),
                                  estado=:est, motivo=:mot WHERE id=:id"""),
                          {"tipo": d.get("tipo"), "fe": d["fecha_emision"], "rs": d.get("razon_social_emisor"),
                           "rr": d.get("ruc_receptor"), "mon": d["moneda"], "sub": d["subtotal"], "igv": d["igv"],
                           "tot": d["total"], "desc": d.get("descripcion"), "est": "revisar" if probs else "registrada",
                           "mot": motivo, "id": id_f})
                estado = "revisar" if probs else "registrada"
        else:
            nuevo = True
            id_f = c.execute(text("""
                INSERT INTO facturas_compra (tipo, serie_numero, fecha_emision, ruc_emisor, razon_social, ruc_receptor,
                    moneda, subtotal, igv, total, descripcion, origen, origen_detalle, estado, motivo, datos)
                VALUES (:tipo, :sn, :fe, :re, :rs, :rr, :mon, :sub, :igv, :tot, :desc, :ori, :det, :est, :mot, CAST(:datos AS JSONB))
                RETURNING id"""),
                {"tipo": d.get("tipo"), "sn": d.get("serie_numero"), "fe": d.get("fecha_emision"), "re": d.get("ruc_emisor"),
                 "rs": d.get("razon_social_emisor"), "rr": d.get("ruc_receptor"), "mon": d["moneda"], "sub": d["subtotal"],
                 "igv": d["igv"], "tot": d["total"], "desc": d.get("descripcion"), "ori": origen,
                 "det": (origen_detalle or "")[:500], "est": estado, "mot": motivo,
                 "datos": json.dumps(d, default=str, ensure_ascii=False)}).scalar()
    agregados = 0
    for nombre, datos, ext in archivos:
        h = sha(datos)
        with engine.connect() as c:
            if c.execute(text("SELECT 1 FROM facturas_compra_archivos WHERE sha256 = :h"), {"h": h}).scalar():
                continue
        carpeta, nombre_nas = carpeta_y_nombre(d, ext, estado)
        ruta = subir_nas(datos, carpeta, nombre_nas)
        with engine.begin() as c:
            c.execute(text("""INSERT INTO facturas_compra_archivos (id_factura, sha256, nombre_original, extension, ruta_nas, bytes)
                              VALUES (:f, :h, :n, :e, :r, :b) ON CONFLICT (sha256) DO NOTHING"""),
                      {"f": id_f, "h": h, "n": (nombre or "")[:200], "e": ext, "r": ruta, "b": len(datos)})
        agregados += 1
    return id_f, estado, nuevo, motivo, agregados


def descripcion_corta(d):
    mon = "US$" if d.get("moneda") == "USD" else "S/"
    partes = [f"*{d.get('razon_social_emisor') or 'Proveedor ?'}*", f"{d.get('tipo') or 'Comprobante'} {d.get('serie_numero') or '?'}"]
    if d.get("fecha_emision"):
        partes.append(datetime.fromisoformat(d["fecha_emision"]).strftime("%d/%m/%Y"))
    if d.get("total") is not None:
        partes.append(f"{mon} {d['total']:,.2f}" + (f" (IGV {d['igv']:,.2f})" if d.get("igv") is not None else ""))
    return " · ".join(partes)


def avisar(texto):
    try:
        from grupos_wsp import enviar_a_grupo
        enviar_a_grupo(GRUPO_SUNAT, texto, "principal", respaldo_tel=ALERTA_TEL)
    except Exception as e:
        print(f"[facturas] no se pudo avisar: {e}")


def aviso_registro(d, id_f, estado, nuevo, motivo, agregados, origen):
    via = "📧 correo" if origen == "correo" else "WhatsApp"
    if not nuevo and not agregados:
        return None  # el mismo archivo otra vez: no se molesta
    if not nuevo:
        return f"🧾 {descripcion_corta(d)} ya estaba registrada (#{id_f}); guardé el archivo que faltaba ({via})."
    if estado == "registrada":
        return f"🧾 Factura de compra registrada (#{id_f}, {via}): {descripcion_corta(d)}. Guardada en el Synology."
    return (f"⚠️ Factura #{id_f} ({via}) quedó *por revisar*: {motivo}.\n{descripcion_corta(d)}\n"
            f"Está en Synology → Facturas/Por revisar. Dime aquí los datos correctos o corrígela en el panel "
            f"(Compras → Facturas de compra).")


def procesar_documentos(adjuntos, origen, origen_detalle, nota=None):
    """adjuntos = [(nombre, bytes)] de un mismo correo o mensaje. Devuelve lista de avisos."""
    piezas = []
    for nombre, datos in adjuntos:
        if len(datos) <= MAX_ARCHIVO:
            piezas.extend(expandir(nombre, datos))
    xmls, otros = [], []
    for nombre, datos, ext in piezas:
        if ext == "xml":
            d = leer_xml(datos)
            if d:
                xmls.append((limpiar_datos(d), (nombre, datos, ext)))
        elif ext in ("pdf", "jpg", "png", "webp"):
            otros.append((nombre, datos, ext))
    facturas = []          # [(datos, [archivos])]
    for d, archivo in xmls:
        facturas.append((d, [archivo]))
    for archivo in otros:
        nombre, datos, ext = archivo
        # el PDF que acompaña al XML: se une por serie-número en el nombre, o si hay un solo XML
        dueño = None
        for d, lista in facturas:
            sn = (d.get("serie_numero") or "").split("-")
            if len(sn) == 2 and sn[0] in (nombre or "").upper() and str(int(sn[1])) in re.sub(r"\D0*", " ", nombre or ""):
                dueño = lista
                break
        if dueño is None and len(xmls) == 1:
            dueño = facturas[0][1]
        if dueño is not None:
            dueño.append(archivo)
            continue
        leido = leer_con_haiku(datos, ext, nota)
        if not leido.get("es_comprobante"):
            print(f"   {nombre}: no es comprobante ({leido.get('que_es')})")
            continue
        facturas.append((limpiar_datos(leido), [archivo]))
    avisos = []
    for d, archivos in facturas:
        id_f, estado, nuevo, motivo, agregados = registrar(d, archivos, origen, origen_detalle)
        print(f"   factura #{id_f} {estado} {'nueva' if nuevo else 'ya existía'} ({agregados} archivos): {descripcion_corta(d)}")
        a = aviso_registro(d, id_f, estado, nuevo, motivo, agregados, origen)
        if a:
            avisos.append(a)
    return facturas, avisos


# ==========================================
# WhatsApp: grupo SUNAT
# ==========================================
def procesar_whatsapp():
    desde = ajuste("facturas_wsp_desde")
    with engine.connect() as c:
        msgs = c.execute(text("""
            SELECT id_mensaje, contenido, archivo_data FROM mensajes_grupo
            WHERE grupo_id = :g AND archivo_data IS NOT NULL AND fecha >= CAST(:d AS TIMESTAMP)
              AND NOT EXISTS (SELECT 1 FROM facturas_compra_vistos v WHERE v.origen = 'whatsapp' AND v.ref = mensajes_grupo.id_mensaje::text)
            ORDER BY id_mensaje"""), {"g": GRUPO_SUNAT, "d": desde}).fetchall()
    cambios = False
    for id_m, contenido, archivo in msgs:
        datos = bytes(archivo)
        # el mismo archivo llega por las dos líneas (KM y LENTES): si ya se procesó, se ignora
        with engine.connect() as c:
            if c.execute(text("SELECT 1 FROM facturas_compra_archivos WHERE sha256 = :h"), {"h": sha(datos)}).scalar():
                marcar_visto("whatsapp", str(id_m), "archivo ya registrado")
                continue
        nota = (contenido or "").strip()
        if nota.startswith(("📷", "🎥", "🎵", "📄", "🖼")):
            nota = ""
        print(f"[facturas] {datetime.now():%H:%M:%S} WhatsApp mensaje {id_m}")
        try:
            facturas, avisos = procesar_documentos([(f"whatsapp_{id_m}", datos)], "whatsapp", nota or "Grupo SUNAT", nota)
        except Exception as e:
            print(f"   error: {e}")
            n = ya_visto_intentos(id_m)
            if n >= 3:
                marcar_visto("whatsapp", str(id_m), f"error: {e}")
                avisar(f"⚠️ No pude leer el archivo que mandaron (3 intentos): {str(e)[:200]}. Vuelve a enviarlo o "
                       "pásame los datos por aquí.")
            continue
        marcar_visto("whatsapp", str(id_m), f"{len(facturas)} comprobantes")
        for a in avisos:
            avisar(a)
        cambios = cambios or bool(facturas)
    return cambios


_intentos = {}


def ya_visto_intentos(id_m):
    """Cuenta intentos fallidos por mensaje (en la tabla de vistos con prefijo, para que sobreviva entre corridas)."""
    ref = f"intento:{id_m}"
    with engine.begin() as c:
        n = c.execute(text("""INSERT INTO facturas_compra_vistos (origen, ref, resultado) VALUES ('whatsapp', :r, '1')
                              ON CONFLICT (origen, ref) DO UPDATE SET resultado = (facturas_compra_vistos.resultado::int + 1)::text
                              RETURNING resultado"""), {"r": ref}).scalar()
    return int(n)


# ==========================================
# Correo Gmail (IMAP, solo lectura)
# ==========================================
def _decod(v):
    partes = []
    for s, cod in email.header.decode_header(v or ""):
        partes.append(s.decode(cod or "utf-8", errors="ignore") if isinstance(s, bytes) else s)
    return "".join(partes)


def conectar_gmail():
    usuario = os.getenv("GMAIL_USER", "").strip()
    clave = os.getenv("GMAIL_APP_PASSWORD", "").replace(" ", "").strip()
    if not usuario or not clave:
        raise RuntimeError("faltan GMAIL_USER y GMAIL_APP_PASSWORD en el .env")
    m = imaplib.IMAP4_SSL("imap.gmail.com", timeout=60)
    m.login(usuario, clave)
    # «Todos» los correos (también los archivados o con etiqueta), en solo lectura
    carpeta = "INBOX"
    typ, lista = m.list()
    for linea in lista or []:
        l = linea.decode(errors="ignore")
        if "\\All" in l:
            carpeta = l.rsplit(' "/" ', 1)[-1].strip()
            break
    m.select(carpeta, readonly=True)
    return m


def procesar_correo(simular=False):
    desde = date.fromisoformat(ajuste("facturas_correo_desde")[:10])
    m = conectar_gmail()
    try:
        consulta = f'has:attachment after:{desde:%Y/%m/%d} (filename:pdf OR filename:xml OR filename:zip)'
        typ, data = m.search(None, "X-GM-RAW", f'"{consulta}"')
        ids = (data[0] or b"").split()
        print(f"[facturas] correo: {len(ids)} correos con adjuntos desde {desde}")
        cambios = False
        for i in ids:
            typ, meta = m.fetch(i, "(X-GM-MSGID)")
            gid = re.search(rb"X-GM-MSGID (\d+)", meta[0] if isinstance(meta[0], bytes) else meta[0][0]).group(1).decode()
            if ya_visto("correo", gid):
                continue
            typ, raw = m.fetch(i, "(BODY.PEEK[])")
            msg = email.message_from_bytes(raw[0][1])
            asunto, remitente = _decod(msg.get("Subject")), _decod(msg.get("From"))
            adjuntos = []
            for parte in msg.walk():
                nombre = _decod(parte.get_filename()) if parte.get_filename() else None
                if not nombre or parte.get_content_maintype() == "multipart":
                    continue
                if not re.search(r"\.(pdf|xml|zip)$", nombre, re.I):
                    continue
                datos = parte.get_payload(decode=True) or b""
                if datos:
                    adjuntos.append((nombre, datos))
            print(f" · {asunto[:70]} — {remitente[:50]} ({[a[0] for a in adjuntos]})")
            if simular:
                continue
            if not adjuntos:
                marcar_visto("correo", gid, "sin adjuntos útiles")
                continue
            try:
                facturas, avisos = procesar_documentos(adjuntos, "correo", f"{asunto} — {remitente}")
            except Exception as e:
                print(f"   error: {e}")      # se reintenta en la próxima corrida
                continue
            marcar_visto("correo", gid, f"{len(facturas)} comprobantes · {asunto[:200]}")
            for a in avisos:
                avisar(a)
            cambios = cambios or bool(facturas)
        return cambios
    finally:
        try:
            m.logout()
        except Exception:
            pass


# ==========================================
# Correcciones (panel y grupo SUNAT)
# ==========================================
CAMPOS_EDITABLES = {"tipo", "serie_numero", "fecha_emision", "ruc_emisor", "razon_social", "ruc_receptor", "moneda",
                    "subtotal", "igv", "total", "descripcion"}


def corregir(id_f, cambios, aceptar=False):
    """Corrige datos de una factura. Si queda sin problemas (o aceptar=True) pasa a «registrada» y sus archivos se
    mueven de «Por revisar» a la carpeta del mes con el nombre definitivo. Devuelve (estado, motivo)."""
    cambios = {k: v for k, v in cambios.items() if k in CAMPOS_EDITABLES}
    with engine.connect() as c:
        f = c.execute(text("SELECT * FROM facturas_compra WHERE id = :i"), {"i": id_f}).mappings().first()
    if not f:
        raise ValueError(f"no existe la factura #{id_f}")
    d = {"tipo": f["tipo"], "serie_numero": f["serie_numero"],
         "fecha_emision": f["fecha_emision"].isoformat() if f["fecha_emision"] else None,
         "ruc_emisor": f["ruc_emisor"], "razon_social_emisor": f["razon_social"], "ruc_receptor": f["ruc_receptor"],
         "moneda": f["moneda"], "subtotal": f["subtotal"], "igv": f["igv"], "total": f["total"],
         "descripcion": f["descripcion"]}
    for k, v in cambios.items():
        d["razon_social_emisor" if k == "razon_social" else k] = v
    d = limpiar_datos(d)
    probs = problemas(d)
    estado = "registrada" if (aceptar or not probs) else "revisar"
    motivo = None if estado == "registrada" else "; ".join(probs)
    if estado == "registrada" and aceptar and probs:
        motivo = "aceptada a mano: " + "; ".join(probs)
    with engine.begin() as c:
        c.execute(text("""UPDATE facturas_compra SET tipo=:tipo, serie_numero=:sn, fecha_emision=:fe, ruc_emisor=:re,
                          razon_social=:rs, ruc_receptor=:rr, moneda=:mon, subtotal=:sub, igv=:igv, total=:tot,
                          descripcion=:desc, estado=:est, motivo=:mot WHERE id=:id"""),
                  {"tipo": d.get("tipo"), "sn": d.get("serie_numero"), "fe": d.get("fecha_emision"), "re": d.get("ruc_emisor"),
                   "rs": d.get("razon_social_emisor"), "rr": d.get("ruc_receptor"), "mon": d["moneda"], "sub": d["subtotal"],
                   "igv": d["igv"], "tot": d["total"], "desc": d.get("descripcion"), "est": estado, "mot": motivo, "id": id_f})
        archivos = c.execute(text("SELECT id, extension, ruta_nas FROM facturas_compra_archivos WHERE id_factura = :i"),
                             {"i": id_f}).fetchall()
    if estado == "registrada" and d.get("fecha_emision"):
        for id_a, ext, ruta in archivos:
            carpeta, nombre = carpeta_y_nombre(d, ext, "registrada")
            destino = f"{carpeta}/{nombre}"
            if ruta == destino:
                continue
            _ssh(f"mkdir -p {shlex.quote(carpeta)} && test ! -e {shlex.quote(destino)} && "
                 f"mv {shlex.quote(ruta)} {shlex.quote(destino)} || true")
            if _ssh(f"test -e {shlex.quote(destino)} && echo si || true").strip() == "si":
                with engine.begin() as c:
                    c.execute(text("UPDATE facturas_compra_archivos SET ruta_nas = :r WHERE id = :i"), {"r": destino, "i": id_a})
    generar_indice()
    return estado, motivo


def leer_archivo_nas(ruta):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", NAS_SSH, f"cat {shlex.quote(ruta)}"],
                       capture_output=True, timeout=120)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.decode(errors="ignore")[-200:])
    return r.stdout


# ==========================================
# Índice Excel en el Synology
# ==========================================
def generar_indice():
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT f.id, f.fecha_emision, f.tipo, f.serie_numero, f.ruc_emisor, f.razon_social, f.moneda, f.subtotal,
                   f.igv, f.total, f.descripcion, f.origen, f.estado, f.motivo, f.creado,
                   (SELECT string_agg(a.ruta_nas, ' | ' ORDER BY a.id) FROM facturas_compra_archivos a WHERE a.id_factura = f.id)
            FROM facturas_compra f ORDER BY f.fecha_emision NULLS LAST, f.id""")).fetchall()
    wb = Workbook()
    ws = wb.active
    ws.title = "Facturas"
    cab = ["#", "Fecha emisión", "Tipo", "Serie-Número", "RUC proveedor", "Proveedor", "Moneda", "Subtotal", "IGV",
           "Total", "Descripción", "Origen", "Estado", "Observación", "Registrada", "Archivos en Synology"]
    ws.append(cab)
    for f in filas:
        ws.append([f[0], f[1], f[2], f[3], f[4], f[5], f[6], float(f[7]) if f[7] is not None else None,
                   float(f[8]) if f[8] is not None else None, float(f[9]) if f[9] is not None else None,
                   f[10], f[11], f[12], f[13], f[14], (f[15] or "").replace(NAS_FACTURAS + "/", "")])
    resumen = wb.create_sheet("Por mes")
    resumen.append(["Mes", "Moneda", "Comprobantes", "Subtotal", "IGV (crédito fiscal)", "Total"])
    meses = {}
    for f in filas:
        if f[12] != "registrada" or not f[1]:
            continue
        signo = -1 if f[2] == "Nota de crédito" else 1
        k = (f[1].strftime("%Y-%m"), f[6])
        r = meses.setdefault(k, [0, 0.0, 0.0, 0.0])
        r[0] += 1
        r[1] += signo * float(f[7] or 0)
        r[2] += signo * float(f[8] or 0)
        r[3] += signo * float(f[9] or 0)
    for (mes, mon), r in sorted(meses.items(), reverse=True):
        resumen.append([mes, mon, r[0], round(r[1], 2), round(r[2], 2), round(r[3], 2)])
    for hoja in (ws, resumen):
        for celda in hoja[1]:
            celda.font = Font(bold=True, color="FFFFFF")
            celda.fill = PatternFill("solid", fgColor="1F4E78")
        hoja.freeze_panes = "A2"
        for col in hoja.columns:
            ancho = max(len(str(c.value or "")) for c in col)
            hoja.column_dimensions[col[0].column_letter].width = min(max(10, ancho + 2), 60)
    buf = io.BytesIO()
    wb.save(buf)
    datos = buf.getvalue()
    _ssh(f"mkdir -p {shlex.quote(NAS_FACTURAS)}")
    parcial = f"{NAS_FACTURAS}/.registro_facturas.xlsx.parcial"
    _ssh(f"cat > {shlex.quote(parcial)}", stdin=datos)
    _ssh(f"mv -f {shlex.quote(parcial)} {shlex.quote(NAS_FACTURAS + '/registro_facturas.xlsx')}")
    print(f"[facturas] índice actualizado ({len(filas)} comprobantes)")


# ==========================================
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--whatsapp", action="store_true")
    ap.add_argument("--correo", action="store_true")
    ap.add_argument("--simular", action="store_true")
    ap.add_argument("--indice", action="store_true")
    ap.add_argument("--leer")
    a = ap.parse_args()

    if a.leer:
        with open(a.leer, "rb") as f:
            datos = f.read()
        for nombre, b, ext in expandir(os.path.basename(a.leer), datos):
            d = leer_xml(b) if ext == "xml" else leer_con_haiku(b, ext)
            d = limpiar_datos(d) if d and d.get("es_comprobante") else d
            print(nombre, json.dumps(d, default=str, ensure_ascii=False, indent=2))
            if d and d.get("es_comprobante"):
                print("problemas:", problemas(d) or "ninguno")
        return 0

    lock = open(LOCK, "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return 0  # otra corrida en marcha (p. ej. el correo tarda): esta se salta

    asegurar_tablas()
    cambios = False
    if a.whatsapp:
        cambios |= bool(procesar_whatsapp())
    if a.correo:
        try:
            cambios |= bool(procesar_correo(a.simular))
        except Exception as e:
            print(f"[facturas] correo: {e}")
            if "faltan GMAIL" not in str(e):
                ref = f"error-correo-{date.today()}"
                if not ya_visto("correo", ref):
                    marcar_visto("correo", ref, str(e))
                    avisar(f"⚠️ No pude revisar el correo de facturas: {str(e)[:200]}")
    if cambios or a.indice:
        generar_indice()
    return 0


if __name__ == "__main__":
    sys.exit(main())
