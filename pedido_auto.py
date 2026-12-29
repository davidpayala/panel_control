"""
pedido_auto.py — Cuando un cliente manda la captura de un Yape que sí llegó (pago conforme), se arma su pedido desde el
chat y se le responde (pedido del usuario, 17-dic-2026). Lo llama yape_capturas.py.

1. Claude (Sonnet, solo consultas con pedido_cli.py) lee el chat y arma el pedido: productos (SKU exacto), envío (Lima →
   motorizado con distrito / provincia → agencia Shalom), dirección registrada que corresponda y dudas.
2. El precio se calcula aquí con la promoción vigente (packs: 2 pares S/99, 3 pares S/139…). Si en el chat se acordó otro
   total, manda el acordado (y se informa).
3. Si ya hay venta (o la creó el Yape al convertir una preventa) se compara: productos, cantidades y total.
   Si no hay venta y no hay dudas → preventa + conversión con el Yape (venta automática).
4. Se le responde al cliente citando su captura: pago conforme + (sin dudas) la lista con «Envío gratuito — distrito/agencia»
   y su dirección registrada para que confirme, o el formulario de datos (Lima o Shalom). Con dudas: solo «pago conforme»
   y las dudas van al grupo «Pedidos».
5. seguir() (cron): lee la respuesta del cliente → confirma la dirección / registra los datos en el panel (dirección
   principal, venta, courier) / si responde otra cosa o una persona ya le escribió, lo deja para la persona.

Modo (ajustes 'pedido_auto_modo'): 'prueba' (por defecto: muestra en «Pedidos» la lista y el mensaje para el cliente y
espera que el usuario responda «conforme» → ejecutar(); el agente del grupo usa `pedidos_cli.py aprobar ID`) o 'activo'
(lo hace solo).

Uso:
    python pedido_auto.py --ver ID_MENSAJE_CAPTURA   # arma el pedido de esa captura y muestra todo, sin cambiar nada
    python pedido_auto.py --seguir                   # procesa respuestas de clientes (también lo llama yape_revision)
"""
import datetime as dt
import json
import os
import random
import re
import subprocess
import sys

RAIZ = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, RAIZ)
from sqlalchemy import text

from database import engine

GRUPO_PEDIDOS = "120363434927950608@g.us"
LINEA_GRUPO = "principal"
CLAUDE = os.path.expanduser("~/.local/bin/claude")
ORIGEN = "PEDIDO"
CONSULTAS = ["chat", "cliente", "buscar", "promo", "precio", "agencias"]

FORM_LIMA = ("Nombre: \nDirección exacta: \nDistrito: \nReferencia: \nGPS: \nTeléfono: \nObservación: ")
FORM_SHALOM = ("Nombre completo: \nDNI: \nTeléfono: \nAgencia Shalom Destino: \n\n*Los datos deben ser de persona mayor a 18 años*")

PROMPT = """Eres el asistente de ventas de KM Lentes (lentes de contacto, pelucas y accesorios; Perú; vende por WhatsApp).
El cliente {cliente} (id {id_cliente}) acaba de pagar por Yape S/{monto} ({fecha}) y mandó la captura al chat: el pago ya
está confirmado. {contexto}
Tu tarea: armar el pedido que este cliente pidió y aceptó en el chat. Usa SOLO esta herramienta (sin pipes ni otros comandos):
{ayuda}
Revisa SIEMPRE «chat {id_cliente} --hasta {hasta} --img {img}» y «cliente {id_cliente} --hasta {hasta}».
MIRA con Read las imágenes que importan (ruta «ver: …»): los clientes eligen modelos respondiendo a fotos que manda la tienda
(«estos 2», «este») o mandando fotos; las fotos de producto de la tienda suelen llevar impreso el código (SKU, p. ej. NL035E,
FL002B). Identifica así el modelo exacto y confírmalo con «buscar». Busca cada producto con «buscar» hasta dar con el SKU exacto
(modelo y color; si el lente tiene medida, el SKU de esa medida, p. ej. -2.50 → termina en -0250; sin medida → 0.00 o -0000).
Calcula el total con «precio» (aplica la promoción de packs).
Reglas:
- Solo lo de esta conversación (no compras anteriores ya entregadas). Regalos sin costo (estuche) no van.
- Si la tienda acordó en el chat un total distinto al de «precio», ponlo en total_acordado (si no, null).
- Envío: Lima = delivery motorizado (distrito), normalmente E-service y gratuito; si se acordó InDrive u otro courier que el
  cliente paga al conductor, courier = "INDRIVER"/"OTRO". Provincia = agencia Shalom (gratuito) (busca con «agencias» y usa el
  nombre exacto entre «»). Si el cliente tiene una dirección registrada que corresponde a lo conversado, pon su id_direccion;
  si dio otra dirección o no hay, id_direccion null (se le pedirán los datos).
- Dudas = lo que no esté claro y no debas suponer: modelo/color/medida no exactos, cantidad, producto sin stock en tienda ni en
  el proveedor, el pago no cuadra con lo conversado (más de lo acordado, o menos sin que se haya hablado de adelanto),
  no se sabe si es Lima o provincia. Si todo está claro, dudas = []. NO inventes productos.
- Si «cliente» muestra una venta ya registrada que es este mismo pedido (sin pago asociado aún), pon su número en
  venta_existente: se comparará con ella (no lo pongas como duda). Si no, null.
- El stock lo revisa el sistema: no pongas dudas de stock.
Responde SOLO un JSON:
{{"items": [{{"sku": "…", "cantidad": 1}}], "total_acordado": número o null,
 "envio": {{"tipo": "MOTO" | "AGENCIA" | "RECOJO" | null, "courier": "ESERVICE" | "INDRIVER" | "OTRO" | null,
            "distrito": "texto o null", "agencia_shalom": "nombre exacto o null",
            "id_direccion": número o null}},
 "venta_existente": número o null, "dudas": ["…"], "resumen": "1 frase de lo que pidió"}}"""

PROMPT_RESPUESTA = """Una tienda le escribió esto a su cliente por WhatsApp:
---
{nuestro}
---
El cliente respondió (en orden):
---
{respuesta}
---
Clasifica la respuesta. Responde SOLO un JSON:
{{"respuesta": "confirma" | "datos" | "otro",
 "datos": {{"nombre": null, "direccion": null, "distrito": null, "referencia": null, "gps": null, "telefono": null,
            "observacion": null, "dni": null, "agencia": null}}}}
- "confirma": acepta que se envíe a los datos que le mostramos (sí, ok, correcto, ya, dale, confirmo…).
- "datos": manda datos de envío (completos o no): llena los campos que dio (texto tal cual; teléfono solo dígitos; DNI solo
  dígitos; agencia = ciudad/agencia Shalom que pidió; gps = enlace de mapas si mandó).
- "otro": pregunta, pide cambiar el pedido, o cualquier otra cosa."""


# ------------------------------------------------------------------ tablas y ajustes
def asegurar():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS pedido_auto (
            id SERIAL PRIMARY KEY, id_cliente INTEGER, id_mensaje INTEGER UNIQUE, id_wp BIGINT, telefono TEXT, linea TEXT,
            estado TEXT,      -- prueba / con_dudas / esperando_confirmacion / esperando_datos / listo / humano
            analisis JSONB, id_venta INTEGER, id_direccion INTEGER, tipo_envio TEXT, mensaje TEXT, enviado_en TIMESTAMP,
            ultimo_leido INTEGER, recordatorios INTEGER DEFAULT 0, nota TEXT, creado TIMESTAMP DEFAULT NOW(), actualizado TIMESTAMP)"""))


def modo():
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave='pedido_auto_modo'")).scalar()
    return v if v in ("activo", "prueba") else "prueba"


def _m(x):
    x = float(x or 0)
    return f"{x:.0f}" if abs(x - round(x)) < 0.005 else f"{x:.2f}"


# ------------------------------------------------------------------ precios con promoción
def _producto(c, sku):
    return c.execute(text("""SELECT v.sku, p.modelo, p.nombre AS color, p.categoria, p.macro_categoria, v.medida,
            COALESCE(pv.precio_promo, v.precio) AS precio, v.stock_interno, COALESCE(v.stock_externo, 0) AS proveedor
        FROM variantes v JOIN productos p USING (id_producto) LEFT JOIN promo_vencimiento pv ON pv.sku = v.sku
        WHERE v.sku = :s"""), {"s": sku}).mappings().fetchone()


def nombre_corto(f):
    med = str(f["medida"] or "").strip()
    med = "" if med in ("", "0.00", "0", "None") else f" ({med})"
    return f"{f['modelo']} {f['color']}{med}".strip()


def _mejor_pack(n, base, packs):
    """Costo mínimo de n pares con packs [{n, precio}] y precio base. Devuelve (costo, [tamaños])."""
    mejor = [(0.0, [])] + [None] * n
    for k in range(1, n + 1):
        opc = [(mejor[k - 1][0] + base, mejor[k - 1][1] + [1])]
        for p in packs:
            if p["n"] <= k:
                opc.append((mejor[k - p["n"]][0] + p["precio"], mejor[k - p["n"]][1] + [p["n"]]))
        mejor[k] = min(opc, key=lambda x: x[0])
    return mejor[n]


def _repartir(total, unidades):
    """Precio por unidad como en el panel (99/2 → 49.50 c/u; 139/3 → 46.33, 46.33, 46.34)."""
    c = int(round(total * 100))
    base = c // unidades
    return [base / 100] * (unidades - 1) + [(c - base * (unidades - 1)) / 100]


def precio_pedido(items, total_acordado=None):
    """items [{sku, cantidad}] → {"items": [{sku, descripcion, cantidad, precio, promo, macro_categoria, ...}], total, detalle_promo}"""
    import promos
    pr = promos.leer_promo()
    activa = promos.vigente(pr)
    filas, faltan = [], []
    with engine.connect() as c:
        for it in items:
            f = _producto(c, it["sku"])
            if not f:
                faltan.append(it["sku"])
                continue
            f = dict(f)
            f["cantidad"] = int(it.get("cantidad") or 1)
            f["promo"] = bool(activa and promos.aplica_a_producto(f, pr))
            filas.append(f)
    unidades_promo = sum(f["cantidad"] for f in filas if f["promo"])
    detalle = ""
    precios_promo = []
    if unidades_promo >= 2:
        costo, packs = _mejor_pack(unidades_promo, float(pr["precio_base"]), promos.packs_ordenados(pr))
        if costo < unidades_promo * float(pr["precio_base"]) - 0.001:
            precios_promo = _repartir(costo, unidades_promo)
            detalle = f"promo {pr.get('nombre', '')}: {unidades_promo} pares S/{_m(costo)}"
    salida = []
    for f in filas:
        base = {"sku": f["sku"], "descripcion": nombre_corto(f), "macro_categoria": f["macro_categoria"] or "Otros",
                "es_inventario": True, "promo": f["promo"] and bool(precios_promo),
                "stock_interno": f["stock_interno"], "proveedor": f["proveedor"]}
        if f["promo"] and precios_promo:
            ps = [precios_promo.pop(0) for _ in range(f["cantidad"])]
            for precio in sorted(set(ps)):          # si el reparto deja céntimos distintos, se separa la línea
                salida.append(dict(base, cantidad=ps.count(precio), precio=precio))
        else:
            salida.append(dict(base, cantidad=f["cantidad"], precio=float(f["precio"])))
    total = round(sum(x["cantidad"] * x["precio"] for x in salida), 2)
    if total_acordado and abs(float(total_acordado) - total) > 0.01 and total > 0:
        # manda lo acordado en el chat: se reparte en proporción, con el ajuste de céntimos en la última línea
        fac = float(total_acordado) / total
        for x in salida:
            x["precio"] = round(x["precio"] * fac, 2)
        dif = round(float(total_acordado) - sum(x["cantidad"] * x["precio"] for x in salida), 2)
        if abs(dif) >= 0.01:
            ult = salida[-1]
            if ult["cantidad"] == 1:
                ult["precio"] = round(ult["precio"] + dif, 2)
            else:
                ult["cantidad"] -= 1
                salida.append(dict(ult, cantidad=1, precio=round(ult["precio"] + dif, 2)))
        detalle = (detalle + " · " if detalle else "") + f"precio acordado en el chat S/{_m(total_acordado)} (lista S/{_m(total)})"
        total = round(float(total_acordado), 2)
    return {"items": salida, "total": total, "detalle_promo": detalle, "no_existen": faltan}


# ------------------------------------------------------------------ análisis con Claude
def analizar(id_cliente, cliente, monto, fecha, contexto):
    import tempfile
    with tempfile.TemporaryDirectory(prefix="pedido_") as img:
        return _analizar(id_cliente, cliente, monto, fecha, contexto, img)


def _analizar(id_cliente, cliente, monto, fecha, contexto, img):
    permitidos = [f"Bash(./pedido_cli.py {c}:*)" for c in CONSULTAS] + [f"Read({img}/**)"]
    ayuda = (subprocess.run(["./pedido_cli.py", "--help"], capture_output=True, text=True, cwd=RAIZ).stdout
             + "\n" + (__import__("pedido_cli").__doc__ or ""))
    prompt = PROMPT.format(cliente=cliente, id_cliente=id_cliente, monto=_m(monto), fecha=f"{fecha:%d-%m %H:%M}",
                           hasta=(fecha + dt.timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M"),
                           contexto=contexto, ayuda=ayuda, img=img)
    r = subprocess.run([CLAUDE, "-p", prompt, "--model", "sonnet", "--output-format", "json", "--tools", "Bash,Read",
                        "--add-dir", img,
                        "--allowedTools", *permitidos, "--permission-mode", "dontAsk", "--strict-mcp-config",
                        "--setting-sources", ""],
                       capture_output=True, text=True, timeout=900, cwd=RAIZ)
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(str(salida.get("result"))[:300])
    m = re.search(r"\{.*\}", salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError(f"respuesta sin JSON: {salida.get('result', '')[:200]}")
    d = json.loads(m.group(0))
    d.setdefault("items", [])
    d.setdefault("dudas", [])
    d.setdefault("envio", {})
    return d


def haiku_json(prompt):
    r = subprocess.run([CLAUDE, "-p", prompt, "--model", "haiku", "--output-format", "json", "--tools", "",
                        "--strict-mcp-config", "--setting-sources", ""],
                       capture_output=True, text=True, timeout=300, cwd=RAIZ)
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(str(salida.get("result"))[:300])
    m = re.search(r"\{.*\}", salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError("respuesta sin JSON")
    return json.loads(m.group(0))


# ------------------------------------------------------------------ envío
def _direccion(c, id_direccion):
    return c.execute(text("SELECT * FROM direcciones WHERE id_direccion=:i AND activo"), {"i": id_direccion}).mappings().fetchone()


def agencia_exacta(c, nombre):
    if not nombre:
        return None
    return c.execute(text("SELECT * FROM shalom_agencias WHERE activo AND es_destino AND nombre = :n"), {"n": nombre}).mappings().fetchone()


def buscar_agencia(c, texto):
    """Agencia Shalom de destino a partir de lo que escribió el cliente. Devuelve (agencia | None, n_coincidencias)."""
    pal = [w for w in re.findall(r"[A-Za-zÁÉÍÓÚÑáéíóúñ0-9]{3,}", texto or "") if w.lower() not in ("shalom", "agencia", "destino")]
    if not pal:
        return None, 0
    cond = " AND ".join(f"(lugar ILIKE :w{i} OR distrito ILIKE :w{i} OR provincia ILIKE :w{i} OR departamento ILIKE :w{i} "
                        f"OR direccion ILIKE :w{i} OR nombre ILIKE :w{i})" for i in range(len(pal)))
    filas = c.execute(text(f"SELECT * FROM shalom_agencias WHERE activo AND es_destino AND {cond} LIMIT 10"),
                      {f"w{i}": f"%{w}%" for i, w in enumerate(pal)}).mappings().fetchall()
    return (filas[0] if len(filas) == 1 else None), len(filas)


def texto_envio(envio, dirreg, ag):
    if envio.get("tipo") == "AGENCIA":
        lugar = (ag["lugar"] if ag else None) or (dirreg["sede_entrega"].split(" - ")[0] if dirreg and dirreg["sede_entrega"] else None) \
            or envio.get("distrito") or ""
        return f"Agencia Shalom {str(lugar).title()}".strip()
    if envio.get("tipo") == "MOTO":
        dist = (dirreg["distrito"] if dirreg and dirreg["distrito"] else None) or envio.get("distrito") or ""
        return f"Delivery a {str(dist).title()}".strip() if dist else "Delivery en Lima"
    if envio.get("tipo") == "RECOJO":
        return "Recojo en tienda"
    return ""


def ficha_direccion(d):
    if d["tipo_envio"] == "AGENCIA":
        return (f"Recibe: {d['nombre_receptor']}\nDNI: {d['dni_receptor'] or '-'}\nTeléfono: {d['telefono_receptor'] or '-'}\n"
                f"Agencia: {d['agencia_nombre']} — {(d['sede_entrega'] or '').split(' · ')[0]}")
    return (f"Recibe: {d['nombre_receptor']}\nDirección: {d['direccion_texto'] or '-'}\nDistrito: {d['distrito'] or '-'}\n"
            f"Referencia: {d['referencia'] or '-'}\nTeléfono: {d['telefono_receptor'] or '-'}")


# ------------------------------------------------------------------ mensajes al cliente
def enviar_cliente(id_cliente, telefono, linea, texto, reply_to=None):
    import requests
    from utils import chat_id_waha, WAHA_KEY
    from waha_motor import url_waha
    chat_id = chat_id_waha(telefono)
    if not chat_id:
        return False
    payload = {"session": linea, "chatId": chat_id, "text": texto}
    if reply_to:
        payload["reply_to"] = reply_to
    headers = {"Content-Type": "application/json"}
    if WAHA_KEY:
        headers["X-Api-Key"] = WAHA_KEY
    r = requests.post(f"{url_waha('enviar_texto')}/api/sendText", json=payload, headers=headers, timeout=45)
    if r.status_code not in (200, 201) and reply_to:          # si citar falla, sin cita
        payload.pop("reply_to")
        r = requests.post(f"{url_waha('enviar_texto')}/api/sendText", json=payload, headers=headers, timeout=45)
    if r.status_code not in (200, 201):
        print(f"[pedido] WAHA rechazó el mensaje ({r.status_code}): {r.text[:200]}")
        return False
    try:            # ya se envió: si falla el historial no se informa como error (alguien lo reenviaría)
        with engine.begin() as c:
            c.execute(text("""INSERT INTO mensajes (id_cliente, telefono, tipo, contenido, fecha, leido, session_name, origen_bot)
                              VALUES (:i, :t, 'SALIENTE_BOT', :c, NOW(), TRUE, :s, :o)"""),
                      {"i": id_cliente, "t": telefono, "c": texto, "s": linea, "o": ORIGEN})
    except Exception as e:
        print(f"[pedido] mensaje enviado a {id_cliente}, pero no se guardó en el historial: {e}", file=sys.stderr)
    return True


def avisar_grupo(texto):
    import grupos_wsp
    return grupos_wsp.enviar_a_grupo(GRUPO_PEDIDOS, texto, LINEA_GRUPO)


def persona_atendio(c, id_cliente, desde):
    """¿Una persona (no un bot) ya le escribió al cliente después de `desde`?"""
    return bool(c.execute(text("""SELECT 1 FROM mensajes WHERE id_cliente=:c AND tipo LIKE 'SALIENTE%' AND origen_bot IS NULL
                                  AND fecha > :d LIMIT 1"""), {"c": id_cliente, "d": desde}).first())


# ------------------------------------------------------------------ flujo principal
def _venta_items(c, id_venta):
    return c.execute(text("""SELECT sku, SUM(cantidad) AS n FROM detalleventa WHERE id_venta=:v AND sku IS NOT NULL GROUP BY sku"""),
                     {"v": id_venta}).fetchall()


def procesar_pago(msg, y, ver=False):
    """msg: captura (id_mensaje, fecha, telefono, id_cliente, session_name, whatsapp_id, nombre_corto). y: Yape confirmado.
    Devuelve el texto para el grupo «Pedidos» (o None si no hay nada que hacer)."""
    asegurar()
    if not msg.get("id_cliente"):
        return None
    m_actual = "prueba" if ver else modo()
    with engine.connect() as c:
        if not ver and c.execute(text("SELECT 1 FROM pedido_auto WHERE id_mensaje=:i OR id_wp=:y"),
                                 {"i": msg["id_mensaje"], "y": y["id_wp"]}).first():
            return None
        yv = c.execute(text("SELECT id_venta, cobrado FROM yape_pagos WHERE id_wp=:i"), {"i": y["id_wp"]}).fetchone()
        id_venta = yv.id_venta if yv and yv.cobrado else None
        venta = None
        if id_venta:
            venta = c.execute(text("""SELECT v.*, COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$'
                THEN TRIM(v.pendiente_pago::text)::numeric END, 0) AS pend FROM ventas v WHERE id_venta=:v"""), {"v": id_venta}).mappings().fetchone()
    cli = (msg.get("nombre_corto") or msg["telefono"]).strip()
    contexto = (f"El pago ya quedó en la venta {id_venta} (total S/{_m(venta['total_venta'])}, saldo S/{_m(venta['pend'])}): "
                "arma el pedido igual, se comparará con esa venta." if venta else "Todavía no hay venta registrada para este pago.")
    try:
        an = analizar(msg["id_cliente"], cli, y["monto"], y["recibido"], contexto)
    except Exception as e:
        return f"🛒 No pude armar el pedido de {cli} desde el chat ({e}). Revísalo tú."
    dudas = list(an.get("dudas") or [])
    envio = an.get("envio") or {}
    if not venta and an.get("venta_existente"):
        with engine.connect() as c:
            venta = c.execute(text("""SELECT v.*, COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$'
                THEN TRIM(v.pendiente_pago::text)::numeric END, 0) AS pend FROM ventas v
                WHERE id_venta=:v AND id_cliente=:c AND NOT anulado"""), {"v": int(an["venta_existente"]), "c": msg["id_cliente"]}).mappings().fetchone()
        id_venta = venta["id_venta"] if venta else None
    pre = precio_pedido(an["items"], an.get("total_acordado"))
    if pre["no_existen"]:
        dudas.append("SKU que no existen: " + ", ".join(pre["no_existen"]))
    for it in ([] if venta else pre["items"]):        # con venta ya registrada el stock ya se descontó
        if it["stock_interno"] < it["cantidad"] and not it["proveedor"]:
            dudas.append(f"{it['sku']} {it['descripcion']}: sin stock en tienda ni en el proveedor")
    if not venta:
        import pedido_proveedor
        total_sku = {}
        for it in pre["items"]:
            total_sku[it["sku"]] = total_sku.get(it["sku"], 0) + it["cantidad"]
        propio = {it["sku"]: max(int(it["stock_interno"] or 0), 0) for it in pre["items"]}
        with engine.connect() as c:
            for v, n in pedido_proveedor.por_consultar(c, {s: n - propio[s] for s, n in total_sku.items()}):
                dudas.append(f"{v['sku']} {v['descripcion']}: consultar a Zigma si tiene {n} pares (su hoja no dice cuántos)")
    if not pre["items"]:
        dudas.append("no encontré en el chat qué productos pidió")
    with engine.connect() as c:
        dirreg = _direccion(c, envio.get("id_direccion")) if envio.get("id_direccion") else None
        if dirreg and dirreg["id_cliente"] != msg["id_cliente"]:
            dirreg = None
        ag = agencia_exacta(c, envio.get("agencia_shalom"))
        if dirreg and envio.get("tipo") and dirreg["tipo_envio"] != envio["tipo"]:
            dirreg = None                         # la registrada es de otro tipo (p. ej. Lima vs. Shalom): se piden datos
        if not envio.get("tipo"):
            dudas.append("no se sabe si el envío es en Lima (delivery) o a una agencia Shalom")
        comparacion = ""
        if venta:
            vi = {r.sku: int(r.n) for r in _venta_items(c, id_venta)}
            pi = {}
            for it in pre["items"]:
                pi[it["sku"]] = pi.get(it["sku"], 0) + it["cantidad"]
            difs = []
            for s in sorted(set(vi) | set(pi)):
                if vi.get(s, 0) != pi.get(s, 0):
                    difs.append(f"{s}: venta {vi.get(s, 0)} · chat {pi.get(s, 0)}")
            if abs(float(venta["total_venta"]) - pre["total"]) > 0.01:
                difs.append(f"total: venta S/{_m(venta['total_venta'])} · chat S/{_m(pre['total'])}")
            if difs:
                dudas.append(f"la venta {id_venta} no coincide con el chat ({'; '.join(difs)})")
            else:
                comparacion = f"✅ Coincide con la venta {id_venta}."
        else:
            if float(y["monto"]) > pre["total"] + 0.01 and pre["items"]:
                dudas.append(f"pagó S/{_m(y['monto'])} y el pedido suma S/{_m(pre['total'])}")
    total = float(venta["total_venta"]) if venta else pre["total"]
    pagado = (float(venta["total_venta"]) - float(venta["pend"])) if venta else float(y["monto"])
    saldo = round(max(total - pagado, 0), 2)

    # ---- texto para el cliente
    lista = "\n".join(f"• {it['cantidad']} × {it['descripcion']} — S/{_m(it['cantidad'] * it['precio'])}" for it in pre["items"])
    env_txt = texto_envio(envio, dirreg, ag)
    if env_txt and envio.get("tipo") == "MOTO" and envio.get("courier") in ("INDRIVER", "OTRO"):
        lista += f"\n🚚 Envío por {'InDrive' if envio['courier'] == 'INDRIVER' else 'courier'} — {env_txt} (el envío se paga al conductor)"
    elif env_txt and envio.get("tipo") != "RECOJO":
        lista += f"\n🚚 Envío gratuito — {env_txt}"
    elif env_txt:
        lista += f"\n🏬 {env_txt}"
    cab = f"✅ *¡Pago conforme!* Recibimos tu Yape de S/{_m(y['monto'])}. ¡Gracias! 💜"
    if dudas:
        texto_cli = cab + "\nEn un momento te confirmamos el detalle de tu pedido."
        estado = "con_dudas"
    else:
        texto_cli = (f"{cab}\n\n🧾 *Tu pedido:*\n{lista}\n*Total: S/{_m(total)}*"
                     + (f" · Pagado ✅" if saldo <= 0 else f" · Pagado: S/{_m(pagado)} · Saldo al recibir: S/{_m(saldo)}"))
        if envio.get("tipo") == "RECOJO":
            estado = "listo"
        elif dirreg:
            texto_cli += (f"\n\n📦 Lo enviaremos con estos datos:\n{ficha_direccion(dirreg)}\n\n"
                          "¿Confirmas que lo enviemos ahí? Respóndenos *SÍ* o envíanos los datos nuevos.")
            estado = "esperando_confirmacion"
        else:
            form = FORM_SHALOM if envio.get("tipo") == "AGENCIA" else FORM_LIMA
            texto_cli += f"\n\n📋 Para programar tu envío, envíanos por favor estos datos:\n{form}"
            estado = "esperando_datos"

    # ---- plan (lo que se hará al enviar: en modo prueba espera el «conforme» del grupo)
    with engine.connect() as c:
        atendido = persona_atendio(c, msg["id_cliente"], msg["fecha"])
    plan = {
        "crear_venta": bool(not dudas and not venta and pre["items"]),
        "items": pre["items"], "total": pre["total"], "pago": float(y["monto"]),
        "env_txt": ficha_direccion(dirreg).replace("\n", " · ") if dirreg else env_txt,
        "tipo_envio": envio.get("tipo"), "courier": envio.get("courier"), "id_direccion": dirreg["id_direccion"] if dirreg else None,
        "texto_cli": texto_cli, "estado_siguiente": estado, "whatsapp_id": msg.get("whatsapp_id"), "dudas": dudas,
    }
    if ver:
        id_pedido = None
    else:
        with engine.begin() as c:
            id_pedido = c.execute(text("""INSERT INTO pedido_auto (id_cliente, id_mensaje, id_wp, telefono, linea, estado, analisis, id_venta,
                    id_direccion, tipo_envio, mensaje, ultimo_leido)
                VALUES (:c, :m, :y, :t, :l, 'por_aprobar', CAST(:a AS jsonb), :v, :d, :te, :txt,
                        (SELECT MAX(id_mensaje) FROM mensajes WHERE id_cliente = :c)) RETURNING id"""),
                {"c": msg["id_cliente"], "m": msg["id_mensaje"], "y": y["id_wp"], "t": msg["telefono"], "l": msg["session_name"],
                 "a": json.dumps(dict(an, precio=pre, plan=plan), ensure_ascii=False, default=str),
                 "v": id_venta, "d": plan["id_direccion"], "te": envio.get("tipo"), "txt": texto_cli}).scalar()

    # ---- aviso al grupo «Pedidos»
    g = [f"🛒 *Pedido #{id_pedido or '-'} de {cli}* (armado del chat): {an.get('resumen') or ''}".strip()]
    g.append(lista or "(sin productos)")
    g.append(f"Total S/{_m(total)} · pagado S/{_m(pagado)}" + (f" · saldo S/{_m(saldo)}" if saldo > 0 else "")
             + (f" · {pre['detalle_promo']}" if pre["detalle_promo"] else ""))
    if dirreg:
        g.append(f"📦 Dirección registrada: {ficha_direccion(dirreg).replace(chr(10), ' · ')}")
    if comparacion:
        g.append(comparacion)
    if dudas:
        g.append("❓ *Dudas* (al cliente solo le iría «pago conforme»):\n" + "\n".join(f"• {d}" for d in dudas))
    if atendido:
        g.append("👤 Ya le escribió una persona después de su captura.")
    if m_actual == "activo" and not ver:
        if atendido:
            with engine.begin() as c:
                c.execute(text("UPDATE pedido_auto SET estado='humano' WHERE id=:i"), {"i": id_pedido})
            g.append("No le mandé nada ni creé la venta.")
        else:
            g.append(ejecutar(id_pedido))
    else:
        g.append(("🧾 Al aprobarlo creo la venta con este Yape.\n" if plan["crear_venta"] else "")
                 + f"💬 *Mensaje para el cliente:*\n«{texto_cli}»\n\n"
                 + f"👉 Responde *conforme* (o «conforme #{id_pedido or '-'}») y se lo envío; «descarta #{id_pedido or '-'}» si no.")
    return "\n".join(g)


def ejecutar(id_pedido, por="automático"):
    """Hace lo planeado para un pedido: crea la venta (si corresponde) y le envía el mensaje al cliente.
    Devuelve el texto del resultado."""
    with engine.connect() as c:
        p = c.execute(text("SELECT * FROM pedido_auto WHERE id=:i"), {"i": int(id_pedido)}).mappings().fetchone()
        if not p:
            raise ValueError(f"No existe el pedido #{id_pedido}.")
        if p["estado"] not in ("por_aprobar",):
            raise ValueError(f"El pedido #{id_pedido} ya está «{p['estado']}».")
        plan = (p["analisis"] or {}).get("plan") or {}
        yv = c.execute(text("SELECT id_venta, cobrado FROM yape_pagos WHERE id_wp=:i"), {"i": p["id_wp"]}).fetchone()
    res, id_venta = [], p["id_venta"]
    if plan.get("crear_venta"):
        if yv and yv.cobrado and yv.id_venta:
            id_venta = yv.id_venta
            res.append(f"ℹ️ El pago ya quedó en la venta {id_venta} mientras tanto: no creé otra.")
        else:
            import preventas
            tipo = plan.get("tipo_envio")
            idp = preventas.crear(
                p["id_cliente"], plan["items"], tipo_envio={"AGENCIA": "Agencia", "MOTO": "Motorizado"}.get(tipo, "Otros"),
                tipo_envio_db=tipo or "OTROS", costo_envio=0, total=plan["total"], pago_esperado=plan["pago"],
                nota=f"Pedido armado del chat ({por})", texto_direccion=plan.get("env_txt") or "", id_direccion=plan.get("id_direccion"),
                envio_moto=({"courier": "ESERVICE", "tarifa": 10.0} if plan.get("courier") in (None, "ESERVICE")
                            else {"courier": plan["courier"], "envio_paga": "cliente"}) if tipo == "MOTO" else None,
                clave=str(random.randint(1000, 9999)) if tipo == "AGENCIA" else None)
            with engine.begin() as c:
                c.execute(text("UPDATE preventas SET yapes_previos_revisados=NOW() WHERE id_preventa=:i"), {"i": idp})
            r = preventas.convertir_con_yape(idp, p["id_wp"], por=f"pedido {por}")
            id_venta = r["id_venta"]
            res.append(f"🧾 Creé la *venta {id_venta}* (preventa #{idp} convertida con este Yape)."
                       + ("\n" + preventas.texto_aviso_faltantes(r["faltantes"]) if r["faltantes"] else ""))
    mensaje, siguiente = p["mensaje"], plan.get("estado_siguiente")
    if siguiente in ("esperando_confirmacion", "esperando_datos"):
        import envio_datos              # a los 10 min de la venta ya se le pudo escribir por la dirección: no se repite
        with engine.begin() as c:
            if envio_datos.ya_pedido(c, id_venta):
                mensaje, siguiente = re.split(r"\n\n(?:📦 Lo enviaremos|📋 Para programar)", mensaje)[0], "listo"
                res.append("ℹ️ La dirección ya se le había consultado aparte: no la repetí.")
    enviado = enviar_cliente(p["id_cliente"], p["telefono"], p["linea"], mensaje, plan.get("whatsapp_id"))
    estado = siguiente if enviado else "error_envio"
    if plan.get("dudas") and enviado:
        estado = "con_dudas"
    with engine.begin() as c:
        c.execute(text("""UPDATE pedido_auto SET estado=:e, id_venta=:v, enviado_en=:env, actualizado=NOW(),
                          ultimo_leido=(SELECT MAX(id_mensaje) FROM mensajes WHERE id_cliente = :c) WHERE id=:i"""),
                  {"e": estado, "v": id_venta, "env": dt.datetime.now() if enviado else None, "c": p["id_cliente"], "i": p["id"]})
    if enviado:
        res.append("💬 Le respondí citando su captura" + (" y espero que confirme la dirección." if estado == "esperando_confirmacion"
                   else " y le pedí sus datos de envío." if estado == "esperando_datos" else "."))
    else:
        res.append("⚠️ No pude enviarle el mensaje por WhatsApp.")
    return "\n".join(res)


def descartar(id_pedido):
    with engine.begin() as c:
        return c.execute(text("UPDATE pedido_auto SET estado='descartado', actualizado=NOW() WHERE id=:i AND estado='por_aprobar'"),
                         {"i": int(id_pedido)}).rowcount


# ------------------------------------------------------------------ respuesta del cliente
def _registrar_direccion(c, p, tipo, d, ag):
    c.execute(text("UPDATE direcciones SET es_principal=FALSE WHERE id_cliente=:c"), {"c": p["id_cliente"]})
    if tipo == "AGENCIA":
        import views.agencia_shalom as vas
        sede = vas.sede_texto(ag) if ag else (d.get("agencia") or "")
        idd = c.execute(text("""INSERT INTO direcciones (id_cliente, tipo_envio, nombre_receptor, telefono_receptor, dni_receptor,
                agencia_nombre, sede_entrega, observacion, activo, es_principal, shalom_destino)
            VALUES (:c, 'AGENCIA', :n, :t, :dni, 'Shalom', :s, :o, TRUE, TRUE, :sd) RETURNING id_direccion"""),
            {"c": p["id_cliente"], "n": d.get("nombre"), "t": d.get("telefono"), "dni": d.get("dni"), "s": sede[:100],
             "o": d.get("observacion"), "sd": ag["nombre"] if ag else None}).scalar()
        texto_dir = f"Shalom - {sede} [DNI: {d.get('dni')}]"
    else:
        idd = c.execute(text("""INSERT INTO direcciones (id_cliente, tipo_envio, nombre_receptor, telefono_receptor, direccion_texto,
                distrito, referencia, gps_link, observacion, activo, es_principal)
            VALUES (:c, 'MOTO', :n, :t, :dir, :dist, :ref, :gps, :o, TRUE, TRUE) RETURNING id_direccion"""),
            {"c": p["id_cliente"], "n": d.get("nombre"), "t": d.get("telefono"), "dir": d.get("direccion"), "dist": d.get("distrito"),
             "ref": d.get("referencia"), "gps": d.get("gps"), "o": d.get("observacion")}).scalar()
        texto_dir = f"{d.get('direccion')} - {d.get('distrito')}" + (f" (Ref: {d.get('referencia')})" if d.get("referencia") else "")
    if p["id_venta"]:
        c.execute(text("""UPDATE ventas SET tipo_envio=:t, nota = COALESCE(nota, '') || ' | Envío: ' || :td,
                          clave_seguridad = CASE WHEN :t = 'Agencia' THEN COALESCE(clave_seguridad, :k) ELSE clave_seguridad END
                          WHERE id_venta=:v"""),
                  {"t": "Agencia" if tipo == "AGENCIA" else "Motorizado", "td": texto_dir, "k": str(random.randint(1000, 9999)),
                   "v": p["id_venta"]})
        if tipo == "MOTO":
            import envios_moto
            envios_moto.crear(c, p["id_venta"], courier="ESERVICE", tarifa=10.0)
    return idd, texto_dir


def seguir():
    """Respuestas de los clientes a los que se les pidió confirmar la dirección o enviar sus datos."""
    asegurar()
    with engine.connect() as c:
        pend = c.execute(text("""SELECT p.*, cl.nombre_corto FROM pedido_auto p JOIN clientes cl USING (id_cliente)
            WHERE p.estado IN ('esperando_confirmacion', 'esperando_datos') AND p.enviado_en IS NOT NULL
              AND p.enviado_en > NOW() - INTERVAL '3 days'""")).mappings().fetchall()
    for p in pend:
        with engine.connect() as c:
            if persona_atendio(c, p["id_cliente"], p["enviado_en"]):
                c.execute(text("UPDATE pedido_auto SET estado='humano', actualizado=NOW() WHERE id=:i"), {"i": p["id"]})
                c.commit()
                continue
            nuevos = c.execute(text("""SELECT id_mensaje, fecha, contenido, (archivo_data IS NOT NULL) AS archivo FROM mensajes
                WHERE id_cliente=:c AND tipo='ENTRANTE' AND id_mensaje > :u ORDER BY id_mensaje"""),
                {"c": p["id_cliente"], "u": p["ultimo_leido"] or 0}).mappings().fetchall()
        textos = [n for n in nuevos if (n["contenido"] or "").strip() and "Archivo Multimedia" not in (n["contenido"] or "")]
        if not textos or dt.datetime.now() - nuevos[-1]["fecha"] < dt.timedelta(minutes=2):
            continue                                   # espera a que termine de escribir
        cli = p["nombre_corto"].strip()
        try:
            r = haiku_json(PROMPT_RESPUESTA.format(nuestro=p["mensaje"], respuesta="\n".join(t["contenido"] for t in textos)))
        except Exception as e:
            print(f"[pedido] no se pudo leer la respuesta de {cli}: {e}")
            continue
        estado, nota, aviso, al_cliente = p["estado"], None, None, None
        datos = {k: (str(v).strip() if v not in (None, "") else None) for k, v in (r.get("datos") or {}).items()}
        tipo = p["tipo_envio"] or ("AGENCIA" if datos.get("agencia") or datos.get("dni") else "MOTO")
        with engine.begin() as c:
            if r.get("respuesta") == "confirma" and p["estado"] == "esperando_confirmacion":
                estado = "listo"
                al_cliente = "¡Perfecto! ✅ Lo enviamos a esos datos. Te avisaremos cuando salga tu pedido. 💜"
                aviso = f"✅ {cli} confirmó la dirección registrada" + (f": venta {p['id_venta']} lista para despachar." if p["id_venta"] else ".")
            elif r.get("respuesta") == "datos":
                req = ["nombre", "dni", "telefono", "agencia"] if tipo == "AGENCIA" else ["nombre", "direccion", "distrito", "telefono"]
                faltan = [k for k in req if not datos.get(k)]
                ag, n_ag = (buscar_agencia(c, datos.get("agencia")) if tipo == "AGENCIA" and datos.get("agencia") else (None, 0))
                if tipo == "AGENCIA" and datos.get("dni") and not re.fullmatch(r"\d{8}", datos["dni"]):
                    faltan.append("dni (8 dígitos)")
                if faltan:
                    nombres = {"nombre": "nombre completo", "dni": "DNI", "telefono": "teléfono", "agencia": "agencia Shalom de destino",
                               "direccion": "dirección exacta", "distrito": "distrito", "dni (8 dígitos)": "DNI (8 dígitos)"}
                    if (p["recordatorios"] or 0) < 1:
                        al_cliente = "¡Gracias! 🙌 Nos falta: " + ", ".join(nombres.get(f, f) for f in faltan) + "."
                        c.execute(text("UPDATE pedido_auto SET recordatorios = COALESCE(recordatorios, 0) + 1 WHERE id=:i"), {"i": p["id"]})
                    else:
                        estado = "humano"
                        aviso = f"📋 {cli} mandó sus datos incompletos (falta {', '.join(faltan)}). Atiéndelo tú."
                else:
                    idd, texto_dir = _registrar_direccion(c, p, tipo, datos, ag)
                    estado = "listo"
                    al_cliente = "¡Gracias! ✅ Registramos tus datos de envío. Te avisaremos cuando salga tu pedido. 💜"
                    aviso = (f"📋 {cli} mandó sus datos y los registré (dirección principal): {texto_dir}"
                             + (f". Venta {p['id_venta']} lista para despachar." if p["id_venta"] else "."))
                    if tipo == "AGENCIA" and not ag and p["id_venta"]:      # se le proponen agencias cercanas; sigue envio_datos.py
                        import envio_datos
                        previa = envio_datos.agencia_de(c, p["id_direccion"])
                        d_ag = {"nombre": datos.get("nombre"), "dni": datos.get("dni"), "telefono": datos.get("telefono"),
                                "agencia": "Shalom", "destino": datos["agencia"], "observacion": datos.get("observacion")}
                        al_cliente = envio_datos.esperar_agencia(c, p["id_venta"], p["id_cliente"], p["telefono"], p["linea"], d_ag, idd, previa)
                        aviso = (f"📋 {cli} mandó sus datos y los registré (dirección principal): {texto_dir}.\n⚠️ No encontré la agencia Shalom "
                                 f"exacta para «{datos['agencia']}» ({n_ag} coincidencias): le propuse alternativas o le pedí su ubicación. "
                                 f"La venta {p['id_venta']} aún NO está lista para despachar.")
                    elif tipo == "AGENCIA" and not ag:
                        aviso += (f"\n⚠️ No pude elegir la agencia Shalom exacta para «{datos.get('agencia')}» "
                                  f"({n_ag} coincidencias): elígela en la venta antes de registrar el envío.")
                    nota = f"dirección {idd}"
            else:
                estado = "humano"
                aviso = f"💬 {cli} respondió: «{' / '.join(t['contenido'] for t in textos)[:300]}». Atiéndelo tú."
            c.execute(text("UPDATE pedido_auto SET estado=:e, ultimo_leido=:u, nota=COALESCE(:n, nota), actualizado=NOW() WHERE id=:i"),
                      {"e": estado, "u": nuevos[-1]["id_mensaje"], "n": nota, "i": p["id"]})
        for m in ([al_cliente] if isinstance(al_cliente, str) else al_cliente or []):
            enviar_cliente(p["id_cliente"], p["telefono"], p["linea"], m)
        if aviso:
            avisar_grupo(aviso)
        print(f"[pedido] {cli}: {r.get('respuesta')} → {estado}")


if __name__ == "__main__":
    if "--seguir" in sys.argv:
        seguir()
    elif "--ver" in sys.argv:
        idm = int(sys.argv[sys.argv.index("--ver") + 1])
        with engine.connect() as c:
            msg = c.execute(text("""SELECT m.id_mensaje, m.fecha, m.telefono, m.id_cliente, m.session_name, m.whatsapp_id, cl.nombre_corto
                FROM mensajes m LEFT JOIN clientes cl USING (id_cliente) WHERE m.id_mensaje=:i"""), {"i": idm}).mappings().fetchone()
            k = (int(sys.argv[sys.argv.index("--yape") + 1]) if "--yape" in sys.argv
                 else c.execute(text("SELECT id_wp FROM yape_capturas WHERE id_mensaje=:i"), {"i": idm}).scalar())
            y = c.execute(text("SELECT * FROM yape_pagos WHERE id_wp=:i"), {"i": k}).mappings().fetchone() if k else None
        if not y:
            sys.exit("Esa captura no tiene un Yape confirmado (corre antes yape_capturas.py --ver).")
        print(procesar_pago(dict(msg), dict(y), ver=True))
