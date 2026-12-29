"""
yape_capturas.py — Fotos que mandan los clientes por WhatsApp: ¿es la captura de un Yape? (pedido del usuario, 17-dic-2026)

Cada imagen ENTRANTE de un chat (KM o LENTES) se mira con Haiku:
  • No es un comprobante de pago → no se hace nada.
  • Es un Yape → se coteja el monto y el código de seguridad con los Yapes que llegaron al 986 203 398 (yape_pagos):
      1. La venta del cliente ya lo incluye (se creó después del Yape con ese pago) → solo se asocia.
      2. Preventa abierta del cliente → se convierte en venta con ese pago (preventas.convertir_con_yape).
      3. Venta del cliente con saldo pendiente → se descuenta: «adelanto» (queda saldo) o «completa el pago».
         Si la venta se creó justo antes del Yape y lo ya pagado es ese monto, se asume que ya se registró: solo se asocia.
      4. Nada de eso → «falta elaborar la venta».
    Si el Yape aún no llegó se reintenta 30 min; después se avisa que no llegó (posible captura falsa o de otra cuenta).
  • Plin / transferencia → solo se informa (no hay notificaciones con qué cotejar).
Ventas automáticas, pagos aplicados y «falta elaborar la venta» → grupo «Pedidos»; lo que no cuadra (Yape que no llegó,
pago a otra persona, Plin/transferencia sin cotejar, dudas) → «Revisión Yape»; captura de algo ya registrado → sin aviso. Lo llama yape_revision.py (cron cada 5 min) antes de avisar los Yapes.

Tablas: yape_capturas (id_mensaje, estado, lectura, id_wp, accion).

Uso:
    python yape_capturas.py               # procesa lo pendiente
    python yape_capturas.py --ver ID      # lee esa foto y muestra qué haría, sin cambiar ni avisar nada
"""
import datetime as dt
import hashlib
import json
import re
import sys

from sqlalchemy import text

from database import engine

GRUPO = "120363433064282398@g.us"       # «Revisión Yape»: solo lo que no cuadra
GRUPO_PEDIDOS = "120363434927950608@g.us"   # «Pedidos»: ventas automáticas, pagos aplicados y pagos sin venta
LINEA = "principal"
ESPERA_YAPE_MIN = 30
DESDE_DEFECTO = "2026-12-17 17:00"
PEND = ("COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' "
        "THEN TRIM(v.pendiente_pago::text)::numeric END, 0)")

PROMPT = """Mira la imagen {rutas}. Alguien la mandó por WhatsApp a una tienda (un cliente o el motorizado que entrega).
Puede ser una captura de pantalla o una FOTO de un celular tomada a lo lejos (reflejos, inclinada, borrosa).
¿Muestra un comprobante de pago (Yape, Plin, transferencia, depósito)?
Responde SOLO un JSON, sin texto extra:
{{"es_pago": true|false, "app": "Yape" | "Plin" | "transferencia" | "otro" | null, "monto": número o null,
"codigo_seguridad": "3 dígitos" o null, "nro_operacion": "texto" o null, "fecha": "AAAA-MM-DD" o null, "hora": "HH:MM" (24 h) o null,
"destinatario": "nombre y/o número de quien RECIBE el dinero" o null, "a_nuestro_yape": true | false | null}}
- En Yape («¡Yapeaste!» S/ 55, «David Per*», «Código de seguridad 9 0 8», «Nro. de operación …») el código de seguridad son
  los 3 dígitos en cuadritos. Si no se distinguen con claridad, pon null: NO adivines dígitos ni el monto.
- a_nuestro_yape: true si el dinero va a «David Per*», «David E Perez A», «986 203 398» o «*** *** 398» (Plin/bancos
  «Enviado a … 986 203 398 - Yape» también); false si va a otra persona (p. ej. «Ivan Ala*»); null si no se ve.
- Fotos de productos, billetes, paquetes, rótulos, fachadas, personas o chats sin comprobante → es_pago false."""


def _m(x):
    x = float(x or 0)
    return f"{x:.0f}" if abs(x - round(x)) < 0.005 else f"{x:.2f}"


def asegurar():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS yape_capturas (
            id_mensaje INTEGER PRIMARY KEY, id_cliente INTEGER, fecha TIMESTAMP, estado TEXT,  -- no_pago / esperando / hecho / sin_yape / otro_medio
            lectura JSONB, id_wp BIGINT, accion TEXT, procesado TIMESTAMP DEFAULT NOW())"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS yape_capturas_lecturas (hash TEXT PRIMARY KEY, datos JSONB, creado TIMESTAMP DEFAULT NOW())"""))


def es_imagen(b):
    return b[:3] == b"\xff\xd8\xff" or b[:8] == b"\x89PNG\r\n\x1a\n" or (b[:4] == b"RIFF" and b[8:12] == b"WEBP")


def leer(b):
    h = hashlib.sha1(b).hexdigest()
    with engine.connect() as c:
        v = c.execute(text("SELECT datos FROM yape_capturas_lecturas WHERE hash=:h"), {"h": h}).scalar()
    if v is not None:
        return v
    import eservice
    datos = eservice.haiku(PROMPT, [b])
    with engine.begin() as c:
        c.execute(text("INSERT INTO yape_capturas_lecturas (hash, datos) VALUES (:h, CAST(:d AS jsonb)) ON CONFLICT DO NOTHING"),
                  {"h": h, "d": json.dumps(datos, ensure_ascii=False)})
    return datos


def a_nosotros(lect):
    """Comprobante de otro banco cuyo destinatario parece el nuestro («DAVID ED*** PE*** AY***, destino YAPE»): se coteja con los
    Yapes recibidos (BCP los avisa por correo) antes de decir que no se puede."""
    return lect.get("a_nuestro_yape") is None and bool(re.search(r"david", str(lect.get("destinatario") or ""), re.I))


def _codigos(lect):
    """Códigos posibles: el leído y los 3 últimos dígitos del Nro. de operación (en Yape son el mismo número)."""
    cods = set()
    es_yape = str(lect.get("app") or "").lower() == "yape"
    for v in (lect.get("codigo_seguridad"), str(lect.get("nro_operacion") or "")[-3:] if es_yape else None):
        v = re.sub(r"\D", "", str(v or ""))
        if len(v) == 3:
            cods.add(v)
    return cods


def _hora_comprobante(lect):
    try:
        return dt.datetime.fromisoformat(f"{lect['fecha']}T{lect['hora']}")
    except Exception:
        return None


def buscar_yape(c, lect, msg):
    """Yape recibido que corresponde al comprobante (captura o foto a lo lejos). msg: fecha e id_cliente.
    Orden: monto + código exacto → monto + hora del comprobante (±3 min) → monto + código con un dígito distinto y
    hora cercana → monto + hora del mensaje (solo si es el único)."""
    monto = lect.get("monto")
    if not monto:
        return None
    cods = _codigos(lect)
    t = msg["fecha"]
    filas = c.execute(text("""SELECT * FROM yape_pagos WHERE es_pago AND ABS(monto - :m) < 0.01 AND recibido BETWEEN :d AND :h
                              ORDER BY ABS(EXTRACT(EPOCH FROM (recibido - :t)))"""),
                      {"m": float(monto), "d": t - dt.timedelta(days=2), "h": t + dt.timedelta(minutes=15), "t": t}).mappings().fetchall()
    con_cod = [y for y in filas if y["codigo"] in cods]
    if con_cod:
        return dict(con_cod[0], _por="monto y código")
    hc = _hora_comprobante(lect)
    if hc:
        por_hora = [y for y in filas if abs((y["recibido"] - hc).total_seconds()) <= 180]
        if len(por_hora) == 1:
            return dict(por_hora[0], _por="monto y hora del comprobante" + (" (el código no se leyó bien)" if cods else ""))
    casi = [y for y in filas if y["codigo"] and any(sum(a != b for a, b in zip(y["codigo"], k)) == 1 for k in cods)
            and abs((y["recibido"] - (hc or t)).total_seconds()) <= 3 * 3600]
    if len(casi) == 1:
        return dict(casi[0], _por="monto y código (un dígito se leyó distinto)")
    cerca = [y for y in filas if t - dt.timedelta(hours=3) <= y["recibido"] <= t + dt.timedelta(minutes=15)]
    if len(cerca) > 1 and msg.get("id_cliente"):
        import yape_cli as yc
        nombres = c.execute(text("SELECT nombre, apellido, nombre_corto FROM clientes WHERE id_cliente=:i"),
                            {"i": msg["id_cliente"]}).fetchone()
        cerca = [y for y in cerca if yc.coincide_nombre(y["nombre"], *nombres)] if nombres else []
    if len(cerca) == 1 and not cods and not hc:
        return dict(cerca[0], _por="monto y hora (el comprobante no muestra código ni hora legibles)")
    return None


def decidir(c, y, msg):
    """Qué hacer con un Yape confirmado por captura. Devuelve (accion, datos)."""
    idc = msg["id_cliente"]
    if y.get("cobrado") or (y.get("uso") or "").startswith("eservice") or (y.get("uso") or "").startswith("abono"):
        return "ya_registrado", {"id_venta": y.get("id_venta")}
    if not idc:
        return "falta_venta", {}
    m = float(y["monto"])
    # 1) venta creada después del Yape que ya incluye ese pago
    v = c.execute(text(f"""SELECT v.id_venta, v.total_venta, {PEND} AS pend, v.fecha_venta FROM ventas v
        WHERE v.id_cliente=:c AND NOT v.anulado AND v.fecha_venta >= :d AND v.total_venta - {PEND} >= :m - 0.01
          AND NOT EXISTS (SELECT 1 FROM yape_pagos y WHERE y.id_venta = v.id_venta AND y.cobrado IS NOT NULL)
        ORDER BY v.fecha_venta LIMIT 1"""), {"c": idc, "d": y["recibido"] - dt.timedelta(minutes=30), "m": m}).mappings().fetchone()
    if v:
        return "ya_en_venta", dict(v)
    # 2) preventa abierta del cliente
    pv = c.execute(text("""SELECT * FROM preventas WHERE id_cliente=:c AND estado='abierta' AND total >= :m - 0.01
                           ORDER BY (ABS(COALESCE(pago_esperado, total) - :m) < 0.01 OR ABS(total - :m) < 0.01) DESC, creada DESC LIMIT 1"""),
                    {"c": idc, "m": m}).mappings().fetchone()
    if pv:
        return "convertir_preventa", dict(pv)
    # 3) venta anterior con saldo pendiente
    v = c.execute(text(f"""SELECT v.id_venta, v.total_venta, {PEND} AS pend, v.fecha_venta FROM ventas v
        WHERE v.id_cliente=:c AND NOT v.anulado AND {PEND} > 0 AND v.fecha_venta > NOW() - INTERVAL '60 days'
        ORDER BY (ABS({PEND} - :m) < 0.01) DESC, v.fecha_venta DESC LIMIT 1"""), {"c": idc, "m": m}).mappings().fetchone()
    if v:
        return ("completa" if m >= float(v["pend"]) - 0.01 else "adelanto"), dict(v)
    return "falta_venta", {}


def aplicar(c_ro, accion, d, y, msg, ver=False):
    """Ejecuta la acción y devuelve el texto del aviso."""
    import yape_cli as yc
    cli = msg["nombre_corto"] or msg["telefono"]
    linea = "KM" if msg["session_name"] == "principal" else "LENTES"
    cab = (f"📸 *Captura de Yape S/{_m(y['monto'])}* de {cli} (chat {linea}, {msg['fecha']:%d-%m %H:%M})\n"
           f"✔️ Coincide con el Yape #{y['id_wp']} de {y['nombre']} ({y['recibido']:%d-%m %H:%M}) por {y['_por']}.")
    sim = " (simulación)" if ver else ""
    if accion == "ya_registrado":
        return cab + (f"\nYa estaba registrado (venta {d['id_venta']})." if d.get("id_venta") else "\nYa estaba registrado.")
    if accion == "ya_en_venta":
        if not ver:
            with engine.begin() as c:
                c.execute(text("""UPDATE yape_pagos SET revision='venta', id_venta=:v, cobrado=COALESCE(cobrado, NOW()), revisado=NOW(),
                    id_cliente=:c, revision_nota='captura del cliente; ya incluido en la venta' WHERE id_wp=:i"""),
                          {"v": d["id_venta"], "c": msg["id_cliente"], "i": y["id_wp"]})
        resto = f"queda S/{_m(d['pend'])} por cobrar" if float(d["pend"]) > 0 else "pagada completa"
        return cab + f"\n✅ Ya está en la venta {d['id_venta']} ({resto}). Solo lo asocié{sim}."
    if accion == "convertir_preventa":
        if ver:
            return cab + f"\n🧾 Hay una preventa #{d['id_preventa']} (S/{_m(d['total'])}): la convertiría en venta{sim}."
        import preventas
        r = preventas.convertir_con_yape(d["id_preventa"], y["id_wp"], por="captura de Yape")
        txt = cab + (f"\n🧾 Convertí la preventa #{d['id_preventa']} en la *venta {r['id_venta']}* con este pago. "
                     + (f"Adelanto: queda S/{_m(r['pendiente'])} al recibir." if r["pendiente"] > 0 else "Pagada completa."))
        if r["faltantes"]:
            txt += "\n" + preventas.texto_aviso_faltantes(r["faltantes"])
        return txt
    if accion in ("adelanto", "completa"):
        pend = float(d["pend"])
        m = float(y["monto"])
        # venta creada poco antes del Yape con ese mismo monto ya pagado → probablemente ya lo registraste al crearla
        pagado = float(d["total_venta"]) - pend
        if abs(pagado - m) < 0.01 and y["recibido"] - d["fecha_venta"] < dt.timedelta(hours=2) and y["recibido"] >= d["fecha_venta"]:
            if not ver:
                yc.marcar(y["id_wp"], "venta", "captura del cliente; parece ya registrado como adelanto", d["id_venta"], msg["id_cliente"])
            return cab + (f"\nℹ️ La venta {d['id_venta']} ya tiene S/{_m(pagado)} pagado (justo este monto) y queda S/{_m(pend)}: "
                          "parece que ya lo registraste como adelanto, no lo descuento. Si no, respóndeme «descuéntalo».")
        nuevo = round(max(pend - m, 0), 2)
        if not ver:
            with engine.begin() as c:
                c.execute(text("UPDATE ventas SET pendiente_pago=:n WHERE id_venta=:v"), {"n": str(nuevo), "v": d["id_venta"]})
                c.execute(text("""UPDATE yape_pagos SET revision='venta', id_venta=:v, cobrado=NOW(), revisado=NOW(), id_cliente=:c,
                    revision_nota=:n WHERE id_wp=:i"""), {"v": d["id_venta"], "c": msg["id_cliente"], "i": y["id_wp"],
                                                          "n": f"captura del cliente: {accion}"})
                c.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
        if accion == "completa":
            extra = f" (pagó S/{_m(m - pend)} de más)" if m - pend > 0.01 else ""
            return cab + f"\n💰 *Completa el pago* de la venta {d['id_venta']}: saldo S/{_m(pend)} → S/0{extra}{sim}."
        return cab + f"\n💵 *Adelanto* para la venta {d['id_venta']}: saldo S/{_m(pend)} → S/{_m(nuevo)}{sim}."
    # falta_venta
    if not ver:
        yc.marcar(y["id_wp"], "posible", "captura del cliente; falta elaborar la venta", None, msg["id_cliente"])
    return cab + ("\n📝 *Falta elaborar la venta*: no tiene preventa ni venta con saldo." if msg["id_cliente"]
                  else "\n📝 *Falta elaborar la venta* (el chat no está vinculado a un cliente).")


def procesar(ver=None):
    asegurar()
    import preventas
    preventas.asegurar_tablas()
    with engine.connect() as c:
        desde = c.execute(text("SELECT valor FROM ajustes WHERE clave='yape_capturas_desde'")).scalar() or DESDE_DEFECTO
        q = """SELECT m.id_mensaje, m.fecha, m.telefono, m.id_cliente, m.session_name, m.archivo_data, m.whatsapp_id, cl.nombre_corto, k.estado
               FROM mensajes m LEFT JOIN clientes cl USING (id_cliente) LEFT JOIN yape_capturas k USING (id_mensaje)
               WHERE m.tipo='ENTRANTE' AND m.archivo_data IS NOT NULL"""
        if ver:
            filas = c.execute(text(q + " AND m.id_mensaje=:i"), {"i": ver}).mappings().fetchall()
        else:
            filas = c.execute(text(q + """ AND m.fecha >= CAST(:d AS timestamp) AND (k.id_mensaje IS NULL OR k.estado='esperando')
                                       ORDER BY m.fecha"""), {"d": desde}).mappings().fetchall()
    import grupos_wsp
    for msg in filas:
        b = bytes(msg["archivo_data"])
        nuevo = {"estado": None, "lectura": None, "id_wp": None, "accion": None}
        aviso = None
        if not es_imagen(b):
            nuevo["estado"] = "no_imagen"
        else:
            try:
                lect = leer(b)
            except Exception as e:
                print(f"[capturas] no se pudo leer {msg['id_mensaje']}: {e}")
                continue                                  # se reintenta en la próxima corrida
            nuevo["lectura"] = lect
            es_yape = str(lect.get("app") or "").lower() == "yape" or lect.get("a_nuestro_yape") is True
            y = None
            if lect.get("es_pago") and (es_yape or a_nosotros(lect)):
                with engine.connect() as c:
                    y = buscar_yape(c, lect, msg)
            cli = msg["nombre_corto"] or msg["telefono"]
            if not lect.get("es_pago"):
                nuevo["estado"] = "no_pago"
            elif not es_yape and not y and a_nosotros(lect) and not ver and dt.datetime.now() - msg["fecha"] < dt.timedelta(minutes=ESPERA_YAPE_MIN):
                nuevo["estado"] = "esperando"             # el correo de BCP puede tardar unos minutos
            elif not es_yape and not y:
                nuevo["estado"] = "otro_medio"
                aviso = (f"📸 Comprobante de {lect.get('app') or 'pago'} S/{_m(lect.get('monto'))} de {cli} "
                         f"({msg['fecha']:%d-%m %H:%M}), a {lect.get('destinatario') or '?'}. No es Yape: no puedo cotejarlo, revísalo.")
            else:
                if not y and lect.get("a_nuestro_yape") is False:
                    nuevo["estado"] = "otro_destino"
                    aviso = (f"📸 Comprobante de {lect.get('app') or 'pago'} S/{_m(lect.get('monto'))} de {cli} "
                             f"({msg['fecha']:%d-%m %H:%M}), pero va a *{lect.get('destinatario') or 'otra persona'}*, no a tu Yape. Revísalo.")
                elif not y:
                    edad = dt.datetime.now() - msg["fecha"]
                    if edad < dt.timedelta(minutes=ESPERA_YAPE_MIN) and not ver:
                        nuevo["estado"] = "esperando"
                    else:
                        nuevo["estado"] = "sin_yape"
                        aviso = (f"📸 ⚠️ *Captura de Yape S/{_m(lect.get('monto'))}* de {cli} ({msg['fecha']:%d-%m %H:%M}, "
                                 f"código {lect.get('codigo_seguridad') or '?'}, a {lect.get('destinatario') or '?'}) pero *ese Yape no llegó* "
                                 "al 986 203 398. Puede ser de otra cuenta, de otro día o una captura falsa: revísalo antes de despachar.")
                else:
                    with engine.connect() as c:
                        accion, d = decidir(c, y, msg)
                    nuevo.update(estado="hecho", id_wp=y["id_wp"], accion=accion)
                    try:
                        aviso = aplicar(None, accion, d, y, msg, ver=bool(ver))
                    except Exception as e:
                        nuevo["accion"] = f"error: {e}"
                        aviso = f"📸 Captura de Yape S/{_m(y['monto'])} de {cli} (Yape #{y['id_wp']}): no pude aplicarla ({e})."
        print(f"[capturas] {msg['id_mensaje']} {msg['fecha']:%d-%m %H:%M} → {nuevo['estado']} {nuevo['accion'] or ''}")
        if aviso:
            print(aviso)
        dest = GRUPO
        if nuevo["accion"] in ("ya_registrado", "ya_en_venta"):
            aviso = None                  # ya estaba registrado: cuadra, no se avisa
        elif nuevo["accion"] in ("convertir_preventa", "completa", "falta_venta") or (
                nuevo["accion"] == "adelanto" and aviso and "no lo descuento" not in aviso):
            dest = GRUPO_PEDIDOS
        if ver:
            continue
        with engine.begin() as c:
            c.execute(text("""INSERT INTO yape_capturas (id_mensaje, id_cliente, fecha, estado, lectura, id_wp, accion)
                VALUES (:i, :c, :f, :e, CAST(:l AS jsonb), :y, :a)
                ON CONFLICT (id_mensaje) DO UPDATE SET estado=EXCLUDED.estado, lectura=EXCLUDED.lectura, id_wp=EXCLUDED.id_wp,
                    accion=EXCLUDED.accion, procesado=NOW()"""),
                {"i": msg["id_mensaje"], "c": msg["id_cliente"], "f": msg["fecha"], "e": nuevo["estado"],
                 "l": json.dumps(nuevo["lectura"], ensure_ascii=False) if nuevo["lectura"] else None, "y": nuevo["id_wp"], "a": nuevo["accion"]})
        # pago conforme → se arma el pedido desde el chat y se le responde al cliente (pedido_auto.py)
        if nuevo["estado"] == "hecho" and nuevo["accion"] in ("convertir_preventa", "adelanto", "completa", "falta_venta", "ya_en_venta"):
            try:
                import pedido_auto
                extra = pedido_auto.procesar_pago(dict(msg), dict(y))
            except Exception as e:
                extra = f"🛒 No pude armar el pedido desde el chat: {e}"
            if extra:
                if dest == GRUPO_PEDIDOS or not aviso:
                    if aviso and "Creé la *venta" in extra:
                        aviso = aviso.replace("📝 *Falta elaborar la venta*: no tiene preventa ni venta con saldo.", "")
                    aviso = (aviso.strip() + "\n\n" if aviso else "") + extra
                    dest = GRUPO_PEDIDOS
                else:
                    grupos_wsp.enviar_a_grupo(GRUPO_PEDIDOS, extra, LINEA)
        if aviso and grupos_wsp.enviar_a_grupo(dest, aviso, LINEA) and nuevo["id_wp"]:
            with engine.begin() as c:     # el Yape ya quedó informado: yape_revision no lo vuelve a avisar
                c.execute(text("UPDATE yape_pagos SET avisado = COALESCE(avisado, NOW()) WHERE id_wp=:i"), {"i": nuevo["id_wp"]})


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--ver":
        procesar(int(sys.argv[2]))
    else:
        procesar()
