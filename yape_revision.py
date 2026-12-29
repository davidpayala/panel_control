"""
yape_revision.py — Cada Yape recibido se informa en el grupo «Revisión Yape» (pedido del usuario, 17-dic-2026).

Para cada pago nuevo (cron cada 5 min):
  1. Ya conciliado por E-service (yape_pagos.uso) o de E-service por el nombre → cobro / abono de E-service.
  2. Venta con ese monto (total o saldo pendiente) entre 10 días antes y 1 día después, con nombre parecido al de
     Yape («Angel Rey*» = nombre + 3 letras del apellido) → «venta». Un solo candidato por monto sin nombre → «posible».
  0. Antes que nada: preventa abierta del mismo monto (total o pago esperado) y nombre del cliente → se convierte sola
     en venta con este pago (preventas.py) y se avisa, con lo que haya que pedir al proveedor. Mismo monto sin nombre
     parecido → «posible» y se pregunta («conviértela»).
  3. Si no se puede asociar, Claude investiga (clientes, ventas, chats y pedidos web alrededor de la hora) y decide:
     «posible» (con la venta o el cliente), «ajeno» (no tiene relación con el negocio: se ignora) o «desconocido».
  Se espera 20 min desde que llega el Yape para que E-service (cada 15 min) concilie primero.
Nada cambia el saldo de las ventas solo: el usuario confirma en el grupo («descuéntalo») y el agente usa yape_cli.py cobrar.

Uso:
    python yape_revision.py            # cron
    python yape_revision.py --ver ID   # muestra lo que se avisaría para ese Yape, sin guardar ni enviar
"""
import datetime as dt
import json
import os
import re
import subprocess
import sys

RAIZ = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, RAIZ)
from sqlalchemy import text

from database import engine
import yape_cli as yc

GRUPO = "120363433064282398@g.us"       # «Revisión Yape»: SOLO lo que no cuadra (pedido del usuario, 17-dic)
GRUPO_PEDIDOS = "120363434927950608@g.us"   # «Pedidos»: ventas y pagos que se registraron solos
LINEA = "principal"
ESPERA_MIN = 20
CLAUDE = os.path.expanduser("~/.local/bin/claude")
DESDE_DEFECTO = "2026-12-17"
CONSULTAS = ["pagos", "pago", "clientes", "ventas", "preventas", "chats", "pedidos-web", "eservice"]

PROMPT = """Eres el asistente de KM Lentes (tienda de lentes de contacto y pelucas en Perú; vende por WhatsApp, web y redes).
Llegó este Yape al número del dueño (986 203 398), que también recibe pagos personales:
  Yape #{id} · {fecha} · de «{nombre}» · S/{monto}
Yape muestra el nombre enmascarado: nombre + primeras letras del apellido («Angel Rey*»).

Investiga de dónde viene SOLO con esta herramienta (sin pipes ni otros comandos):
{ayuda}

Revisa SIEMPRE, con estas ventanas exactas:
  • clientes con ese nombre;
  • ventas desde {v_desde} hasta {v_hasta} (con y sin --monto);
  • chats desde {c_desde} hasta {c_hasta} (3 h antes y 2 h después: la captura del Yape suele llegar minutos después);
  • preventas abiertas (proformas que esperan pago), pedidos web esperando pago y E-service.
Un pago con nombre que no es de ningún cliente, sin venta ni chat relacionado, probablemente es personal (ajeno).

Responde SOLO un JSON:
{{"revision": "venta" | "posible" | "ajeno" | "desconocido", "id_venta": número o null, "id_cliente": número o null,
 "explicacion": "1-2 frases claras en español para el dueño, con la evidencia"}}
- "venta": casi seguro (monto y nombre o chat que lo confirman). "posible": hay una pista pero falta confirmar.
- "ajeno": no encontraste NINGUNA relación con el negocio. "desconocido": hay algo, pero no alcanza."""


def ajuste_desde():
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave = 'yape_revision_desde'")).scalar()
    return v or DESDE_DEFECTO


def _monto(x):
    x = float(x or 0)
    return f"{x:.0f}" if abs(x - round(x)) < 0.005 else f"{x:.2f}"


def por_datos(c, p):
    """Asociación sin Claude. Devuelve dict o None."""
    if p["uso"]:
        if p["uso"].startswith("abono eservice"):
            return {"revision": "eservice", "explicacion": "Abono de E-service (coincide con la captura que mandaron al grupo)."}
        m = re.match(r"eservice (\d+) (\d{4}-\d{2}-\d{2})", p["uso"])
        if m:
            e = c.execute(text("SELECT cliente, id_venta, id_cliente FROM eservice_entregas WHERE telefono = :t AND dia = :d"),
                          {"t": m.group(1), "d": m.group(2)}).mappings().fetchone()
            if e:
                return {"revision": "venta", "id_venta": e["id_venta"], "id_cliente": e["id_cliente"],
                        "explicacion": f"Pago a la tienda de {e['cliente']} en su entrega E-service del {m.group(2)[8:]}-{m.group(2)[5:7]}."}
    import eservice
    if eservice.NOMBRES_ESERVICE.search(p["nombre"] or ""):
        return {"revision": "eservice", "explicacion": "Viene de E-service (abono del motorizado)."}
    cands = c.execute(text(f"""
        SELECT v.id_venta, v.id_cliente, v.fecha_venta, v.total_venta, {yc.PEND} AS pend, cl.nombre, cl.apellido, cl.nombre_corto
        FROM ventas v JOIN clientes cl USING (id_cliente)
        WHERE NOT v.anulado AND v.fecha_venta BETWEEN :d AND :h
          AND (ABS(v.total_venta - :m) < 0.01 OR ABS({yc.PEND} - :m) < 0.01)
          AND NOT EXISTS (SELECT 1 FROM yape_pagos y WHERE y.id_venta = v.id_venta AND y.id_wp <> :i)"""),
        {"d": p["recibido"] - dt.timedelta(days=10), "h": p["recibido"] + dt.timedelta(days=1), "m": p["monto"],
         "i": p["id_wp"]}).mappings().fetchall()
    con_nombre = [v for v in cands if yc.coincide_nombre(p["nombre"], v["nombre"], v["apellido"], v["nombre_corto"])]
    if len({v["id_cliente"] for v in con_nombre}) == 1:
        v = max(con_nombre, key=lambda x: x["fecha_venta"])
        return {"revision": "venta", "id_venta": v["id_venta"], "id_cliente": v["id_cliente"],
                "explicacion": f"Coinciden el monto y el nombre con la venta {v['id_venta']} de {v['nombre_corto'].strip()} "
                               f"del {v['fecha_venta']:%d-%m}."}
    cerca = [v for v in cands if abs((v["fecha_venta"] - p["recibido"]).total_seconds()) < 2 * 86400 and float(v["pend"]) > 0]
    if not con_nombre and len(cerca) == 1:
        v = cerca[0]
        return {"revision": "posible", "id_venta": v["id_venta"], "id_cliente": v["id_cliente"],
                "explicacion": f"El monto coincide con el saldo de la venta {v['id_venta']} de {v['nombre_corto'].strip()} "
                               f"({v['fecha_venta']:%d-%m}), pero el nombre de Yape no se parece: puede que haya pagado otra persona."}
    return None


def por_preventa(p, ver=False):
    """Yape ↔ preventa abierta. Devuelve (dict | None, posible | None): convertida (o lo que se haría con --ver) o un
    «posible» para usar solo si no aparece una venta."""
    if p["uso"]:
        return None, None
    import preventas
    with engine.connect() as c:
        seguras, solo_monto = preventas.por_yape(c, p)
    if len(seguras) == 1:
        pv = seguras[0]
        base = f"Coinciden el monto y el nombre con la preventa #{pv['id_preventa']} de {pv['nombre_corto'].strip()}"
        if ver:
            return {"revision": "venta", "id_cliente": pv["id_cliente"], "explicacion": base + " → (simulación) se convertiría en venta."}, None
        r = preventas.convertir_con_yape(pv["id_preventa"], p["id_wp"])
        exp = (f"{base}: la convertí en la venta {r['id_venta']} con este pago."
               + (f" Saldo al recibir S/{_monto(r['pendiente'])}." if r["pendiente"] > 0 else " Pagada completa."))
        return {"revision": "venta", "id_venta": r["id_venta"], "id_cliente": pv["id_cliente"], "explicacion": exp,
                "cobrado": True, "faltantes": r["faltantes"]}, None
    lista = seguras or solo_monto
    if not lista:
        return None, None
    txt = ", ".join(f"#{x['id_preventa']} de {x['nombre_corto'].strip()} ({x['creada']:%d-%m})" for x in lista[:4])
    motivo = "varias preventas con ese monto y nombre" if seguras else "preventa con ese monto, pero el nombre de Yape no se parece"
    d = {"revision": "posible", "id_cliente": lista[0]["id_cliente"] if len(lista) == 1 else None,
         "explicacion": f"{motivo}: {txt}.", "preventa": True}
    return (d, None) if seguras else (None, d)


def yapes_antes_de_preventas():
    """Caso «primero yapean y después armo la preventa»: cada preventa nueva se compara una vez con los Yapes que
    llegaron hasta 6 h antes y no quedaron cobrados en una venta. Devuelve [(yape, decisión)]."""
    import preventas
    preventas.asegurar_tablas()
    res = []
    with engine.connect() as c:
        nuevas = c.execute(text("""SELECT * FROM preventas WHERE estado = 'abierta' AND yapes_previos_revisados IS NULL
                                   ORDER BY creada""")).mappings().fetchall()
    for pv in nuevas:
        with engine.connect() as c:
            yapes = c.execute(text("""SELECT * FROM yape_pagos WHERE es_pago AND cobrado IS NULL AND uso IS NULL
                AND COALESCE(revision, '') NOT IN ('venta', 'eservice', 'ajeno') AND avisado IS NOT NULL
                AND recibido BETWEEN :d AND :h AND (ABS(monto - :t) < 0.01 OR ABS(monto - :pe) < 0.01) ORDER BY recibido DESC"""),
                {"d": pv["creada"] - dt.timedelta(hours=preventas.HORAS_YAPE_ANTES), "h": pv["creada"],
                 "t": pv["total"], "pe": pv["pago_esperado"] if pv["pago_esperado"] is not None else pv["total"]}).mappings().fetchall()
        for y in yapes:
            if yc.es_ignorado(y["nombre"]):
                continue
            try:
                d, posible = por_preventa(y)
            except Exception as e:
                print(f"[yape] preventa #{pv['id_preventa']} con Yape #{y['id_wp']}: {e}")
                continue
            d = d or posible
            if d:
                d["explicacion"] = "(el Yape llegó antes que la preventa) " + d["explicacion"]
                res.append((y, d))
                break
        with engine.begin() as c:
            c.execute(text("UPDATE preventas SET yapes_previos_revisados = NOW() WHERE id_preventa = :i"), {"i": pv["id_preventa"]})
    return res


def por_claude(p):
    permitidos = [f"Bash(./yape_cli.py {c}:*)" for c in CONSULTAS]
    ayuda = subprocess.run(["./yape_cli.py", "--help"], capture_output=True, text=True, cwd=RAIZ).stdout
    doc = (yc.__doc__ or "").split("Acciones:")[0]
    t = p["recibido"]
    f = lambda x: x.strftime("%Y-%m-%dT%H:%M")
    prompt = PROMPT.format(id=p["id_wp"], fecha=f"{t:%d-%m-%Y %H:%M}", nombre=p["nombre"], monto=_monto(p["monto"]),
                           ayuda=doc + "\n" + ayuda, v_desde=f(t - dt.timedelta(days=10)), v_hasta=f(t + dt.timedelta(days=1)),
                           c_desde=f(t - dt.timedelta(hours=3)), c_hasta=f(t + dt.timedelta(hours=2)))
    r = subprocess.run([CLAUDE, "-p", prompt, "--model", "sonnet", "--output-format", "json", "--tools", "Bash",
                        "--allowedTools", *permitidos, "--permission-mode", "dontAsk", "--strict-mcp-config",
                        "--setting-sources", ""],
                       capture_output=True, text=True, timeout=600, cwd=RAIZ)
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(str(salida.get("result"))[:300])
    m = re.search(r"\{.*\}", salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError(f"respuesta sin JSON: {salida.get('result', '')[:200]}")
    d = json.loads(m.group(0))
    if d.get("revision") not in ("venta", "posible", "ajeno", "desconocido"):
        d["revision"] = "desconocido"
    return d


def mensaje(c, p, d):
    cab = f"💜 *Yape S/{_monto(p['monto'])}* de {p['nombre'] or '?'} · {p['recibido']:%d-%m %H:%M} (#{p['id_wp']})"
    venta = None
    if d.get("id_venta"):
        venta = c.execute(text(f"SELECT v.id_venta, {yc.PEND} AS pend, cl.nombre_corto FROM ventas v JOIN clientes cl USING (id_cliente) "
                               "WHERE v.id_venta = :v"), {"v": d["id_venta"]}).mappings().fetchone()
    rev = d["revision"]
    if rev == "eservice":
        cuerpo = f"🛵 {d['explicacion']}"
    elif rev == "venta":
        cuerpo = f"✅ {d['explicacion']}"
        if d.get("faltantes"):
            import preventas
            cuerpo += "\n" + preventas.texto_aviso_faltantes(d["faltantes"])
        if venta and float(venta["pend"]) > 0 and not d.get("cobrado"):
            cuerpo += (f"\nLa venta {venta['id_venta']} aún figura con saldo pendiente S/{_monto(venta['pend'])}. "
                       "¿Lo descuento? Respóndeme «descuéntalo».")
    elif rev == "posible" and d.get("preventa"):
        cuerpo = f"🔎 Posible: {d['explicacion']}\n¿La convierto en venta con este pago? Respóndeme «conviértela» (y cuál, si hay varias)."
    elif rev == "posible":
        cuerpo = f"🔎 Posible: {d['explicacion']}\n¿Es correcto? Respóndeme «sí» o dime de qué venta es."
    elif rev == "ajeno":
        cuerpo = f"🚫 No parece del negocio: {d['explicacion']}\nLo ignoro. Si sí es de una venta, dime cuál."
    else:
        cuerpo = f"❓ No pude saber de dónde viene: {d['explicacion']}\n¿De qué es? Dime la venta o «ignóralo»."
    return f"{cab}\n{cuerpo}"


def destino(c, d):
    """A qué grupo va el aviso: «pedidos» (se hizo solo: venta automática), «revision» (algo no cuadra) o None (cuadra)."""
    rev = d["revision"]
    if rev in ("ajeno", "eservice"):
        return None
    if rev == "venta":
        if d.get("cobrado"):
            return "pedidos"
        if d.get("id_venta"):
            pend = c.execute(text(f"SELECT {yc.PEND} FROM ventas v WHERE v.id_venta = :v"), {"v": d["id_venta"]}).scalar()
            if float(pend or 0) > 0:
                return "revision"        # la venta sigue con saldo: ¿lo descuento?
        return None
    return "revision"                    # posible / desconocido


def enviar(dest, msg):
    import grupos_wsp
    if dest is None:
        return True
    return grupos_wsp.enviar_a_grupo(GRUPO_PEDIDOS if dest == "pedidos" else GRUPO, msg, LINEA)


def avisar_dudas():
    """Lo que no se contó como pago porque no es seguro: posible repetido, correo que no se entiende o que no es auténtico."""
    import grupos_wsp
    with engine.connect() as c:
        dudas = c.execute(text("""SELECT y.*, o.recibido AS o_rec, o.nombre AS o_nom, o.fuentes AS o_fue FROM yape_pagos y
            JOIN yape_pagos o ON o.id_wp = y.duda_de WHERE y.avisado IS NULL AND NOT y.es_pago""")).mappings().fetchall()
        correos = c.execute(text("""SELECT * FROM yape_correos WHERE avisado IS NULL
            AND resultado IN ('sin_leer', 'no_autentico')""")).mappings().fetchall()
    for p in dudas:
        msg = (f"⚠️ *Yape S/{_monto(p['monto'])}* de {p['nombre'] or '?'} · {p['recibido']:%d-%m %H:%M} (#{p['id_wp']}, por {p['fuentes']})\n"
               f"Puede ser el mismo que #{p['duda_de']} de {p['o_nom'] or '?'} ({p['o_rec']:%d-%m %H:%M}, por {p['o_fue']}): mismo monto y "
               "nombre, a otra hora. *No lo conté* para no duplicarlo.\n¿Es otro pago? Respóndeme «es otro pago» o «es el mismo».")
        if grupos_wsp.enviar_a_grupo(GRUPO, msg, LINEA):
            with engine.begin() as c:
                c.execute(text("UPDATE yape_pagos SET avisado = NOW() WHERE id_wp = :i"), {"i": p["id_wp"]})
    for m in correos:
        msg = (f"📧 ⚠️ Llegó un correo de {'BCP' if m['fuente'] == 'bcp' else 'Yape'} ({m['fecha']:%d-%m %H:%M}, «{m['asunto']}») que "
               + ("dice que recibiste un yapeo, pero *no pasa la verificación de Gmail*: puede ser falso. No lo conté."
                  if m["resultado"] == "no_autentico" else
                  "parece un yapeo recibido, pero no pude leerlo. No lo conté: revísalo en tu Gmail."))
        if grupos_wsp.enviar_a_grupo(GRUPO, msg, LINEA):
            with engine.begin() as c:
                c.execute(text("UPDATE yape_correos SET avisado = NOW() WHERE msgid = :i"), {"i": m["msgid"]})


def procesar(ver=None):
    yc.asegurar()
    import yape_pagos
    if not ver:
        try:
            yape_pagos.traer()
            yape_pagos.conciliar()
        except Exception as e:
            print(f"[yape] no se pudo traer/conciliar: {e}")
        try:
            avisar_dudas()
        except Exception as e:
            print(f"[yape] avisos de posibles repetidos falló: {e}")
    with engine.connect() as c:
        if ver:
            filas = c.execute(text("SELECT * FROM yape_pagos WHERE id_wp = :i"), {"i": ver}).mappings().fetchall()
        else:
            filas = c.execute(text("""SELECT * FROM yape_pagos WHERE es_pago AND avisado IS NULL AND revision IS NULL
                                      AND recibido >= CAST(:d AS timestamp)
                                      AND (uso IS NOT NULL OR recibido < NOW() - make_interval(mins => :e))
                                      ORDER BY recibido"""), {"d": ajuste_desde(), "e": ESPERA_MIN}).mappings().fetchall()
    import grupos_wsp
    if not ver:
        try:                     # capturas de Yape que mandan los clientes (antes que los avisos de cada Yape)
            import yape_capturas
            yape_capturas.procesar()
        except Exception as e:
            print(f"[yape] capturas falló: {e}")
        try:                     # respuestas de clientes al «pago conforme» (confirmar dirección / datos de envío)
            import pedido_auto
            pedido_auto.seguir()
        except Exception as e:
            print(f"[yape] seguimiento de pedidos falló: {e}")
        try:                     # preventas que en una semana no se convirtieron en venta → archivadas
            import preventas
            arch = preventas.archivar_viejas()
            if arch:
                print(f"[yape] preventas archivadas (7 días sin convertirse): {arch}")
        except Exception as e:
            print(f"[yape] archivar preventas falló: {e}")
        try:
            for y, d in yapes_antes_de_preventas():
                if d["revision"] == "posible":
                    yc.marcar(y["id_wp"], "posible", d["explicacion"], None, d.get("id_cliente"))
                with engine.connect() as c:
                    msg = mensaje(c, y, d)
                    dest = destino(c, d)
                print(f"[{dest}] {msg}")
                enviar(dest, msg)
        except Exception as e:
            print(f"[yape] revisión de preventas nuevas falló: {e}")
    for p in filas:
        nota_ign = yc.es_ignorado(p["nombre"])
        if nota_ign and not ver:     # lista «siempre ignorar» (pedido del usuario): se registra sin avisar
            yc.marcar(p["id_wp"], "ajeno", f"siempre se ignora ({nota_ign})")
            with engine.begin() as c:
                c.execute(text("UPDATE yape_pagos SET avisado = NOW() WHERE id_wp = :i"), {"i": p["id_wp"]})
            print(f"[yape] #{p['id_wp']} {p['nombre']} S/{p['monto']}: ignorado (lista)")
            continue
        try:
            d, posible_prev = por_preventa(p, ver=bool(ver))
        except Exception as e:
            print(f"[yape] preventa falló con #{p['id_wp']}: {e}")
            d, posible_prev = None, None
        if not d:
            with engine.connect() as c:
                d = por_datos(c, p)
            if posible_prev and (not d or d["revision"] != "venta"):
                d = posible_prev
        if not d:
            try:
                d = por_claude(p)
            except Exception as e:
                print(f"[yape] Claude falló con #{p['id_wp']}: {e}")
                d = {"revision": "desconocido", "explicacion": "no pude investigarlo ahora (falló la revisión automática)."}
        with engine.connect() as c:
            msg = mensaje(c, p, d)
            dest = destino(c, d)
        print(f"[{dest or 'sin aviso'}] {msg}")
        if ver:
            continue
        yc.marcar(p["id_wp"], d["revision"], d.get("explicacion"), d.get("id_venta"), d.get("id_cliente"))
        if enviar(dest, msg):
            with engine.begin() as c:
                c.execute(text("UPDATE yape_pagos SET avisado = NOW() WHERE id_wp = :i"), {"i": p["id_wp"]})


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--ver":
        procesar(int(sys.argv[2]))
    else:
        procesar()
