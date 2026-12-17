"""
yape_revision.py — Cada Yape recibido se informa en el grupo «Revisión Yape» (pedido del usuario, 17-dic-2026).

Para cada pago nuevo (cron cada 5 min):
  1. Ya conciliado por E-service (yape_pagos.uso) o de E-service por el nombre → cobro / abono de E-service.
  2. Venta con ese monto (total o saldo pendiente) entre 10 días antes y 1 día después, con nombre parecido al de
     Yape («Angel Rey*» = nombre + 3 letras del apellido) → «venta». Un solo candidato por monto sin nombre → «posible».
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

GRUPO = "120363433064282398@g.us"       # «Revisión Yape»
LINEA = "principal"
ESPERA_MIN = 20
CLAUDE = os.path.expanduser("~/.local/bin/claude")
DESDE_DEFECTO = "2026-12-17"
CONSULTAS = ["pagos", "pago", "clientes", "ventas", "chats", "pedidos-web", "eservice"]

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
  • pedidos web esperando pago y E-service.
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
                        "--setting-sources", "", "--no-session-persistence"],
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
        if venta and float(venta["pend"]) > 0:
            cuerpo += (f"\nLa venta {venta['id_venta']} aún figura con saldo pendiente S/{_monto(venta['pend'])}. "
                       "¿Lo descuento? Respóndeme «descuéntalo».")
    elif rev == "posible":
        cuerpo = f"🔎 Posible: {d['explicacion']}\n¿Es correcto? Respóndeme «sí» o dime de qué venta es."
    elif rev == "ajeno":
        cuerpo = f"🚫 No parece del negocio: {d['explicacion']}\nLo ignoro. Si sí es de una venta, dime cuál."
    else:
        cuerpo = f"❓ No pude saber de dónde viene: {d['explicacion']}\n¿De qué es? Dime la venta o «ignóralo»."
    return f"{cab}\n{cuerpo}"


def procesar(ver=None):
    yc.asegurar()
    import yape_pagos
    if not ver:
        try:
            yape_pagos.traer()
            yape_pagos.conciliar()
        except Exception as e:
            print(f"[yape] no se pudo traer/conciliar: {e}")
    with engine.connect() as c:
        if ver:
            filas = c.execute(text("SELECT * FROM yape_pagos WHERE id_wp = :i"), {"i": ver}).mappings().fetchall()
        else:
            filas = c.execute(text("""SELECT * FROM yape_pagos WHERE es_pago AND avisado IS NULL AND revision IS NULL
                                      AND recibido >= CAST(:d AS timestamp)
                                      AND (uso IS NOT NULL OR recibido < NOW() - make_interval(mins => :e))
                                      ORDER BY recibido"""), {"d": ajuste_desde(), "e": ESPERA_MIN}).mappings().fetchall()
    import grupos_wsp
    for p in filas:
        nota_ign = yc.es_ignorado(p["nombre"])
        if nota_ign and not ver:     # lista «siempre ignorar» (pedido del usuario): se registra sin avisar
            yc.marcar(p["id_wp"], "ajeno", f"siempre se ignora ({nota_ign})")
            with engine.begin() as c:
                c.execute(text("UPDATE yape_pagos SET avisado = NOW() WHERE id_wp = :i"), {"i": p["id_wp"]})
            print(f"[yape] #{p['id_wp']} {p['nombre']} S/{p['monto']}: ignorado (lista)")
            continue
        with engine.connect() as c:
            d = por_datos(c, p)
        if not d:
            try:
                d = por_claude(p)
            except Exception as e:
                print(f"[yape] Claude falló con #{p['id_wp']}: {e}")
                d = {"revision": "desconocido", "explicacion": "no pude investigarlo ahora (falló la revisión automática)."}
        with engine.connect() as c:
            msg = mensaje(c, p, d)
        print(msg)
        if ver:
            continue
        yc.marcar(p["id_wp"], d["revision"], d.get("explicacion"), d.get("id_venta"), d.get("id_cliente"))
        if grupos_wsp.enviar_a_grupo(GRUPO, msg, LINEA):
            with engine.begin() as c:
                c.execute(text("UPDATE yape_pagos SET avisado = NOW() WHERE id_wp = :i"), {"i": p["id_wp"]})


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--ver":
        procesar(int(sys.argv[2]))
    else:
        procesar()
