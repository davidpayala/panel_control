#!/home/panel-control/panel-control/.venv/bin/python
"""
seguimiento_interes.py — Clientes en la etapa «Interesado en venta» sin conversación en 2 días (pedido del usuario,
21-dic-2026): Claude revisa el historial y redacta una respuesta para concretar la venta.

- Candidatos: etapa «Interesado en venta», activos, cuyo último mensaje de conversación (del cliente o de la tienda; NO
  cuentan las campañas G1–G4, Z1–Z3 ni el recap) tiene más de HORAS horas. Un seguimiento por «episodio»: si después del
  seguimiento nadie vuelve a escribir, no se insiste; si la conversación se reanuda y vuelve a parar, puede haber otro.
- Claude (Sonnet, solo consultas con pedido_cli.py y ver las fotos del chat) lee el chat, el perfil y las compras,
  revisa stock/precio/promoción y decide: escribirle (con el mensaje) o no (ya compró, dijo que escribe él, mayorista que
  pidió no escribirle, etc.). Los pedidos por mayor también se siguen (retomando su cotización).
- Modo (ajustes 'seguimiento_interes_modo'):
    'prueba' (por defecto) → «💬 Seguimiento #N» al grupo «Pedidos» con el resumen y el mensaje; el usuario responde
                             «conforme» → el agente del grupo usa `pedidos_cli.py seguimiento-enviar N`.
    'activo'               → se envía solo.
  Antes de enviar se comprueba que nadie haya escrito desde que se armó (si no, queda «obsoleto»).
  Al enviarse, el cliente pasa a la etapa «Sin empezar».
- Mensajes propios: origen_bot 'SEGUIM', desde la misma línea (KM/LENTES) de la última conversación.

Uso:
    python seguimiento_interes.py               # revisa y propone/envía (cron)
    python seguimiento_interes.py --ver         # lista candidatos sin llamar a Claude
    python seguimiento_interes.py --id 18633    # arma el mensaje para ese cliente y lo muestra, sin guardar ni enviar
"""
import argparse
import datetime as dt
import json
import os
import re
import subprocess
import sys
import tempfile

RAIZ = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, RAIZ)
from dotenv import load_dotenv  # noqa: E402
load_dotenv(os.path.join(RAIZ, ".env"))

from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402

CLAUDE = os.path.expanduser("~/.local/bin/claude")
ORIGEN = "SEGUIM"      # mensajes.origen_bot admite 10 caracteres
HORAS = 48
MAX_POR_CORRIDA = 15
GRUPO_PEDIDOS = "120363434927950608@g.us"
LINEA_GRUPO = "principal"
CONSULTAS = ["chat", "cliente", "buscar", "promo", "precio", "agencias", "respuestas"]
# Mensajes que NO son conversación (campañas masivas y recap)
NO_CONVERSACION = r"^(G[0-9]+|Z[0-9]+|RECAP)$"

PROMPT = """Eres el equipo de ventas de K&M (KM Lentes, kmlentes.pe), tienda peruana que vende por WhatsApp lentes de
contacto cosméticos (y pelucas/cosplay en la línea KM). Hoy es {hoy}.

El cliente «{nombre}» (id_cliente={id_cliente}) está en la etapa «Interesado en venta»: mostró interés en comprar, pero la
conversación está parada desde hace {horas} horas (último mensaje: {ultimo}, de {quien}). Tu tarea: revisar el historial y
escribirle UN mensaje de WhatsApp que retome la conversación y ayude a concretar la venta.

Datos del cliente (pedido_cli.py cliente):
{ficha}

Perfil del cliente:
{perfil}

Conversación de los últimos {dias} días (pedido_cli.py chat; «TIENDA(bot)» = mensajes automáticos):
{chat}

Herramientas (solo consultas): ./pedido_cli.py buscar TEXTO | promo | respuestas | precio SKU:CANT ... | agencias TEXTO |
chat {id_cliente} --dias N --img {img} (guarda las fotos en {img}; míralas con Read si hace falta saber qué modelo pidió).
{ayuda}

Cómo hacerlo:
1. Entiende qué quería (modelo, color, medida/graduación, cantidad, envío) y en qué quedó: ¿quedó una pregunta suya sin
   responder?, ¿le pasamos precio y no contestó?, ¿faltaba un dato (medida, dirección, forma de pago)?
2. Verifica con las herramientas lo que vayas a afirmar: stock y precio del modelo (buscar), promoción vigente (promo) y el
   total si son varios pares (precio). Condiciones de envío y pago: las de «respuestas»
   (textos aprobados de la tienda; úsalos como fuente, sin copiarlos enteros). No inventes precios, stock, plazos ni promociones. Si un modelo no tiene stock,
   ofrece una alternativa parecida que sí tenga.
3. Escribe el mensaje:
   - En español peruano, cálido y breve (3 a 6 líneas), con el trato que usa el cliente (tú/usted), 1 o 2 emojis máximo.
   - Retoma lo concreto (el modelo/color que le interesó) y resuelve lo que quedó pendiente; si ya tenía todo, facilita el
     cierre: total con la promoción, y pregunta por el siguiente paso (dirección o distrito, agencia, forma de pago).
   - Termina con UNA pregunta fácil de responder. Sin presionar, sin «último aviso», sin sonar a mensaje masivo.
   - No menciones que pasaron dos días ni que eres un bot o IA. No repitas textual un mensaje que ya se le mandó.
   - Pedidos POR MAYOR (cotización/preventa con precio por mayor): también se les escribe. Retoma la cotización que se le
     envió (cantidad de pares y total acordado, tal como figuran en el chat o la preventa; no recalcules con la promoción
     de la web) y facilita el cierre: el pedido se confirma con el pago adelantado por Yape y su DNI para el envío.
     Pregunta si tiene alguna duda o si desea ajustar algo de la lista.
4. NO le escribas (responder=false) si: ya compró o pagó lo que quería; dijo que él/ella escribe después o pidió no
   escribirle; la última palabra fue un «no, gracias»; el chat es de un proveedor o no es una venta; o no hay
   información suficiente para un mensaje útil.

Responde SOLO con JSON válido, sin texto extra:
{{"responder": true, "interes": "qué quería, en una línea", "pendiente": "en qué quedó / qué faltaba, en una línea",
  "mensaje": "texto para el cliente", "motivo": ""}}
o bien {{"responder": false, "interes": "...", "pendiente": "...", "mensaje": "", "motivo": "por qué no escribirle"}}
"""


# ------------------------------------------------------------------ tablas y ajustes
def asegurar():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS seguimiento_interes (
            id SERIAL PRIMARY KEY, id_cliente INTEGER NOT NULL,
            ultimo_msg INTEGER,           -- último mensaje de conversación cuando se armó (episodio)
            telefono TEXT, linea TEXT,
            estado TEXT,                  -- por_aprobar / enviado / descartado / no_responder / obsoleto / error
            interes TEXT, pendiente TEXT, mensaje TEXT, motivo TEXT, costo NUMERIC,
            creado TIMESTAMP DEFAULT NOW(), enviado_en TIMESTAMP, actualizado TIMESTAMP,
            UNIQUE (id_cliente, ultimo_msg))"""))


def modo():
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave='seguimiento_interes_modo'")).scalar()
    return v if v in ("activo", "prueba") else "prueba"


def log(msg):
    print(f"[{dt.datetime.now():%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


# ------------------------------------------------------------------ candidatos
SQL_ULTIMO = f"""
    SELECT m.id_mensaje, m.fecha, m.tipo, m.session_name, m.telefono, m.origen_bot
    FROM mensajes m
    WHERE m.telefono = ANY(:t) AND m.tipo IN ('ENTRANTE', 'SALIENTE', 'SALIENTE_BOT')
      AND COALESCE(m.origen_bot, '') !~ '{NO_CONVERSACION}'
    ORDER BY m.fecha DESC NULLS LAST, m.id_mensaje DESC LIMIT 1"""


def ids_chat(c, id_cliente):
    return [r[0] for r in c.execute(text("""
        SELECT telefono FROM telefonoscliente WHERE id_cliente = :id AND activo AND COALESCE(telefono, '') <> ''
        UNION SELECT lid FROM telefonoscliente WHERE id_cliente = :id AND activo AND COALESCE(lid, '') <> ''"""),
        {"id": id_cliente})]


def ultimo_mensaje(c, id_cliente):
    t = ids_chat(c, id_cliente)
    return c.execute(text(SQL_ULTIMO), {"t": t}).mappings().fetchone() if t else None


def candidatos(c, ids=None):
    filtro = "AND cl.id_cliente = ANY(:ids)" if ids else ""
    clientes = c.execute(text(f"""
        SELECT cl.id_cliente, cl.nombre_corto, cl.perfil_ia, cl.detalle_personalidad, cl.telefono
        FROM clientes cl JOIN etapascliente e ON e.id_etapa = cl.id_etapa
        WHERE e.subgrupo ILIKE 'interesado en venta' AND cl.activo {filtro}
        ORDER BY cl.id_cliente"""), {"ids": ids or []}).mappings().fetchall()
    limite = dt.datetime.now() - dt.timedelta(hours=HORAS)
    salida = []
    for cl in clientes:
        u = ultimo_mensaje(c, cl["id_cliente"])
        if not u or not u["fecha"]:
            continue
        if not ids:
            if u["fecha"] > limite:
                continue
            if u["origen_bot"] == ORIGEN:            # el último fue nuestro seguimiento: no se insiste
                continue
            ya = c.execute(text("SELECT 1 FROM seguimiento_interes WHERE id_cliente=:c AND ultimo_msg=:m"),
                           {"c": cl["id_cliente"], "m": u["id_mensaje"]}).first()
            if ya:
                continue
        salida.append({**cl, "ultimo": u})
    return salida


# ------------------------------------------------------------------ Claude
def _cli(*args):
    r = subprocess.run(["./pedido_cli.py", *map(str, args)], capture_output=True, text=True, cwd=RAIZ, timeout=120)
    return (r.stdout or r.stderr or "").strip()


def armar(cand):
    idc = cand["id_cliente"]
    u = cand["ultimo"]
    horas = int((dt.datetime.now() - u["fecha"]).total_seconds() // 3600)
    dias = 21
    chat = _cli("chat", idc, "--dias", dias)
    if len(chat) > 20000:
        chat = "[...]\n" + chat[-20000:]
    perfil = "\n".join(x for x in [
        f"Nota del equipo: {cand['detalle_personalidad']}" if cand["detalle_personalidad"] else "",
        f"Perfil hecho por Claude:\n{cand['perfil_ia']}" if cand["perfil_ia"] else ""] if x) or "(sin perfil)"
    ayuda = __import__("pedido_cli").__doc__ or ""
    with tempfile.TemporaryDirectory(prefix="seguim_") as img:
        prompt = PROMPT.format(
            hoy=f"{dt.datetime.now():%A %d-%m-%Y %H:%M}", nombre=(cand["nombre_corto"] or "").strip(), id_cliente=idc,
            horas=horas, ultimo=f"{u['fecha']:%d-%m %H:%M}", quien="el cliente" if u["tipo"] == "ENTRANTE" else "la tienda",
            ficha=_cli("cliente", idc), perfil=perfil, dias=dias, chat=chat, img=img, ayuda=ayuda)
        permitidos = [f"Bash(./pedido_cli.py {x}:*)" for x in CONSULTAS] + [f"Read({img}/**)"]
        r = subprocess.run([CLAUDE, "-p", prompt, "--model", "sonnet", "--output-format", "json", "--tools", "Bash,Read",
                            "--add-dir", img, "--allowedTools", *permitidos, "--permission-mode", "dontAsk",
                            "--strict-mcp-config", "--setting-sources", ""],
                           capture_output=True, text=True, timeout=900, cwd=RAIZ)
    if r.returncode != 0 and not r.stdout:
        raise RuntimeError(f"claude terminó con código {r.returncode}: {(r.stderr or '')[-300:]}")
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(str(salida.get("result"))[:300])
    m = re.search(r"\{.*\}", salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError(f"respuesta sin JSON: {salida.get('result', '')[:200]}")
    d = json.loads(m.group(0))
    d["costo"] = salida.get("total_cost_usd", 0) or 0
    d["responder"] = bool(d.get("responder")) and bool((d.get("mensaje") or "").strip())
    return d


# ------------------------------------------------------------------ envío
def avisar_grupo(texto):
    import grupos_wsp
    return grupos_wsp.enviar_a_grupo(GRUPO_PEDIDOS, texto, LINEA_GRUPO)


def enviar(id_seg, por="automático"):
    """Envía el seguimiento #id_seg al cliente si nadie escribió desde que se armó. Devuelve el texto del resultado."""
    import pedido_auto
    with engine.connect() as c:
        s = c.execute(text("SELECT * FROM seguimiento_interes WHERE id=:i"), {"i": int(id_seg)}).mappings().fetchone()
        if not s:
            raise ValueError(f"No existe el seguimiento #{id_seg}.")
        if s["estado"] != "por_aprobar":
            raise ValueError(f"El seguimiento #{id_seg} ya está «{s['estado']}».")
        u = ultimo_mensaje(c, s["id_cliente"])
    if u and u["id_mensaje"] != s["ultimo_msg"]:
        with engine.begin() as c:
            c.execute(text("UPDATE seguimiento_interes SET estado='obsoleto', actualizado=NOW() WHERE id=:i"), {"i": s["id"]})
        return (f"⏭️ No lo envié: hubo conversación con el cliente después de armarlo "
                f"({u['fecha']:%d-%m %H:%M}, {'cliente' if u['tipo'] == 'ENTRANTE' else 'tienda'}).")
    pedido_auto.ORIGEN = ORIGEN          # enviar_cliente registra el mensaje con este origen
    try:
        ok = pedido_auto.enviar_cliente(s["id_cliente"], s["telefono"], s["linea"], s["mensaje"])
    finally:
        pedido_auto.ORIGEN = "PEDIDO"
    with engine.begin() as c:
        c.execute(text("UPDATE seguimiento_interes SET estado=:e, enviado_en=:t, actualizado=NOW() WHERE id=:i"),
                  {"e": "enviado" if ok else "error", "t": dt.datetime.now() if ok else None, "i": s["id"]})
        if ok:      # enviado el seguimiento, el cliente pasa a «Sin empezar» (pedido del usuario, 21-dic)
            etapa = c.execute(text("SELECT id_etapa FROM etapascliente WHERE subgrupo ILIKE 'sin empezar' LIMIT 1")).scalar()
            c.execute(text("UPDATE clientes SET estado = 'Sin empezar', id_etapa = :e WHERE id_cliente = :c"),
                      {"e": etapa, "c": s["id_cliente"]})
    return (f"💬 Seguimiento #{s['id']} enviado ({por}); el cliente pasó a «Sin empezar»." if ok
            else f"⚠️ No pude enviar el seguimiento #{s['id']} por WhatsApp.")


def descartar(id_seg):
    with engine.begin() as c:
        return c.execute(text("UPDATE seguimiento_interes SET estado='descartado', actualizado=NOW() "
                              "WHERE id=:i AND estado='por_aprobar'"), {"i": int(id_seg)}).rowcount


def por_aprobar():
    with engine.connect() as c:
        return c.execute(text("""SELECT s.*, cl.nombre_corto FROM seguimiento_interes s JOIN clientes cl USING (id_cliente)
                                 WHERE s.estado='por_aprobar' ORDER BY s.id""")).mappings().fetchall()


# ------------------------------------------------------------------ flujo
def procesar(cand, m_actual):
    idc, u = cand["id_cliente"], cand["ultimo"]
    nombre = (cand["nombre_corto"] or "").strip() or f"cliente {idc}"
    d = armar(cand)
    linea = u["session_name"] or "default"
    telefono = u["telefono"]
    estado = ("por_aprobar" if d["responder"] else "no_responder")
    with engine.begin() as c:
        id_seg = c.execute(text("""
            INSERT INTO seguimiento_interes (id_cliente, ultimo_msg, telefono, linea, estado, interes, pendiente, mensaje,
                                             motivo, costo, actualizado)
            VALUES (:c, :m, :t, :l, :e, :i, :p, :msg, :mo, :co, NOW())
            ON CONFLICT (id_cliente, ultimo_msg) DO NOTHING RETURNING id"""),
            {"c": idc, "m": u["id_mensaje"], "t": telefono, "l": linea, "e": estado, "i": d.get("interes"),
             "p": d.get("pendiente"), "msg": d.get("mensaje") or "", "mo": d.get("motivo"), "co": d["costo"]}).scalar()
    if not id_seg:
        return
    cab = (f"👤 *{nombre}* ({'KM' if linea == 'principal' else 'LENTES'}) · último mensaje {u['fecha']:%d-%m %H:%M}\n"
           f"🎯 {d.get('interes') or '-'}\n⏸️ {d.get('pendiente') or '-'}")
    if not d["responder"]:
        log(f"#{id_seg} {nombre}: no se le escribe — {d.get('motivo')}")
        avisar_grupo(f"💬 *Seguimiento #{id_seg}* — no le escribo\n{cab}\nMotivo: {d.get('motivo') or '-'}")
        return
    if m_actual == "activo":
        res = enviar(id_seg)
        log(f"#{id_seg} {nombre}: {res}")
        avisar_grupo(f"💬 *Seguimiento #{id_seg}*\n{cab}\n\n*Mensaje enviado:*\n{d['mensaje']}\n\n{res}")
    else:
        log(f"#{id_seg} {nombre}: por aprobar en «Pedidos»")
        avisar_grupo(f"💬 *Seguimiento #{id_seg}* — Interesado en venta sin conversación\n{cab}\n\n"
                     f"*Mensaje para el cliente:*\n{d['mensaje']}\n\n"
                     f"Responde «conforme» para enviarlo o «descarta» si lo atiendes tú.")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ver", action="store_true", help="solo lista candidatos")
    ap.add_argument("--id", type=int, action="append", help="arma el mensaje para ese cliente sin guardar ni enviar")
    a = ap.parse_args()
    asegurar()
    with engine.connect() as c:
        cands = candidatos(c, a.id)
    if a.ver or not cands:
        log(f"{len(cands)} candidato(s)")
        for x in cands:
            u = x["ultimo"]
            print(f"  {x['id_cliente']} {(x['nombre_corto'] or '').strip()} · último {u['fecha']:%d-%m %H:%M} "
                  f"{u['tipo']} {u['origen_bot'] or ''} ({u['session_name']})")
        return
    if a.id:
        for x in cands:
            d = armar(x)
            print(json.dumps(d, ensure_ascii=False, indent=2))
        return
    m_actual = modo()
    log(f"{len(cands)} candidato(s) · modo {m_actual}")
    for x in cands[:MAX_POR_CORRIDA]:
        try:
            procesar(x, m_actual)
        except Exception as e:
            log(f"❌ cliente {x['id_cliente']}: {e}")


if __name__ == "__main__":
    main()
