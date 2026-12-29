#!/home/panel-control/panel-control/.venv/bin/python
"""
redes_cli.py — Acciones de redes sociales (TikTok y Facebook/Instagram) para el agente del grupo «Redes sociales».

Es lo ÚNICO que Claude puede ejecutar desde el grupo. TikTok está en modo borrador (Sandbox): los videos
automáticos llegan a la bandeja de @km.lentes y el usuario los publica a mano con el texto sugerido.

    ./redes_cli.py estado                    # conexión, borradores de hoy y últimos días, horarios y textos
    ./redes_cli.py texto [naturales|fantasia]   # el texto sugerido para pegar al publicar
    ./redes_cli.py cambiar-texto naturales|fantasia "TEXTO"   # cambia el texto sugerido (desde el próximo video)
    ./redes_cli.py cambiar-hora naturales|fantasia HH:MM      # hora del borrador (desde mañana)
    ./redes_cli.py activar si|no             # prende o apaga los borradores automáticos
    ./redes_cli.py resumen                   # resumen de métricas (vistas por tipo, formato, hora, día)
    ./redes_cli.py videos [--n N] [--orden vistas|fecha]   # videos de la cuenta con vistas
    ./redes_cli.py promocionado VIDEO_ID si|no   # marcar si un video tuvo publicidad pagada (se excluye del análisis)
    ./redes_cli.py meta                       # Facebook/Instagram: última publicación automática y mensajes sin responder
    ./redes_cli.py meta-resumen               # resumen semanal de Facebook/Instagram
    ./redes_cli.py publicidad                 # anuncio pagado: chats, ventas, costos y ganancia
    ./redes_cli.py publicidad-gasto 12.50 [--clics 70] [--impresiones 900]   # gasto TOTAL acumulado que muestra Google Ads (US$)
    ./redes_cli.py publicidad-venta ID [--quitar]   # sumar o quitar a mano una venta que vino del anuncio
"""
import argparse
import datetime as dt
import json
import os
import re
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())
sys.path.insert(0, os.path.join(os.getcwd(), "recurrente"))

from sqlalchemy import text

from database import engine
from videos import tiktok as tk

CASO = {"naturales": "tiktok_naturales", "fantasia": "tiktok_fantasia", "fantasía": "tiktok_fantasia"}


def _guardar(cambios):
    with engine.begin() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {"k": tk.CLAVE}).scalar()
        cfg = json.loads(v) if v else {}
        antes = {k: cfg.get(k, tk.DEFECTO_TIKTOK.get(k)) for k in cambios}
        cfg.update(cambios)
        c.execute(text("INSERT INTO ajustes (clave, valor) VALUES (:k, :v) ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor"),
                  {"k": tk.CLAVE, "v": json.dumps(cfg, ensure_ascii=False)})
    return antes


def estado(_a):
    with engine.connect() as c:
        cfg = tk.config(c)
        filas = c.execute(text("""SELECT t.fecha, t.programado, t.enviado, t.estado, t.intentos, t.resultado, t.avisado, t.post_id,
                                         v.caso FROM tiktok_publicaciones t JOIN videos_generados v ON v.id = t.id_video
                                  WHERE t.fecha >= CURRENT_DATE - 3 ORDER BY t.programado DESC""")).mappings().fetchall()
    print(f"CONEXIÓN: {'conectada' if tk.conectado() else 'NO CONECTADA (reconectar en Campañas → 7. TikTok)'}")
    try:
        print(f"  tokens: {tk.info_tokens()}")
    except Exception:
        pass
    print(f"BORRADORES AUTOMÁTICOS: {'activos' if cfg.get('tiktok_activo') else 'APAGADOS'} · naturales {cfg['tiktok_hora_naturales']} · "
          f"fantasía {cfg['tiktok_hora_fantasia']}")
    print("ÚLTIMOS DÍAS:")
    for f in filas:
        tipo = "naturales" if f["caso"] == "tiktok_naturales" else "fantasía"
        if f["post_id"]:
            est = f"publicado por ti (post {f['post_id']})"
        elif f["avisado"]:
            est = f"en tu bandeja desde {f['avisado']:%d-%m %H:%M}, sin publicar aún"
        elif f["enviado"]:
            est = f"subido, TikTok lo procesa ({f['estado']})"
        elif f["intentos"]:
            est = f"falló {f['intentos']} vez/veces: {(f['resultado'] or '')[:120]}"
        else:
            est = "pendiente"
        print(f"  {f['programado']:%d-%m %H:%M} · {tipo} · {est}")


def texto(a):
    with engine.connect() as c:
        cfg = tk.config(c)
    for k in ([a.tipo] if a.tipo else ["naturales", "fantasia"]):
        print(f"[{k}]\n{tk.texto_sugerido(cfg, CASO[k])}\n")


def cambiar_texto(a):
    if tk.pide_otra_plataforma(a.texto):
        sys.exit(tk.AVISO_PROHIBIDO)
    clave = "tiktok_texto_naturales" if CASO[a.tipo] == "tiktok_naturales" else "tiktok_texto_fantasia"
    antes = _guardar({clave: a.texto})
    print(f"Texto de {a.tipo} cambiado.\nANTES:\n{antes[clave]}\nAHORA:\n{a.texto}")


def cambiar_hora(a):
    if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", a.hora):
        sys.exit("La hora debe ser HH:MM (24 h).")
    clave = "tiktok_hora_naturales" if CASO[a.tipo] == "tiktok_naturales" else "tiktok_hora_fantasia"
    antes = _guardar({clave: a.hora})
    print(f"Hora de {a.tipo}: {antes[clave]} → {a.hora} (se aplica a los videos que se planifican desde mañana).")


def activar(a):
    v = a.valor.lower() in ("si", "sí", "1", "true")
    antes = _guardar({"tiktok_activo": v})
    print(f"Borradores automáticos: {'activos' if antes['tiktok_activo'] else 'apagados'} → {'activos' if v else 'apagados'}.")


def resumen(_a):
    import tiktok_metricas
    print(tiktok_metricas.resumen() or "Sin datos suficientes.")


def videos(a):
    orden = "vistas DESC NULLS LAST" if a.orden == "vistas" else "publicado DESC"
    with engine.connect() as c:
        for v in c.execute(text(f"SELECT * FROM tiktok_videos ORDER BY {orden} LIMIT :n"), {"n": a.n}).mappings():
            print(f"  {v['publicado']:%d-%m-%Y} · {v['vistas']} vistas · {v['me_gusta']} ♥ · {v['comentarios']} com. · "
                  f"{'PROMOCIONADO · ' if v['promocionado'] else ''}{(v['titulo'] or '')[:70]} · id {v['video_id']} · {v['url']}")


def promocionado(a):
    v = a.valor.lower() in ("si", "sí", "1", "true")
    with engine.begin() as c:
        n = c.execute(text("UPDATE tiktok_videos SET promocionado = :p WHERE video_id = :i"), {"p": v, "i": a.video_id}).rowcount
    print(f"Video {a.video_id}: {'con' if v else 'sin'} publicidad pagada." if n else "No existe ese video.")


def meta(_a):
    with engine.connect() as c:
        h = c.execute(text("SELECT MAX(fecha), EXTRACT(EPOCH FROM (NOW() - MAX(fecha)))/3600 FROM Historial_Facebook")).fetchone()
        ult = c.execute(text("SELECT * FROM Historial_Facebook ORDER BY fecha DESC LIMIT 5")).mappings().fetchall()
    print(f"FACEBOOK/INSTAGRAM: última publicación automática {h[0]:%d-%m %H:%M} (hace {h[1]:.0f} h)" if h[0] else "Sin publicaciones registradas.")
    for r in ult:
        print("  " + " · ".join(f"{k}={str(v)[:60]}" for k, v in r.items() if v is not None and k not in ("id",)))
    print("\nMENSAJES DE FB/IG SIN RESPONDER (los mismos que se avisan al grupo):")
    import meta_mensajes
    meta_mensajes.revisar(prueba=True)


def meta_resumen(_a):
    import meta_metricas
    print(meta_metricas.resumen_semanal() or "Sin datos.")


def main():
    ap = argparse.ArgumentParser(description="Acciones de redes sociales")
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("estado").set_defaults(f=estado)
    p = sp.add_parser("texto"); p.add_argument("tipo", nargs="?", choices=list(CASO)); p.set_defaults(f=texto)
    p = sp.add_parser("cambiar-texto"); p.add_argument("tipo", choices=list(CASO)); p.add_argument("texto"); p.set_defaults(f=cambiar_texto)
    p = sp.add_parser("cambiar-hora"); p.add_argument("tipo", choices=list(CASO)); p.add_argument("hora"); p.set_defaults(f=cambiar_hora)
    p = sp.add_parser("activar"); p.add_argument("valor"); p.set_defaults(f=activar)
    sp.add_parser("resumen").set_defaults(f=resumen)
    p = sp.add_parser("videos"); p.add_argument("--n", type=int, default=15); p.add_argument("--orden", default="fecha", choices=["vistas", "fecha"])
    p.set_defaults(f=videos)
    p = sp.add_parser("promocionado"); p.add_argument("video_id"); p.add_argument("valor"); p.set_defaults(f=promocionado)
    sp.add_parser("meta").set_defaults(f=meta)
    sp.add_parser("meta-resumen").set_defaults(f=meta_resumen)
    import publicidad
    sp.add_parser("publicidad").set_defaults(f=publicidad.cmd_resumen, json=False)
    p = sp.add_parser("publicidad-gasto"); p.add_argument("monto", type=float); p.add_argument("--clics", type=int)
    p.add_argument("--impresiones", type=int); p.set_defaults(f=publicidad.cmd_gasto)
    p = sp.add_parser("publicidad-venta"); p.add_argument("id", type=int); p.add_argument("--quitar", action="store_true")
    p.set_defaults(f=publicidad.cmd_venta)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
