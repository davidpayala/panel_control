"""
waha_motor.py — Elige qué motor de WAHA (GOWS, NOWEB o WEBJS) usa cada acción de WhatsApp.

La elección se guarda en la tabla `waha_motores` y se cambia desde Opciones → Motor WhatsApp.
Si la tabla no existe o la base no responde, todas las acciones usan MOTOR_POR_DEFECTO.

Uso:
    from waha_motor import url_waha, headers_waha
    requests.post(f"{url_waha('enviar_texto')}/api/sendText", json=..., headers=headers_waha())
"""
import os
import threading
import time

from dotenv import load_dotenv
from sqlalchemy import text

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

# URL de cada contenedor. WAHA_URL siempre apuntó al contenedor WEBJS (puerto 3000).
#   GOWS  (3002): motor en Go (whatsmeow). Liviano y estable con contactos LID.
#   NOWEB (3001): motor en Node (Baileys). Con la 7.0.0-rc14 perdía mensajes entrantes de la sesión principal.
#   WEBJS (3000): navegador Chromium. Mucha RAM.
MOTORES = {
    "GOWS": (os.getenv("WAHA_URL_GOWS") or "http://localhost:3002").rstrip("/"),
    "NOWEB": (os.getenv("WAHA_URL_NOWEB") or os.getenv("WAHA_URL_ESTADOS") or "http://localhost:3001").rstrip("/"),
    "WEBJS": (os.getenv("WAHA_URL_WEBJS") or os.getenv("WAHA_URL") or "http://localhost:3000").rstrip("/"),
}
# Nombre del contenedor Docker de cada motor (para chequeos de salud y reinicios)
CONTENEDORES = {"GOWS": "waha-gows", "NOWEB": "waha-estados", "WEBJS": "waha"}

MOTOR_POR_DEFECTO = "GOWS"  # si la base no responde, se usa este (NOWEB y WEBJS están apagados)

# Acción -> descripción que se muestra en Opciones
ACCIONES = {
    "enviar_texto": "Enviar mensajes de texto (chat del panel, bot de marketing, respuestas automáticas)",
    "enviar_imagen": "Enviar imágenes y archivos (bot de marketing y campañas)",
    "estados": "Publicar estados de WhatsApp",
    "marcar_leido": "Marcar chats como leídos",
    "contactos": "Consultar contactos, nombres, LIDs y verificar si un número tiene WhatsApp",
    "descargar_media": "Descargar fotos/audios recibidos (respaldo si el webhook no trae el archivo)",
}

_CACHE_SEG = 60
_cache = {"t": 0.0, "datos": {}}
_lock = threading.Lock()


def _engine():
    from database import engine  # import tardío: evita ciclos y no conecta si no se usa
    return engine


def _crear_tabla(conn):
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS waha_motores (
            accion TEXT PRIMARY KEY,
            motor TEXT NOT NULL,
            actualizado TIMESTAMP DEFAULT NOW()
        )
    """))
    # Tablas creadas antes de GOWS tenían CHECK (motor IN ('NOWEB','WEBJS')): se quita, la validación la hace MOTORES.
    conn.execute(text("ALTER TABLE waha_motores DROP CONSTRAINT IF EXISTS waha_motores_motor_check"))


def configuracion(forzar=False):
    """{accion: motor} para todas las acciones (lee la base como máximo una vez por minuto)."""
    with _lock:
        if not forzar and time.time() - _cache["t"] < _CACHE_SEG and _cache["datos"]:
            return dict(_cache["datos"])
    datos = {a: MOTOR_POR_DEFECTO for a in ACCIONES}
    try:
        with _engine().connect() as conn:
            filas = conn.execute(text("SELECT accion, motor FROM waha_motores")).fetchall()
        datos.update({a: m for a, m in filas if a in ACCIONES and m in MOTORES})
    except Exception:
        pass  # tabla aún no creada o base caída: se usan los valores por defecto
    with _lock:
        _cache.update(t=time.time(), datos=datos)
    return dict(datos)


def guardar_configuracion(nueva):
    """Guarda {accion: motor} en la base y refresca la caché."""
    with _engine().begin() as conn:
        _crear_tabla(conn)
        for accion, motor in nueva.items():
            if accion in ACCIONES and motor in MOTORES:
                conn.execute(text("""
                    INSERT INTO waha_motores (accion, motor, actualizado) VALUES (:a, :m, NOW())
                    ON CONFLICT (accion) DO UPDATE SET motor = EXCLUDED.motor, actualizado = NOW()
                """), {"a": accion, "m": motor})
    return configuracion(forzar=True)


def motor_de(accion):
    return configuracion().get(accion, MOTOR_POR_DEFECTO)


def url_waha(accion):
    """URL base del contenedor WAHA que debe atender esta acción."""
    return MOTORES[motor_de(accion)]


def url_motor(motor):
    return MOTORES.get(str(motor).upper(), MOTORES[MOTOR_POR_DEFECTO])


def motores_en_uso():
    """Motores que al menos una acción necesita (solo esos se vigilan y reinician)."""
    return sorted(set(configuracion().values()))


def headers_waha(json=True):
    h = {"Accept": "application/json"}
    if json:
        h["Content-Type"] = "application/json"
    key = os.getenv("WAHA_KEY")
    if key:
        h["X-Api-Key"] = key
    return h


def url_media(media_url, motor=None):
    """Traduce la URL de un archivo que anuncia WAHA (siempre 'localhost:3000' dentro del contenedor)
    a la URL real del contenedor que lo recibió."""
    if not media_url:
        return None
    base = url_motor(motor) if motor else url_waha("descargar_media")
    if not media_url.startswith("http"):
        return f"{base}/{media_url.lstrip('/')}"
    if "/api/" in media_url and ("localhost" in media_url or "127.0.0.1" in media_url or "waha" in media_url):
        return f"{base}/api/{media_url.split('/api/', 1)[1]}"
    return media_url


# ---------------------------------------------------------------------------
# Actualización de WAHA (Opciones → Motor WhatsApp)
# ---------------------------------------------------------------------------
# Servicio de docker-compose.yaml de cada motor (no siempre coincide con el nombre del contenedor)
SERVICIOS_COMPOSE = {"GOWS": "waha-gows", "NOWEB": "waha-noweb", "WEBJS": "waha"}
IMAGEN_WAHA = "devlikeapro/waha:latest"
_DIR_PROYECTO = os.path.dirname(os.path.abspath(__file__))
_CACHE_DOCKER_SEG = 6 * 3600
_cache_docker = {"t": 0.0, "version": None}


def _a_tupla(version):
    import re
    return tuple(int(x) for x in re.findall(r"\d+", version or ""))


def ultima_version_waha(forzar=False):
    """Última versión de WAHA que YA se puede descargar de Docker Hub (se consulta como máximo cada 6 horas).
    No se usa GitHub: anuncia la versión antes de que exista la imagen (la 2026.12.1 se anunció y su imagen falló).
    La versión es la etiqueta «latest-X.Y.Z» que apunta a la misma imagen que «latest», la que baja el botón."""
    import re
    import requests
    if not forzar and _cache_docker["version"] and time.time() - _cache_docker["t"] < _CACHE_DOCKER_SEG:
        return _cache_docker["version"]
    try:
        r = requests.get("https://hub.docker.com/v2/repositories/devlikeapro/waha/tags",
                         params={"name": "latest", "page_size": 50, "ordering": "last_updated"}, timeout=5)
        if r.status_code == 200:
            digests = {t["name"]: t.get("digest") for t in r.json().get("results", [])}
            actual = digests.get("latest")
            versiones = [n[len("latest-"):] for n, d in digests.items()
                         if actual and d == actual and re.fullmatch(r"latest-\d+(\.\d+)+", n)]
            if versiones:
                _cache_docker.update(t=time.time(), version=max(versiones, key=_a_tupla))
    except Exception:
        pass
    return _cache_docker["version"]


def version_instalada(motor):
    """Versión de WAHA que corre en el contenedor del motor (None si está apagado o no responde)."""
    import requests
    try:
        r = requests.get(f"{url_motor(motor)}/api/server/version", headers=headers_waha(json=False), timeout=3)
        if r.status_code == 200:
            return (r.json().get("version") or "").lstrip("vV") or None
    except Exception:
        pass
    return None


def estado_actualizacion(forzar=False):
    """{'ultima': '2026.11.1', 'instaladas': {motor: versión}, 'pendientes': [motores desactualizados]}.
    Solo revisa los motores en uso. 'pendientes' está vacío si no hay nada nuevo o no se pudo consultar Docker Hub."""
    ultima = ultima_version_waha(forzar)
    instaladas = {m: version_instalada(m) for m in motores_en_uso()}
    pendientes = [m for m, v in instaladas.items()
                  if ultima and v and _a_tupla(ultima) > _a_tupla(v)]
    return {"ultima": ultima, "instaladas": instaladas, "pendientes": pendientes}


def _id_imagen():
    import subprocess
    r = subprocess.run(["docker", "image", "inspect", IMAGEN_WAHA, "--format", "{{.Id}}"],
                       capture_output=True, text=True, timeout=30)
    return r.stdout.strip() if r.returncode == 0 else None


def actualizar_waha(motores):
    """Descarga la imagen nueva y recrea los contenedores de esos motores (las sesiones quedan en
    los volúmenes datos-*, no se pierden). Devuelve (ok, mensaje, log)."""
    import subprocess
    servicios = [SERVICIOS_COMPOSE[m] for m in motores if m in SERVICIOS_COMPOSE]
    if not servicios:
        return False, "No hay motores para actualizar.", ""
    log = []

    def correr(cmd, timeout):
        r = subprocess.run(cmd, cwd=_DIR_PROYECTO, capture_output=True, text=True, timeout=timeout)
        log.append(f"$ {' '.join(cmd)}\n{r.stdout}{r.stderr}".strip())
        return r.returncode == 0

    antes = _id_imagen()
    if not correr(["docker", "compose", "pull", *servicios], 900):
        return False, "Falló la descarga de la imagen nueva (WAHA sigue funcionando con la versión anterior).", "\n\n".join(log)
    if antes and _id_imagen() == antes:
        return False, ("La descarga no trajo una imagen distinta de la que ya estaba. "
                       "No se tocó nada; inténtalo de nuevo en unas horas."), "\n\n".join(log)
    if not correr(["docker", "compose", "up", "-d", *servicios], 300):
        return False, "La imagen se descargó pero falló al recrear el contenedor. Revisa el log.", "\n\n".join(log)
    return True, "WAHA actualizado.", "\n\n".join(log)
