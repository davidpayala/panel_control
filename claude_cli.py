"""
claude_cli.py — Pedirle un texto a Claude con la CLI (`claude -p`, plan de la cuenta, sin herramientas).

Reemplaza a Ollama (llama3.1 local en la GPU), que no existe en el servidor en la nube (21-dic-2026).
Lo usan utils.generar_texto_producto_ia (textos del bot de marketing) y recurrente/agente_semanal.py.

    from claude_cli import texto, json_de
    t = texto("Escribe ...")                 # str; lanza ErrorClaude si falla
    d = json_de("Responde SOLO con JSON ...") # dict; lanza ErrorClaude si no hay JSON
"""
import json
import os
import re
import subprocess

RAIZ = os.path.dirname(os.path.abspath(__file__))
CLAUDE = os.path.expanduser("~/.local/bin/claude")
MODELO = os.getenv("CLAUDE_MODELO_TEXTOS", "haiku")


class ErrorClaude(RuntimeError):
    pass


def texto(prompt, modelo=None, timeout=180):
    try:
        r = subprocess.run([CLAUDE, "-p", prompt, "--model", modelo or MODELO, "--output-format", "json",
                            "--tools", "", "--strict-mcp-config", "--setting-sources", ""],
                           capture_output=True, text=True, timeout=timeout, cwd=RAIZ)
    except subprocess.TimeoutExpired:
        raise ErrorClaude(f"Claude tardó más de {timeout} s")
    except FileNotFoundError:
        raise ErrorClaude(f"no está instalada la CLI de Claude en {CLAUDE}")
    try:
        salida = json.loads(r.stdout)
    except json.JSONDecodeError:
        raise ErrorClaude(f"respuesta ilegible (código {r.returncode}): {(r.stderr or r.stdout)[:300]}")
    if salida.get("is_error"):
        raise ErrorClaude(str(salida.get("result"))[:300])
    return (salida.get("result") or "").strip()


def json_de(prompt, modelo=None, timeout=180):
    t = texto(prompt, modelo, timeout)
    m = re.search(r"\{.*\}", t, re.S)
    if not m:
        raise ErrorClaude(f"respuesta sin JSON: {t[:200]}")
    try:
        return json.loads(m.group(0))
    except json.JSONDecodeError:
        raise ErrorClaude(f"JSON inválido: {m.group(0)[:200]}")
