"""
🛒 Mercado Libre Perú: conexión con la API oficial (app «Panel KM Lentes»).

  · python meli.py enlace              → enlace para autorizar la cuenta de vendedor
  · python meli.py codigo <URL o TG-…> → cambia el código por el token y lo guarda
  · python meli.py yo                  → comprueba la conexión (datos de la cuenta)
  · token() / get(ruta) / post(ruta)   → para otros scripts; renueva el token solo

Credenciales en .env (MELI_CLIENT_ID, MELI_CLIENT_SECRET, MELI_REDIRECT_URI).
Tokens en ~/mercadolibre/tokens.json: el access_token dura 6 h y el refresh_token
cambia en cada renovación (hay que guardar siempre el último).
"""
import json
import os
import re
import sys
import time
from urllib.parse import urlencode

import requests
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

API = "https://api.mercadolibre.com"
AUTH = "https://auth.mercadolibre.com.pe/authorization"
CARPETA = os.path.expanduser("~/mercadolibre")
TOKENS = os.path.join(CARPETA, "tokens.json")
CLIENT_ID = os.getenv("MELI_CLIENT_ID")
CLIENT_SECRET = os.getenv("MELI_CLIENT_SECRET")
REDIRECT = os.getenv("MELI_REDIRECT_URI", "https://kmlentes.pe/")


def _guardar(d):
    os.makedirs(CARPETA, exist_ok=True)
    d["vence"] = int(time.time()) + int(d.get("expires_in", 21600)) - 300
    tmp = TOKENS + ".tmp"
    with open(tmp, "w") as f:
        json.dump(d, f, indent=1)
    os.chmod(tmp, 0o600)
    os.replace(tmp, TOKENS)
    return d


def _pedir_token(**datos):
    r = requests.post(f"{API}/oauth/token", timeout=30, data={
        "client_id": CLIENT_ID, "client_secret": CLIENT_SECRET, **datos})
    d = r.json()
    if r.status_code != 200:
        raise RuntimeError(f"Mercado Libre rechazó el token: {d.get('message') or d}")
    return _guardar(d)


def enlace():
    return AUTH + "?" + urlencode({"response_type": "code", "client_id": CLIENT_ID,
                                   "redirect_uri": REDIRECT})


def canjear_codigo(texto):
    m = re.search(r"(TG-[A-Za-z0-9-]+)", texto or "")
    if not m:
        raise ValueError("No encontré un código TG-… en lo que pegaste")
    return _pedir_token(grant_type="authorization_code", code=m.group(1),
                        redirect_uri=REDIRECT)


def token():
    if not os.path.exists(TOKENS):
        raise RuntimeError("Falta autorizar la cuenta: python meli.py enlace")
    with open(TOKENS) as f:
        d = json.load(f)
    if time.time() >= d.get("vence", 0):
        d = _pedir_token(grant_type="refresh_token", refresh_token=d["refresh_token"])
    return d["access_token"]


def get(ruta, **params):
    r = requests.get(API + ruta, params=params, timeout=30,
                     headers={"Authorization": f"Bearer {token()}"})
    r.raise_for_status()
    return r.json()


def post(ruta, datos):
    r = requests.post(API + ruta, json=datos, timeout=60,
                      headers={"Authorization": f"Bearer {token()}"})
    r.raise_for_status()
    return r.json()


def put(ruta, datos):
    r = requests.put(API + ruta, json=datos, timeout=60,
                     headers={"Authorization": f"Bearer {token()}"})
    if r.status_code >= 400:
        raise RuntimeError(f"Mercado Libre rechazó el cambio ({r.status_code}): {r.text[:600]}")
    return r.json()


if __name__ == "__main__":
    orden = sys.argv[1] if len(sys.argv) > 1 else "yo"
    if orden == "enlace":
        print(enlace())
    elif orden == "codigo":
        d = canjear_codigo(" ".join(sys.argv[2:]))
        print("✅ Token guardado. Usuario:", d.get("user_id"), "· permisos:", d.get("scope"))
    else:
        u = get("/users/me")
        print(f"✅ Conectado como {u.get('nickname')} (id {u.get('id')}, {u.get('site_id')})")
        print("   Reputación:", (u.get("seller_reputation") or {}).get("level_id"),
              "· estado:", (u.get("status") or {}).get("site_status"))
