"""Sube uno o varios snippets por nombre, con respaldo previo de la versión publicada.
Uso: python web_snippets/subir_uno.py 'KM: temas de temporada' 'banner optimi'"""
import json, os, sys, time, requests
from dotenv import load_dotenv
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from subir import SNIPPETS, B, RAIZ
load_dotenv(os.path.join(RAIZ, '.env'))
s = requests.Session(); s.auth = (os.getenv('WP_USER'), os.getenv('WP_APP_PASSWORD'))
vivos = {x['name']: x for x in s.get(B, timeout=60).json()}
resp = os.path.join(RAIZ, 'respaldos_web', f"snippets_{time.strftime('%Y%m%d_%H%M%S')}.json")
json.dump({n: vivos.get(n) for n in sys.argv[1:]}, open(resp, 'w'), ensure_ascii=False, indent=1)
for n in sys.argv[1:]:
    code = open(os.path.join(RAIZ, SNIPPETS[n]), encoding='utf-8').read()
    if code.startswith('<?php'):
        code = code[5:].lstrip('\n')
    d = {'name': n, 'code': code, 'scope': 'global', 'active': True}
    r = s.post(f"{B}/{vivos[n]['id']}" if n in vivos else B, json=d, timeout=60)
    j = r.json(); print(n, r.status_code, j.get('id'), j.get('active'), j.get('code_error') or '')
print('respaldo', resp, '| web', requests.get('https://kmlentes.pe/?ping=' + str(time.time()), timeout=60).status_code)
