import logging
import threading
import time
from datetime import datetime, timezone

import requests

from common import forever, last_events, oldest, publish

# Instancias grandes con el timeline federado abierto. Un mismo post puede
# llegar por varias; se deduplica por su uri al guardarlo.
INSTANCES = ["mas.to", "mastodon.world", "social.vivaldi.net", "universeodon.com"]

# Mastodon permite 300 peticiones cada 5 minutos por IP: al ponerse al día, una por segundo
PAGE_PAUSE = 1


def until_reset(r):
    """Segundos hasta que la instancia renueva la cuota: Retry-After o X-RateLimit-Reset."""
    if (retry := r.headers.get("Retry-After", "")).isdigit():
        return int(retry)
    try:
        reset = datetime.fromisoformat(r.headers["X-RateLimit-Reset"].replace("Z", "+00:00"))
        return min(max((reset - datetime.now(timezone.utc)).total_seconds(), 1), 300)
    except (KeyError, ValueError):
        return 60


def poll(instance):
    log = logging.getLogger(f"mastodon {instance}")
    url = f"https://{instance}/api/v1/timelines/public"
    # id del último post publicado de esta instancia, para pedir solo los nuevos
    seen = [e["status"]["id"] for e in last_events("mastodon", 200) if e["instance"] == instance]
    since = max(seen, key=int, default=None)
    if since:  # sin ir más atrás que raw; el id de Mastodon empieza con los milisegundos de su fecha
        since = str(max(int(since), int(oldest().timestamp() * 1000) << 16))
    while True:
        r = requests.get(url, params={"limit": 40, "min_id": since}, timeout=15)
        if r.status_code == 429:  # se acabó la cuota: se espera aquí, sin reconectar ni releer el cursor
            wait = until_reset(r)
            log.warning("límite de peticiones; esperando %.0f s", wait)
            time.sleep(wait)
            continue
        r.raise_for_status()
        posts = r.json()
        for p in posts:
            publish("mastodon", f"{p['uri']}@{p['edited_at'] or p['created_at']}", {"instance": instance, "status": p})
        if posts:
            since = max((p["id"] for p in posts), key=int)
        if r.headers.get("X-RateLimit-Remaining") == "0":
            time.sleep(until_reset(r))
        else:
            time.sleep(5 if len(posts) < 40 else PAGE_PAUSE)


for instance in INSTANCES:
    threading.Thread(target=forever, args=(f"mastodon {instance}", lambda i=instance: poll(i))).start()
