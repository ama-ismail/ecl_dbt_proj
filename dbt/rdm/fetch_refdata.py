#!/usr/bin/env python3
"""Тянет справочники из HTTP-API rdmmesh и перезаписывает ими seed-файлы dbt/seeds/.

Заменяет ручное ведение seed-CSV: источник истины по справочникам — rdmmesh, а ECL
лишь забирает опубликованную версию плоской таблицей (эндпоинт
``GET /rdm/{domain}/{codeset}/export?format=json-flat``) и кладёт в seeds/.

Что грузить — описано в ``rdm/refdata_sources.yml`` (рядом). Скрипт идемпотентен и
устойчив: если справочник в rdmmesh не найден / нет published-версии / сеть недоступна —
он логирует предупреждение, оставляет существующий seed-файл нетронутым и (по умолчанию)
не валит весь прогон. После него запускается штатный ``dbt seed``.

Конфигурация через окружение:
  RDM_BASE_URL      базовый URL API rdmmesh (по умолчанию http://host.docker.internal:8080/api/v1)
  RDM_TOKEN         готовый Bearer-токен (если задан — берётся как есть)
  -- либо OIDC client-credentials/password grant, если RDM_TOKEN не задан: --
  RDM_TOKEN_URL     token endpoint Keycloak (.../protocol/openid-connect/token)
  RDM_TOKEN_HOST    переопределить Host-заголовок токен-запроса (напр. localhost:8090):
                    Keycloak ставит issuer токена по Host, а rdmmesh валидирует его как claim,
                    поэтому из контейнера Host должен совпадать с RDM_KC_ISSUER_URI rdmmesh
  RDM_CLIENT_ID, RDM_CLIENT_SECRET            client-credentials grant
  RDM_USERNAME, RDM_PASSWORD                  password grant (если заданы — приоритетнее)
  RDM_STRICT        '1' — падать при первой ошибке источника (по умолчанию '0' — мягко)
  RDM_TIMEOUT       таймаут HTTP-запроса в секундах (по умолчанию 30)

Запуск (внутри контейнера airflow-scheduler):
  python /opt/airflow/dbt/rdm/fetch_refdata.py
"""
from __future__ import annotations

import csv
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
SEEDS_DIR = HERE.parent / "seeds"
CONFIG = HERE / "refdata_sources.yml"


def log(msg: str) -> None:
    print(f"[rdm-refdata] {msg}", flush=True)


def _http(url: str, *, data: bytes | None = None, headers: dict | None = None, timeout: int = 30):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def resolve_token(timeout: int) -> str | None:
    """Bearer-токен: либо готовый RDM_TOKEN, либо OIDC-grant. None — анонимно (если API позволит)."""
    token = os.environ.get("RDM_TOKEN")
    if token:
        return token.strip()

    token_url = os.environ.get("RDM_TOKEN_URL")
    if not token_url:
        return None

    form = {"grant_type": "client_credentials"}
    client_id = os.environ.get("RDM_CLIENT_ID")
    client_secret = os.environ.get("RDM_CLIENT_SECRET")
    if client_id:
        form["client_id"] = client_id
    if client_secret:
        form["client_secret"] = client_secret

    username = os.environ.get("RDM_USERNAME")
    password = os.environ.get("RDM_PASSWORD")
    if username and password:
        form.update({"grant_type": "password", "username": username, "password": password})

    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    token_host = os.environ.get("RDM_TOKEN_HOST")
    if token_host:
        # Keycloak выставляет issuer токена по Host-заголовку; rdmmesh сверяет iss с
        # RDM_KC_ISSUER_URI. Из контейнера ходим на host.docker.internal, но Host шлём
        # тот, под которым выпущен issuer (напр. localhost:8090) — иначе rdmmesh даст 401.
        headers["Host"] = token_host
    body = urllib.parse.urlencode(form).encode()
    raw = _http(token_url, data=body, headers=headers, timeout=timeout)
    return json.loads(raw)["access_token"]


def fetch_codeset(base_url: str, src: dict, defaults: dict, token: str | None, timeout: int) -> dict:
    """Плоский JSON справочника из rdmmesh. Бросает urllib.error.HTTPError при 4xx/5xx."""
    params = {
        "format": "json-flat",
        "version": src.get("version", defaults.get("version", "published")),
        "lang": src.get("lang", defaults.get("lang", "ru")),
    }
    url = "{base}/rdm/{domain}/{codeset}/export?{q}".format(
        base=base_url.rstrip("/"),
        domain=urllib.parse.quote(src["domain"]),
        codeset=urllib.parse.quote(src["codeset"]),
        q=urllib.parse.urlencode(params),
    )
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    raw = _http(url, headers=headers, timeout=timeout)
    return json.loads(raw)


def write_seed(payload: dict, src: dict, dest: Path) -> int:
    """Пишет плоский payload в seed-CSV. Возвращает число строк.

    rename   — переименование колонок (api_name -> seed_name);
    columns  — необязательный whitelist итоговых (уже переименованных) колонок: задаёт точный
               набор и порядок (что не перечислено — отбрасывается). Без него берём все
               колонки в порядке API.
    """
    rename = src.get("rename") or {}
    select = src.get("columns")  # whitelist по ИТОГОВЫМ (переименованным) именам

    # api-колонка -> итоговое имя, сохраняя порядок API
    out_names = [rename.get(c, c) for c in payload["columns"]]
    pairs = list(zip(payload["columns"], out_names))  # (api_col, out_name)
    if select:
        by_out = {out: api for api, out in pairs}
        pairs = [(by_out[name], name) for name in select if name in by_out]

    rows = payload.get("rows", [])
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".csv.tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([out for _, out in pairs])
        for row in rows:
            writer.writerow(["" if row.get(api) is None else row.get(api) for api, _ in pairs])
    tmp.replace(dest)
    return len(rows)


def main() -> int:
    base_url = os.environ.get("RDM_BASE_URL", "http://host.docker.internal:8080/api/v1")
    strict = os.environ.get("RDM_STRICT", "0") == "1"
    timeout = int(os.environ.get("RDM_TIMEOUT", "30"))

    cfg = yaml.safe_load(CONFIG.read_text(encoding="utf-8")) or {}
    defaults = cfg.get("defaults") or {}
    sources = [s for s in (cfg.get("sources") or []) if s.get("enabled")]

    if not sources:
        log("в refdata_sources.yml нет включённых справочников (enabled: true) — пропуск. "
            "Заведите/опубликуйте справочники в rdmmesh, сверьте domain/codeset и включите их.")
        return 0

    try:
        token = resolve_token(timeout)
    except Exception as e:  # noqa: BLE001
        log(f"не удалось получить токен rdmmesh: {e}")
        if strict:
            return 1
        token = None
    if token:
        log("аутентификация: Bearer-токен получен")
    else:
        log("аутентификация: токен не задан — иду анонимно (rdmmesh может вернуть 401)")

    log(f"источник: {base_url} ; справочников к загрузке: {len(sources)}")
    failures = 0
    for src in sources:
        name = src.get("file", f"{src.get('domain')}.{src.get('codeset')}")
        out_dir = src.get("out_dir", defaults.get("out_dir", ""))
        dest = SEEDS_DIR / out_dir / f"{src['file']}.csv"
        try:
            payload = fetch_codeset(base_url, src, defaults, token, timeout)
            n = write_seed(payload, src, dest)
            rel = dest.relative_to(SEEDS_DIR.parent)
            log(f"  ✓ {name}: {n} строк, версия {payload.get('version')} "
                f"(hash {str(payload.get('content_hash'))[:12]}) -> {rel}")
        except urllib.error.HTTPError as e:
            failures += 1
            log(f"  ✗ {name}: HTTP {e.code} {e.reason} — seed-файл оставлен как есть")
        except (urllib.error.URLError, KeyError, json.JSONDecodeError) as e:
            failures += 1
            log(f"  ✗ {name}: {type(e).__name__}: {e} — seed-файл оставлен как есть")

    if failures:
        log(f"завершено с ошибками по {failures} справочник(ам)")
        return 1 if strict else 0
    log("все включённые справочники загружены успешно")
    return 0


if __name__ == "__main__":
    sys.exit(main())
