#!/bin/bash
# Установка бота Dextrade на VPS (Ubuntu 24.04), рядом с уже работающим htx-mexc. Запуск на сервере:
#   curl -fsSL https://raw.githubusercontent.com/ngimrngimr23-ctrl/Dextrade/main/deploy/setup_vps.sh -o setup_dextrade.sh && sudo bash setup_dextrade.sh
# Что делает: кладёт код в /opt/dextrade (свой пользователь dextrade, свой venv), забирает ключи бота
# из Render (Render API key вводится здесь, в чат его слать не надо) и ставит автообновление с GitHub.
# Бота НЕ запускает: его включает файл deploy/vps_enabled в репозитории (после остановки на Render).
# Повторный запуск безопасен: .env с ключами не перезаписывается, только поправляются настройки VPS.
# НЕ трогает: /opt/htx-mexc, службы htx-*, /etc/caddy/Caddyfile, /etc/htx-ops, ufw.
set -euo pipefail
NAME=dextrade
REPO=https://github.com/ngimrngimr23-ctrl/Dextrade.git
APP=/opt/$NAME
RENDER_URL_HOST=dextrade-xzbp          # основная копия на Render: https://dextrade-xzbp.onrender.com
RENDER_SERVICE_FALLBACK=srv-dbm0p90ae00c7380u550
ENV_TMP=/root/.$NAME.env.tmp
[ "$(id -u)" = 0 ] || { echo "Запусти через sudo: sudo bash setup_$NAME.sh"; exit 1; }
export DEBIAN_FRONTEND=noninteractive

echo "== 1/5 Ключи бота из Render (спрашиваю сразу, пока консоль не уснула)"
if [ -s "$APP/.env" ]; then
  echo "  $APP/.env уже есть — ключи не трогаю"
else
  printf "Вставь Render API key (символы не отображаются) и нажми Enter: "
  read -rs RKEY < /dev/tty; echo
  (umask 077; RENDER_KEY="$RKEY" python3 - "$RENDER_URL_HOST" "$RENDER_SERVICE_FALLBACK" > "$ENV_TMP") <<'PY'
import json, os, sys, urllib.parse, urllib.request
host, fallback = sys.argv[1], sys.argv[2]
key = os.environ["RENDER_KEY"]

def get(path):
    req = urllib.request.Request("https://api.render.com/v1" + path,
                                 headers={"Authorization": f"Bearer {key}", "Accept": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=30))

# Сервис ищем по адресу (dextrade-xzbp.onrender.com), потом по имени; не нашли — известный ID.
svc, cursor, seen = None, None, []
while svc is None:
    rows = get("/services?limit=100" + (f"&cursor={urllib.parse.quote(cursor)}" if cursor else ""))
    for r in rows:
        s = r["service"]
        url = (s.get("serviceDetails") or {}).get("url") or ""
        seen.append(f'{s.get("name")} ({s.get("suspended", "")})')
        if host in url or (s.get("name", "").lower() == "dextrade" and svc is None):
            svc = s
            if host in url:
                break
    if len(rows) < 100:
        break
    cursor = rows[-1]["cursor"]
sid = svc["id"] if svc else fallback
print(f"  сервис Render: {svc['name'] if svc else '(по имени не найден, беру ' + fallback + ')'} {sid}"
      f"; всего сервисов в аккаунте: {len(seen)}", file=sys.stderr)

out, cursor = {}, None
while True:
    rows = get(f"/services/{sid}/env-vars?limit=100" + (f"&cursor={urllib.parse.quote(cursor)}" if cursor else ""))
    for r in rows:
        out[r["envVar"]["key"]] = r["envVar"]["value"]
    if len(rows) < 100:
        break
    cursor = rows[-1]["cursor"]
out.pop("PYTHON_VERSION", None)  # настройка Render, боту не нужна
for k, v in out.items():
    v = v.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    print(f'{k}="{v}"')
print(f"  перенесено переменных: {len(out)} ({', '.join(sorted(out))})", file=sys.stderr)
PY
  unset RKEY
  grep -q '^TG_BOT_TOKEN=' "$ENV_TMP" || { echo "  !! В переменных нет TG_BOT_TOKEN — не тот сервис? Напиши Claude."; exit 1; }
fi

echo "== 2/5 Пакеты"
apt-get update -q
# poppler-utils — pdftotext: бот разбирает присланные PDF.
apt-get install -y -q python3-venv python3-pip git curl poppler-utils < /dev/null

echo "== 3/5 Код бота"
id "$NAME" >/dev/null 2>&1 || useradd --system --create-home --home-dir "/home/$NAME" --shell /usr/sbin/nologin "$NAME"
[ -d "$APP/.git" ] || git clone -q "$REPO" "$APP"
[ -s "$APP/.env" ] || mv "$ENV_TMP" "$APP/.env"
rm -f "$ENV_TMP"
chown -R "$NAME:$NAME" "$APP"
sudo -u "$NAME" python3 -m venv "$APP/venv"
sudo -u "$NAME" "$APP/venv/bin/pip" install -q --upgrade pip < /dev/null
sudo -u "$NAME" "$APP/venv/bin/pip" install -q -r "$APP/requirements.txt" < /dev/null

# Настройки, которые на VPS должны быть другими, чем на Render. Ставятся при каждом запуске.
#  WEBHOOK_BASE_URL / WEBHOOK_HOME_URL пустые — long-polling: у сервера нет адреса для Telegram,
#    а Caddyfile общий с htx-mexc и его не трогаем. При старте polling бот сам снимает вебхук Render.
#  PORT — порт health-check сервера бота: 10000 занят htx-mexc, берём первый свободный с 10001
#    (наружу он закрыт ufw).
port=10001
cur=$(sed -n 's/^PORT="\{0,1\}\([0-9]*\)"\{0,1\}$/\1/p' "$APP/.env" | tail -1)
if [ -n "$cur" ] && [ "$cur" -ge 10001 ]; then
  port=$cur
else
  while ss -ltn "( sport = :$port )" | grep -q ":$port"; do port=$((port + 1)); done
fi
python3 - "$APP/.env" "$port" <<'PY'
import sys
path, port = sys.argv[1], sys.argv[2]
want = {"WEBHOOK_BASE_URL": "", "WEBHOOK_HOME_URL": "", "PORT": port, "LOG_COPY_TAG": "dextrade-vps"}
lines = [l for l in open(path).read().splitlines() if l.split("=", 1)[0] not in want]
lines += [f'{k}="{v}"' for k, v in want.items()]
open(path, "w").write("\n".join(lines) + "\n")
PY
chown "$NAME:$NAME" "$APP/.env"; chmod 600 "$APP/.env"
echo "  порт health-check: $port; Telegram — long-polling"

echo "== 4/5 Службы"
install -m 644 "$APP/deploy/$NAME-bot.service" "$APP/deploy/$NAME-update.service" \
  "$APP/deploy/$NAME-update.timer" /etc/systemd/system/
systemctl daemon-reload
systemctl enable -q --now "$NAME-update.timer"

echo "== 5/5 Доступ к сервисам с этого сервера"
for u in "Telegram https://api.telegram.org/" \
         "CSFloat https://csfloat.com/api/v1/listings?limit=1" \
         "Steam https://steamcommunity.com/market/priceoverview/?appid=730&currency=1&market_hash_name=AK-47%20%7C%20Redline%20(Field-Tested)" \
         "Upstash $(sed -n 's/^UPSTASH_REDIS_REST_URL="\(.*\)"$/\1/p' "$APP/.env")" \
         "GitHub https://api.github.com/"; do
  set -- $u
  printf '  %-9s %s\n' "$1" "$(curl -s -o /dev/null -m 15 -w '%{http_code}' "${2:-https://invalid}" || echo нет)"
done

echo
echo "================ ГОТОВО ================"
echo "Пришли Claude строки проверки выше (это не секреты)."
echo "Бот пока НЕ запущен: Claude включит его после того, как ты остановишь бота на Render."
