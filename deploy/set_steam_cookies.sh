#!/bin/bash
# Вписать куки Steam-аккаунта в /opt/dextrade/.env и перезапустить бота. Запуск на сервере:
#   sudo bash /opt/dextrade/deploy/set_steam_cookies.sh
# Значения вводятся здесь и не отображаются; в чат их не отправлять. Пустой ввод — оставить как было.
set -euo pipefail
ENV=/opt/dextrade/.env
[ "$(id -u)" = 0 ] || { echo "Запусти через sudo"; exit 1; }

ask() {  # ask ПЕРЕМЕННАЯ «подсказка»
  printf '%s (Enter — оставить как есть): ' "$2"
  read -rs val < /dev/tty; echo
  val=$(printf '%s' "$val" | tr -d ' \r\n"')
  [ -z "$val" ] && return 0
  python3 - "$ENV" "$1" "$val" <<'PY'
import sys
path, key, value = sys.argv[1:4]
lines = [l for l in open(path).read().splitlines() if l.split("=", 1)[0] != key]
lines.append(f'{key}="{value}"')
open(path, "w").write("\n".join(lines) + "\n")
PY
  echo "  $1 записан (${#val} символов)"
}

ask STEAM_LOGIN_SECURE "Вставь куку steamLoginSecure"
ask STEAM_SESSION_ID "Вставь куку sessionid"
chmod 600 "$ENV"; chown dextrade:dextrade "$ENV"
systemctl restart dextrade-bot
echo "Готово, бот перезапущен. Напиши Claude — он проверит по логам, отдаёт ли Steam старый формат."
