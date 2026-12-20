#!/bin/bash
# Раз в минуту (таймер dextrade-update): новый коммит в main на GitHub → обновить код и перезапустить бота.
# Файл deploy/vps_enabled в репозитории решает, работает ли бот на этом сервере: "on" — запущен,
# иначе остановлен (чтобы бот не работал одновременно здесь и на Render).
set -u
# Всё в функции: bash разбирает её целиком до запуска, и git reset, меняющий этот файл, не ломает проход.
main() {
  NAME=dextrade
  APP=${DEXTRADE_APP:-/opt/$NAME}
  cd "$APP" || return 1
  g() { sudo -u "$NAME" git -C "$APP" "$@"; }
  old=$(g rev-parse HEAD)
  g fetch -q origin main || { echo "git fetch не удался"; return 0; }
  new=$(g rev-parse origin/main)
  changed=""
  if [ "$old" != "$new" ]; then
    files=$(g diff --name-only "$old" "$new")
    g reset -q --hard origin/main
    if echo "$files" | grep -qx 'requirements.txt'; then
      sudo -u "$NAME" "$APP/venv/bin/pip" install -q -r "$APP/requirements.txt" || echo "pip install не удался"
    fi
    if echo "$files" | grep -q "^deploy/$NAME-"; then
      install -m 644 "$APP/deploy/$NAME-bot.service" "$APP/deploy/$NAME-update.service" \
        "$APP/deploy/$NAME-update.timer" /etc/systemd/system/
      systemctl daemon-reload
    fi
    echo "код обновлён: ${old:0:7} → ${new:0:7}"
    changed=1
  fi
  want=$(tr -d ' \r\n' < "$APP/deploy/vps_enabled" 2>/dev/null)
  if [ "$want" = "on" ]; then
    systemctl is-enabled -q "$NAME-bot" || systemctl enable -q "$NAME-bot"
    if ! systemctl is-active -q "$NAME-bot"; then
      systemctl start "$NAME-bot" && echo "бот запущен"
    elif [ -n "$changed" ]; then
      systemctl restart "$NAME-bot" && echo "бот перезапущен на ${new:0:7}"
    fi
  else
    if systemctl is-active -q "$NAME-bot"; then systemctl stop "$NAME-bot" && echo "бот остановлен (vps_enabled != on)"; fi
    systemctl is-enabled -q "$NAME-bot" && systemctl disable -q "$NAME-bot"
  fi
}
main "$@"
exit 0
