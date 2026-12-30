#!/bin/bash
# Ставит скрипт сигналов в /home/bot/option_signals и таймер раз в день. Запуск от root:
#   bash install.sh АДРЕС_ПАПКИ_В_GITHUB [сдвиг времени в часах от UTC, например 3]
# Погодного бота не трогает и не перезапускает, берёт у него только токен Телеграма и chat_id.
# Повторный запуск обновляет скрипт, журнал и config.json остаются. Вывод латиницей: его читают через ssh.
set -euo pipefail
umask 022
BASE=${1:?NUZHEN ADRES}
TZ_HOURS=${2:-0}
DIR=/home/bot/option_signals
BOT_CONFIG=${BOT_CONFIG:-/home/bot/weather_bot/config/config.yaml}

[ "$(id -u)" = 0 ] || { echo "NUZHEN ROOT"; exit 1; }
id bot >/dev/null 2>&1 || { echo "NET POLZOVATELYA bot"; exit 1; }
[ -x /usr/bin/python3 ] || { echo "NET python3"; exit 1; }

install -d -o bot -g bot -m 750 "$DIR"
NEW="$DIR/option_signals.py.new"
curl -fsSL --retry 3 "$BASE/option_signals.py" -o "$NEW" || { echo "DOWNLOAD FAILED"; rm -f "$NEW"; exit 1; }
python3 -c 'import ast, sys; ast.parse(open(sys.argv[1], encoding="utf-8").read())' "$NEW"
chown bot:bot "$NEW" && mv "$NEW" "$DIR/option_signals.py"
echo "FILE OK"

run() { runuser -u bot -- /usr/bin/python3 "$DIR/option_signals.py" "$@"; }
run setup "$BOT_CONFIG" "$TZ_HOURS"
run check --send

cat > /etc/systemd/system/option-signals.service <<UNIT
[Unit]
Description=Option signals (paper only)
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=6h
StartLimitBurst=5

[Service]
Type=oneshot
Restart=on-failure
RestartSec=15min
User=bot
WorkingDirectory=$DIR
ExecStart=/usr/bin/python3 $DIR/option_signals.py run
Nice=10
MemoryMax=200M
TimeoutStartSec=3h
UNIT
# 09:30 UTC: после недельной экспирации в 08:00 UTC
cat > /etc/systemd/system/option-signals.timer <<UNIT
[Unit]
Description=Option signals once a day

[Timer]
OnCalendar=*-*-* 09:30:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable --now option-signals.timer >/dev/null 2>&1 || { echo "TIMER FAILED"; exit 1; }
echo "TIMER OK, next run: $(systemctl show option-signals.timer -p NextElapseUSecRealtime --value)"
echo "GOTOVO"
