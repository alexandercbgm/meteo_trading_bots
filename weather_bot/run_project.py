"""
run_project.py

Автономная точка входа — запускает Orchestrator ВНЕ Jupyter/ipykernel:

    python run_project.py

Рекомендуется для по-настоящему долгих (многосуточных) непрерывных прогонов:
Jupyter-ядро не рассчитано на выполнение одной ячейки сутками напролёт — из-за
особенностей ipykernel вывод в ячейку иногда перестаёт долетать до браузера
(процесс при этом жив, лог-файлы продолжают пополняться нормально, но статус
ядра в интерфейсе может показывать "Unknown" — см. README). Обычный
консольный/фоновый процесс (например, через `start /min python run_project.py`,
Планировщик заданий Windows или просто отдельное окно консоли) этой проблемы
лишён в принципе.

run_project.ipynb остаётся удобным для интерактивной отладки отдельных
компонентов (один прогон майнера, ручной запуск отчёта и т.п.) — для них
долгий непрерывный вывод не требуется.
"""

import os
import sys

import yaml

from src.config import Config

if __name__ == "__main__":
    config_path = sys.argv[1] if len(sys.argv) > 1 else "config/config.yaml"
    config = Config(config_path)
    # Бот «Фаворит» (src/fav_bot.py) заменяет старый Orchestrator, если рядом с config.yaml есть
    # fav_bot.yaml с enabled: true. Старый Orchestrator остаётся в проекте для отката.
    fav_path = config.resolve_config_path("fav_bot.yaml")
    fav_enabled = False
    if os.path.exists(fav_path):
        with open(fav_path, "r", encoding="utf-8") as f:
            fav_enabled = bool((yaml.safe_load(f) or {}).get("enabled"))
    if fav_enabled:
        from src.fav_bot import FavBot
        FavBot(config, fav_path).run()
    else:
        from src.orchestrator import Orchestrator
        Orchestrator(config).run()
