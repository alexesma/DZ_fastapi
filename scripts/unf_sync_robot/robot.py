#!/usr/bin/env python3
"""Робот синхронизации 1С:УНФ (DZ_fastapi).

Регламентные задания УНФ в этой базе не выполняются, поэтому обмен по FTP
сам не стартует. Робот открывает веб-клиент УНФ в браузере без окна,
входит под служебным пользователем и нажимает «Синхронизировать» для обмена
DragonZap — так же, как это делает человек.

Запускать нужно там, откуда виден адрес УНФ (сейчас это компьютер с VPN).

  pip install -r requirements.txt
  python -m playwright install chromium
  cp config.example.json config.json   # и заполнить, см. README.md
  python robot.py --config config.json            # бесконечный цикл
  python robot.py --config config.json --once     # один запуск
  python robot.py --config config.json --once --dry-run  # дойти до кнопки, не нажимая

Логин и пароль хранятся только в config.json (он не попадает в git).
"""
from __future__ import annotations

import argparse
import json
import logging
import logging.handlers
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from playwright.sync_api import Page
from playwright.sync_api import TimeoutError as PlaywrightTimeout
from playwright.sync_api import sync_playwright

LOG = logging.getLogger("unf_sync_robot")

DONE_TEXTS = ("Синхронизация данных завершена",)
ERROR_HINTS = ("Не удалось", "Ошибка", "ошибк")


def setup_logging(log_file: str | None) -> None:
    LOG.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(fmt)
    LOG.addHandler(stream)
    if log_file:
        handler = logging.handlers.RotatingFileHandler(
            log_file, maxBytes=2_000_000, backupCount=5, encoding="utf-8"
        )
        handler.setFormatter(fmt)
        LOG.addHandler(handler)


def load_config(path: str) -> dict[str, Any]:
    config = json.loads(Path(path).read_text(encoding="utf-8"))
    for key in ("unf_url", "username", "password"):
        if not str(config.get(key) or "").strip():
            raise SystemExit(f"В конфиге не заполнено поле {key}")
    config.setdefault("exchange_name", "DragonZap")
    config.setdefault("interval_seconds", 900)
    config.setdefault("sync_timeout_seconds", 3600)
    config.setdefault("headless", True)
    config.setdefault("screenshots_dir", "screenshots")
    config.setdefault("log_file", "unf_sync_robot.log")
    return config


def snapshot(page: Page, directory: str, name: str) -> None:
    try:
        Path(directory).mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        page.screenshot(path=str(Path(directory) / f"{stamp}-{name}.png"))
    except Exception:  # noqa: BLE001 - снимок не должен ломать основной сценарий
        LOG.exception("Не удалось сохранить снимок экрана")


def login(page: Page, config: dict[str, Any]) -> None:
    page.goto(config["unf_url"], wait_until="domcontentloaded", timeout=120_000)
    password = page.locator("input[type=password]").first
    try:
        password.wait_for(state="visible", timeout=60_000)
    except PlaywrightTimeout:
        LOG.info("Форма входа не показана — сессия уже открыта")
        return
    user_field = page.locator("input[type=text], input:not([type])").first
    user_field.fill(config["username"])
    password.fill(config["password"])
    page.get_by_text("Log in", exact=True).click()
    page.get_by_text("Home page").first.wait_for(timeout=180_000)
    LOG.info("Вход в УНФ выполнен")


def open_exchange_list(page: Page) -> None:
    """Настройки → Синхронизация данных → Настройки синхронизации данных."""
    page.locator('[title="Настройки"]').first.click()
    page.get_by_text("Синхронизация данных", exact=True).first.click()
    page.get_by_text("Настройки синхронизации данных", exact=True).first.click()
    page.get_by_text("Синхронизировать", exact=True).first.wait_for(timeout=60_000)


def run_sync(page: Page, config: dict[str, Any], dry_run: bool) -> bool:
    open_exchange_list(page)
    page.get_by_text(config["exchange_name"], exact=True).first.click()
    if dry_run:
        LOG.info("dry-run: кнопка «Синхронизировать» найдена, не нажимаю")
        return True
    page.get_by_text("Синхронизировать", exact=True).first.click()
    LOG.info("Синхронизация запущена")
    deadline = time.time() + int(config["sync_timeout_seconds"])
    while time.time() < deadline:
        for text in DONE_TEXTS:
            if page.get_by_text(text).count():
                LOG.info("Синхронизация завершена")
                return True
        body = page.inner_text("body")
        if "Шаг" not in body and any(hint in body for hint in ERROR_HINTS):
            LOG.error("УНФ сообщила об ошибке: %s", body[-400:].replace("\n", " "))
            return False
        time.sleep(5)
    LOG.error("Синхронизация не завершилась за %s с", config["sync_timeout_seconds"])
    return False


def one_pass(config: dict[str, Any], dry_run: bool) -> bool:
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=bool(config["headless"]))
        context = browser.new_context(viewport={"width": 1500, "height": 1000})
        page = context.new_page()
        page.set_default_timeout(60_000)
        try:
            login(page, config)
            ok = run_sync(page, config, dry_run)
            if not ok:
                snapshot(page, config["screenshots_dir"], "sync-failed")
            return ok
        except Exception:  # noqa: BLE001
            LOG.exception("Сбой при работе с УНФ")
            snapshot(page, config["screenshots_dir"], "error")
            return False
        finally:
            context.close()
            browser.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    config = load_config(args.config)
    setup_logging(config.get("log_file"))
    if args.once:
        return 0 if one_pass(config, args.dry_run) else 1
    while True:
        started = time.time()
        one_pass(config, args.dry_run)
        pause = max(60, int(config["interval_seconds"]) - int(time.time() - started))
        LOG.info("Следующий запуск через %s с", pause)
        time.sleep(pause)


if __name__ == "__main__":
    raise SystemExit(main())
