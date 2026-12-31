# Regression suite for the Keelstate fleet tools

Запуск одной командой против любого каталога tools:

    ./run-regression.sh --tools /path/to/tools [--work DIR] [--json OUT]

Код выхода 0 — все тесты прошли, 1 — есть падения.

Что делает:
- Только локальные каталоги, без R2 и без настоящего grailctl. Вместо grailctl подставляется fake-grailctl (пишет argv в лог и отдаёт готовый JSON).
- Весь набор перезапускает себя в приватном user+mount namespace (unshare -Urm) и монтирует локальный каталог через rclone mount, потому что shadow guard migrate требует fuse. Монтирование не видно снаружи namespace.
- Журнал export и маркеры flush перенаправляются в /tmp/grail-suite-state (или $GRAIL_SUITE_STATE), чтобы не писать в рабочий каталог состояния.
- Падение посреди export имитируется через sitecustomize (inject/), который убивает процесс SIGKILL после N-й копии в current/.

Тесты: S0/S1 — проверки работоспособности; M1–M8 — проверенные находки первого раунда по migrate; M9–M11 — дополнительные проверки; M4 и M12 — crash-injection; W1–W6 — находки по watch-sync; W7 — информационный.

Ограничения: fallback immutable=1 проверяется только косвенно; prod-seed и failover-kit не покрыты; W3 ждёт backoff до 120 с.
