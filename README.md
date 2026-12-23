# igaming-antifraud-go-ml

Open-source антифрод «из коробки»: ядро на Go, вход из Kafka, состояние в BadgerDB, правила на `expr` и подключаемые ML-модели (начиная с Isolation Forest). Всё поднимается одним docker compose.

**Статус:** ресерч и концепция, кода пока нет. Проект на паузе с 2026-12-16.

- Начать отсюда: [docs/research/README.md](docs/research/README.md). Там цели, решения, открытые вопросы и следующие шаги.
- Исходный спек: [docs/research/antifraud_architecture_spec.md](docs/research/antifraud_architecture_spec.md). Его разбор: [docs/research/01-spec-review.md](docs/research/01-spec-review.md).
- Решения об архитектуре: [docs/adr/](docs/adr/).
