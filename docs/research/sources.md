# Источники

Источники собраны в декабре 2026. Сведения из агрегаторов перед использованием стоит перепроверить по первоисточнику.

## Isolation Forest на Go
- [e-XpertSolutions/go-iforest](https://github.com/e-XpertSolutions/go-iforest) — последнее обновление около 2022
- [codegaudi/go-iforest](https://github.com/codegaudi/go-iforest)
- [oskanberg/eif-go](https://github.com/oskanberg/eif-go) — Extended IF, MIT
- [DaGuich/isolation-forest-go](https://pkg.go.dev/github.com/DaGuich/isolation-forest-go) — экспериментальный

Вывод: зрелой библиотеки нет, IF пишем сами (около 300–500 строк).

## Деревья в Go
- [dmitryikh/leaves — repository stats](https://repositorystats.com/dmitryikh/leaves), [ecosyste.ms: leaves](https://packages.ecosyste.ms/registries/proxy.golang.org/packages/github.com%2Fdmitryikh%2Fleaves) — активность замедлилась, последние коммиты около 2024–25

## Kafka (Go)
- [franz-go kgo docs](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo) — `PollRecords`, `PauseFetchPartitions`
- [franz-go issue #489](https://github.com/twmb/franz-go/issues/489) — как работают пауза и внутренний буфер

## Badger / Pebble
- [Badger README](https://raw.githubusercontent.com/dgraph-io/badger/main/README.md)
- [Badger v4 options.go](https://sources.debian.org/src/badger/4.8.0-2/options.go) — `SyncWrites: false` по умолчанию
- [DeepWiki: Badger performance & tuning](https://deepwiki.com/dgraph-io/badger/9-performance-and-tuning)
- [DeepWiki: Badger write batches](https://deepwiki.com/dgraph-io/badger/4.3-write-batches) — `WriteBatch` делится на транзакции
- [Badger batch.go](https://sources.debian.org/src/badger/4.8.0-2/batch.go)
- [Dgraph forum: atomic transactions of arbitrary size](https://discuss.dgraph.io/t/discussion-badgerdb-should-offer-arbitrarily-sized-atomic-transactions/8736)
- [Pebble](https://github.com/cockroachdb/pebble)

## Подача моделей (inference)
- [Open Inference Protocol](https://github.com/kserve/open-inference-protocol)
- [KServe V2 protocol](https://kserve.github.io/website/docs/concepts/architecture/data-plane/v2-protocol)
- [Triton: KServe protocol](https://docs.nvidia.com/deeplearning/triton-inference-server/archives/triton-inference-server-2740/user-guide/docs/client_guide/kserve.html)
- [MLServer (V2 protocol)](https://pypi.org/project/mlserver-openvino/0.4.7)

## Sentry
- [Sentry Data Forwarding](https://docs.sentry.io/concepts/data-management/data-forwarding/)
- [Sentry → Amazon SQS](https://docs.sentry.io/integrations/data-forwarding/amazon-sqs/) — только ошибки
- [Sentry → Splunk](https://docs.sentry.io/integrations/data-forwarding/splunk/)
- [Kafka → Sentry через OTLP](https://docs.sentry.io/product/drains/otlp-guides/kafka/) — Kafka только как источник

## Похожие open-source проекты
- [Marble](https://www.github.com/checkmarble/marble), [openalternative: Marble](https://openalternative.co/marble) — лицензию проверить (по агрегаторам ELv2)
- [Tirreno](https://github.com/tirrenotechnologies/tirreno) — AGPL
- [Jube](https://github.com/jube-home/jube) — AGPLv3
