# Certificati pubblici CA SFERA

Questa cartella contiene solo certificati pubblici delle CA del broker RabbitMQ SFERA per ambiente:

| File | Ambiente |
|---|---|
| `dev.pem` | dev |
| `staging.pem` | staging |
| `prod.pem` | prod |

Impostare `RABBITMQ_CA_CERT=certs/prod.pem` (o `dev.pem` / `staging.pem`) nel file `.env`.
Non inserire mai chiavi private in questa cartella.
